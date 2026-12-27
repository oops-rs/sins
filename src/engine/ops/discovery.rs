use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use crate::api::{
    DEFAULT_SEARCH, DirectoryCommittee, DirectoryMember, DirectoryPresence, DirectoryQuery,
    DirectoryReply, DirectoryRole, FederationMemoryQuery, FederationMemoryReply, FederationPoint,
    MAX_SEARCH, MemorySource,
};
use crate::{Address, CommitteeId, PresenceState, SenatorName};
// Only a host projects cards. The embedded directory uses no external provider.
#[cfg(feature = "host")]
pub enum CardKey {
    Committee {
        committee_id: CommitteeId,
    },
    Person {
        senator_id: SenatorName,
    },
    Seat {
        committee_id: CommitteeId,
        senator_id: SenatorName,
    },
}
use serde_json::{Map, Value};

use super::{ApiFailure, Context, Person};
use crate::engine::actors::presence::Listing;
use crate::engine::hub::Viewer;

fn contains(text: &str, term: &str) -> bool {
    text.to_lowercase().contains(term)
}

fn card_matches(card: &Option<Map<String, Value>>, term: &str) -> bool {
    card.as_ref()
        .is_some_and(|c| contains(&serde_json::json!(c).to_string(), term))
}

pub async fn directory(
    state: Context,
    person: Person,
    caller: Option<CommitteeId>,
    params: DirectoryQuery,
    #[cfg(feature = "host")] card: impl Fn(CardKey) -> Option<Map<String, Value>> + Send,
) -> Result<DirectoryReply, ApiFailure> {
    person.check(&state)?;
    let term = params
        .query
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let hub = &state.hub;
    let mut open = match &params.committee {
        None => hub.committees().await?,
        Some(id) if crate::is_conference_stream(id) || !hub.committee_exists(id).await? => {
            Vec::new()
        }
        Some(id) => vec![id.clone()],
    };
    let caller_is_private = match &caller {
        Some(c) => hub.known_listing(c).await?.visibility.private,
        None => false,
    };
    if caller_is_private {
        open.retain(|id| caller.as_ref() == Some(id));
    }
    let viewer = Viewer {
        person: &person.0,
        caller: caller.as_ref(),
    };
    let shows = |listed: &HashMap<_, Arc<Listing>>, id: &CommitteeId| {
        listed.get(id).is_some_and(|known| !known.archived)
    };
    let listed = hub.listed_for(viewer, &open).await?;
    open.retain(|id| shows(&listed, id));
    let mut answers = hub.presences(&open).await?;

    // A writer that does not answer takes a while. What the others said
    // meanwhile counts.
    let children = if caller_is_private {
        Vec::new()
    } else {
        hub.children()
    };
    let seats = children.iter().flat_map(|child| &child.seats);
    let seats = seats
        .map(|s| &s.committee)
        .filter(|id| params.committee.as_ref().is_none_or(|c| c == *id));
    let listed = hub.listed_for(viewer, open.iter().chain(seats)).await?;
    open.retain(|id| shows(&listed, id));
    let roster = hub.roster_now();
    let secretaries: BTreeSet<&SenatorName> = roster.secretaries().values().flatten().collect();
    let aliases = hub.aliases().await;
    let mut committees = Vec::new();
    for id in open {
        let chair = hub.chair(&id).await?.chair;
        let answer = answers.remove(&id);
        let answered = answer.is_some();
        let answer = match answer {
            Some(answer) => answer,
            None => (hub.head(&id).await?, Vec::new()),
        };
        let page = hub.presence_page(&id, answer).await?;
        let mut seated: BTreeSet<_> = hub
            .agents_with_presence(&id, &page, &roster)
            .into_iter()
            .collect();
        seated.extend(chair.iter().cloned());
        #[cfg(not(feature = "host"))]
        let committee_card = None;
        #[cfg(feature = "host")]
        let committee_card = card(CardKey::Committee {
            committee_id: id.clone(),
        });
        let whole =
            term.is_empty() || contains(id.as_str(), &term) || card_matches(&committee_card, &term);
        let mut active_members = 0;
        let mut members = Vec::new();
        for senator in seated {
            let observed = page.agents.iter().find(|p| p.agent == senator);
            let state = match observed {
                None if !answered => Some(hub.last_presence(&id, &senator)),
                _ => observed.map(|p| p.state),
            };
            let presence = match state {
                _ if observed.is_some_and(|p| p.paused) => DirectoryPresence::Idle,
                Some(PresenceState::Online) => DirectoryPresence::Online,
                Some(PresenceState::Disconnected) => DirectoryPresence::Disconnected,
                _ => DirectoryPresence::Absent,
            };
            if matches!(
                presence,
                DirectoryPresence::Online | DirectoryPresence::Idle
            ) {
                active_members += 1;
            }
            let role = if chair.as_ref() == Some(&senator) {
                DirectoryRole::Chair
            } else if secretaries.contains(&senator) {
                DirectoryRole::Secretary
            } else {
                DirectoryRole::Member
            };
            #[cfg(feature = "host")]
            let key = if roster.is_person(&senator) {
                CardKey::Person {
                    senator_id: senator.clone(),
                }
            } else {
                CardKey::Seat {
                    committee_id: id.clone(),
                    senator_id: senator.clone(),
                }
            };
            let member = DirectoryMember {
                hosted: observed.and_then(|p| p.hosted),
                address: Address::senator(&senator),
                alias: aliases.alias_of(&id, &senator).cloned(),
                display_name: roster
                    .principal(senator.name())
                    .and_then(crate::Principal::display_name)
                    .map(str::to_owned),
                role,
                duty: page.duties.get(&senator).cloned(),
                #[cfg(feature = "host")]
                card: card(key),
                #[cfg(not(feature = "host"))]
                card: None,
                presence,
            };
            if whole
                || contains(&member.address.to_string(), &term)
                || member
                    .alias
                    .as_ref()
                    .is_some_and(|a| contains(a.as_str(), &term))
                || member
                    .display_name
                    .as_deref()
                    .is_some_and(|n| contains(n, &term))
                || member.duty.as_deref().is_some_and(|d| contains(d, &term))
                || card_matches(&member.card, &term)
            {
                members.push(member);
            }
        }
        if whole || !members.is_empty() {
            let last_activity = hub.get(&id, page.head).await?.map(|event| event.ts);
            committees.push(DirectoryCommittee {
                id,
                chair,
                card: committee_card,
                active_members,
                head: page.head,
                last_activity,
                members,
            });
        }
    }
    let mut kept_children = Vec::new();
    for mut child in children {
        let named = contains(child.name.as_str(), &term) || contains(child.speaker.as_str(), &term);
        let mut kept_seats = Vec::new();
        for s in child.seats.drain(..) {
            if params.committee.as_ref().is_some_and(|c| c != &s.committee)
                || !shows(&listed, &s.committee)
            {
                continue;
            }
            if named
                || contains(s.committee.as_str(), &term)
                || contains(s.senator.as_str(), &term)
                || s.alias
                    .as_ref()
                    .is_some_and(|a| contains(a.as_str(), &term))
                || s.duty.as_deref().is_some_and(|d| contains(d, &term))
            {
                kept_seats.push(s);
            }
        }
        child.seats = kept_seats;
        if (params.committee.is_none() && named) || !child.seats.is_empty() {
            kept_children.push(child);
        }
    }
    let children = kept_children;
    let parent = if caller_is_private {
        None
    } else {
        hub.parent()
            .filter(|p| params.committee.is_none() && contains(&p.to_string(), &term))
    };
    Ok(DirectoryReply {
        senate: hub.senate_name().clone(),
        committees,
        parent,
        children,
    })
}

pub async fn memory(
    state: Context,
    person: Person,
    caller: Option<CommitteeId>,
    params: FederationMemoryQuery,
) -> Result<FederationMemoryReply, ApiFailure> {
    person.check(&state)?;
    let subset = params
        .committees
        .as_deref()
        .map(|csv| {
            csv.split(',')
                .map(|id| {
                    CommitteeId::new(id.trim()).map_err(|e| ApiFailure::bad_request(e.to_string()))
                })
                .collect::<Result<BTreeSet<_>, _>>()
        })
        .transpose()?;
    let limit = params.limit.unwrap_or(DEFAULT_SEARCH).clamp(1, MAX_SEARCH);
    let terms = crate::memory::terms(&params.q).into_iter().collect();
    let mut ranked = Vec::new();
    let caller_is_private = match &caller {
        Some(c) => state.hub.is_committee_private(c).await?,
        None => false,
    };
    for committee in state.hub.committees_by_archive().await?.0 {
        if caller_is_private && caller.as_ref() != Some(&committee) {
            continue;
        }
        if !state
            .hub
            .can_access_committee(&person.0, &committee, caller.as_ref())
            .await?
        {
            continue;
        }
        if subset.as_ref().is_some_and(|ids| !ids.contains(&committee)) {
            continue;
        }
        for (score, hit) in state
            .hub
            .ranked_memory(&committee, &terms, limit, params.all)
            .await?
        {
            ranked.push((score, committee.clone(), hit));
        }
        ranked.sort_unstable_by(|(a, ca, x), (b, cb, y)| {
            b.cmp(a)
                .then_with(|| y.point.ts.cmp(&x.point.ts))
                .then_with(|| ca.cmp(cb))
                .then_with(|| y.point.seq.cmp(&x.point.seq))
        });
        ranked.truncate(limit);
    }
    let mut points = Vec::with_capacity(ranked.len());
    for (_, committee, hit) in ranked {
        let p = hit.point;
        let mut sources = Vec::with_capacity(p.refs.len());
        for seq in p.refs {
            let event = state.hub.get(&committee, seq).await?;
            let thread = event.as_ref().and_then(|e| {
                e.thread.or_else(|| {
                    matches!(e.kind, crate::Kind::Question | crate::Kind::Request).then_some(seq)
                })
            });
            let commit = event.and_then(|e| {
                e.refs.as_ref().and_then(|r| r.commit.clone()).or_else(|| {
                    crate::CheckpointPayload::of(&e).map(|checkpoint| checkpoint.commit)
                })
            });
            sources.push(MemorySource {
                seq,
                thread,
                commit,
            });
        }
        points.push(FederationPoint {
            committee,
            seq: p.seq,
            ts: p.ts,
            text: p.text,
            sources,
            retired: hit.retired,
        });
    }
    Ok(FederationMemoryReply { points })
}
