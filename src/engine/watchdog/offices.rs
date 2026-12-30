//! What waits for the chair or the Speaker, and is not dealt with. Only while the
//! command chain is on, and only about what was put to them since then.
//!
//! - The chair is away for `orphan_grace_secs`, or leaves something for
//!   `request_silent_secs`: a note in that thread, which the writer puts to the
//!   Speaker, right above the chair. There is one for each thing and each chair.
//! - Nobody is at the Speaker's desk for `orphan_grace_secs`: what waits there stays
//!   where it is, and one note on [`OFFICE_COMMITTEE`] tells the person who runs the
//!   Speaker. There is one for each time that it is away, whatever comes in then.

use super::*;
use crate::api::OFFICE_COMMITTEE;
use crate::engine::chain;
use crate::{Pending, PendingReason, SenatorKind};

/// Each agent's presence and since when.
pub(super) type Presence = BTreeMap<SenatorName, (PresenceState, DateTime<Utc>)>;

/// The notes that are due because of what is `waiting` for an office.
pub(super) async fn due(
    hub: &ServerHub,
    config: &WatchdogConfig,
    committee: &CommitteeId,
    waiting: &[Pending],
    presence: &Presence,
    now: DateTime<Utc>,
) -> Result<Vec<NewEvent>, HubError> {
    let mut notes = left_by_chair(hub, config, committee, waiting, presence, now).await?;
    notes.extend(speaker_is_away(hub, config, committee, waiting, presence, now).await?);
    Ok(notes)
}

/// Since when `agent` is away, if it is.
fn away(presence: &Presence, agent: &SenatorName) -> Option<DateTime<Utc>> {
    let (state, since) = presence.get(agent)?;
    state.has_left().then_some(*since)
}

fn note(committee: &CommitteeId, key: &str, since: DateTime<Utc>, body: String) -> NewEvent {
    let millis = u64::try_from(since.timestamp_millis()).unwrap_or(0);
    let id = EventId::derived(millis, &format!("watchdog:{committee}:{key}"));
    NewEvent::new(committee.clone(), Kind::Note, Address::Committee, body).with_id(id)
}

async fn left_by_chair(
    hub: &ServerHub,
    config: &WatchdogConfig,
    committee: &CommitteeId,
    waiting: &[Pending],
    presence: &Presence,
    now: DateTime<Utc>,
) -> Result<Vec<NewEvent>, HubError> {
    // Covering for somebody is not put to it, and a prompt is at the Speaker's desk
    // already when the chair is away.
    let is_put = |p: &&Pending| {
        p.on == Address::Chair
            && matches!(p.reason, PendingReason::Decision | PendingReason::Answer)
            && p.instead_of.is_empty()
            && !(waiting.iter()).any(|q| q.seq == p.seq && q.on == Address::Speaker)
    };
    let mut put = waiting.iter().filter(is_put).peekable();
    if put.peek().is_none() {
        return Ok(Vec::new());
    }
    let Some((chair, chairs_since)) = hub.chair_since(committee).await? else {
        return Ok(Vec::new());
    };
    let roster = hub.roster_now();
    let is_speaker = (roster.office()).is_some_and(|office| office.desk_owner() == Some(&chair));
    if is_speaker || !roster.is_agent(&chair) {
        return Ok(Vec::new());
    }
    let gone = away(presence, &chair);
    let mut notes = Vec::new();
    for p in put {
        let (window, since) = (p.seq, p.since).max(chairs_since);
        let gone = gone.map(|gone| elapsed(now, gone.max(since)));
        let (phase, age_secs) = match gone.filter(|age| *age >= config.orphan_grace_secs) {
            Some(age) => (WatchdogPhase::OrphanedRecipient, age),
            None => (WatchdogPhase::SilentRequest, elapsed(now, since)),
        };
        if phase == WatchdogPhase::SilentRequest && age_secs < config.request_silent_secs {
            continue;
        }
        let body = chair_body(hub.locale(), &p.title, &chair, phase, age_secs);
        // The writer stores a note of the same ID once.
        let note = note(
            committee,
            &format!("{}:chair:{window}", p.root),
            since,
            body,
        );
        let payload = WatchdogPayload {
            root: p.root,
            recipient: Address::Chair.to_string(),
            phase,
            age_secs,
        };
        let note = note.in_thread(p.root).to(Address::Chair);
        notes.push(note.with_meta(WATCHDOG_META, payload.value()));
    }
    Ok(notes)
}

async fn speaker_is_away(
    hub: &ServerHub,
    config: &WatchdogConfig,
    committee: &CommitteeId,
    waiting: &[Pending],
    presence: &Presence,
    now: DateTime<Utc>,
) -> Result<Option<NewEvent>, HubError> {
    let waits = waiting.iter().filter(|p| p.on == Address::Speaker);
    let Some(first) = waits.map(|p| p.since).min() else {
        return Ok(None);
    };
    let roster = hub.roster_now();
    // A person sees what waits for them, and the built-in session is always there.
    let office = roster.office().filter(|office| {
        let is_there = |agent: &SenatorName| hub.is_connected_anywhere(agent);
        office.kind == SenatorKind::Agent && !office.triages() && !office.desk.iter().any(is_there)
    });
    let Some(office) = office else {
        return Ok(None);
    };
    let person = office.desk_owner().and_then(|speaker| {
        let runs = chain::runs(&roster, speaker)?;
        let is_person = roster.principal(runs)?.kind.is_person();
        is_person.then_some((speaker, runs))
    });
    let (Some((speaker, person)), Ok(room)) = (person, CommitteeId::new(OFFICE_COMMITTEE)) else {
        return Ok(None);
    };
    // It need not have a seat where something waits.
    let at_desk = hub.presence_map(&room).await?;
    let mut gone = None;
    for agent in &office.desk {
        for presence in [presence, &at_desk] {
            match presence.get(agent) {
                Some((state, _)) if !state.has_left() => return Ok(None),
                seen => gone = gone.max(seen.map(|(_, since)| *since)),
            }
        }
    }
    let told = hub.told_of_absence(&room).await?;
    let told = told.filter(|(who, _)| *who == Address::senator(speaker));
    if told.is_some_and(|(_, at)| gone.is_none_or(|gone| gone <= at)) {
        return Ok(None);
    }
    let since = gone.map_or(first, |gone| gone.max(first));
    let age_secs = elapsed(now, since);
    if age_secs < config.orphan_grace_secs {
        return Ok(None);
    }
    // Everybody may read this note.
    let at = (!hub.is_committee_private(committee).await?).then_some(committee);
    let body = speaker_body(hub.locale(), speaker, at);
    let payload = WatchdogPayload {
        // It is about no thread.
        root: Seq::ZERO,
        recipient: Address::senator(speaker).to_string(),
        phase: WatchdogPhase::OrphanedRecipient,
        age_secs,
    };
    let note = note(&room, &format!("desk:{speaker}"), since, body);
    let note = note.to(Address::senior(person));
    Ok(Some(note.with_meta(WATCHDOG_META, payload.value())))
}

fn chair_body(
    l: Locale,
    title: &str,
    chair: &SenatorName,
    phase: WatchdogPhase,
    age_secs: u64,
) -> String {
    let (who, age) = (Address::senator(chair), age(age_secs));
    let is_away = phase == WatchdogPhase::OrphanedRecipient;
    match l {
        Locale::Zh => {
            let state = if is_away {
                "主席不在线"
            } else {
                "主席未作处理"
            };
            format!(
                "看门狗：「{title}」在等主席 [{who}]，已 {age}，{state}。下一步：由你决定或回答，或另行任命主席。"
            )
        }
        Locale::En => {
            let state = if is_away {
                "is away"
            } else {
                "did not deal with it"
            };
            format!(
                "Watchdog: \"{title}\" waits for the chair [{who}], who {state} for {age}. Next: decide or answer it yourself, or appoint another chair."
            )
        }
    }
}

fn speaker_body(l: Locale, speaker: &SenatorName, at: Option<&CommitteeId>) -> String {
    let who = Address::senator(speaker);
    match l {
        Locale::Zh => {
            let at = at.map_or_else(String::new, |at| format!("`{at}` 上"));
            format!(
                "看门狗：议长 [{who}] 不在线，{at}有事项在等它。已派出的工作照常进行，新事项留在原处等它回来。在它回来之前不再提醒。"
            )
        }
        Locale::En => {
            let at = at.map_or_else(String::new, |at| format!(" on `{at}`"));
            format!(
                "Watchdog: the Speaker [{who}] is away, and something waits for it{at}. Work that was given goes on. What is new stays where it is until the Speaker is back. There is no other reminder before that."
            )
        }
    }
}
