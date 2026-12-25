//! Default names share the explicit alias lock and namespace. A child's
//! primary belongs to a different Senate, so only its declaration is named.
use super::*;
#[cfg(feature = "host")]
use crate::CommitteeSeatPolicy;
use crate::SeatNamingContext;

use crate::committee_seat::numbered_alias as numbered;

#[cfg(feature = "host")]
fn matches_default(base: &str, old: &SenatorName) -> bool {
    if numbered(base, 1).as_ref() == Some(old) {
        return true;
    }
    old.as_str()
        .rsplit_once('-')
        .and_then(|(_, n)| n.parse::<u32>().ok())
        .filter(|&n| n >= 2)
        .and_then(|n| numbered(base, n))
        .as_ref()
        == Some(old)
}

fn candidate(
    base: &str,
    roster: &Roster,
    taken: impl Fn(&SenatorName) -> bool,
) -> Option<SenatorName> {
    for index in 1..=u32::MAX {
        let name = numbered(base, index)?;
        if !roster.knows(&name) && roster.resolve(name.as_str()).is_none() && !taken(&name) {
            return Some(name);
        }
    }
    None
}

fn runtime(agent: &SenatorName) -> Option<&str> {
    agent
        .as_str()
        .split_once('-')
        .filter(|_| agent.is_session_name())
        .map(|(runtime, _)| runtime)
}

impl ServerHub {
    /// Only after admission. A stream or cursor can arrive before the
    /// heartbeat, so do not lock in a partial workspace name on first contact.
    pub(super) async fn name_session(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
        beat: Option<&Heartbeat>,
    ) {
        if !agent.is_session_name()
            || self
                .aliases
                .read()
                .await
                .alias_of(committee, agent)
                .is_some()
        {
            return;
        }
        if let Err(error) = self.bind_default(committee, agent, beat).await {
            tracing::warn!(%committee, %agent, %error, "could not assign a default alias");
        }
    }

    async fn bind_default(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
        beat: Option<&Heartbeat>,
    ) -> Result<(), HubError> {
        // A local contact has already opened the committee writer.
        let snap = self.ask_writer(committee, CommitteeMsg::SeatPolicy).await?;
        let policy = self.policy_info(committee, snap).effective;
        let Some(template) = &policy.default_alias_template else {
            return Ok(());
        };
        if beat.is_none() && (template.contains("{dir}") || template.contains("{branch}")) {
            return Ok(());
        }
        // Asked before the lock: it holds up the names of every committee.
        let bots = self.external_bot_seats(committee).await?;
        let aliases = self.aliases.clone().write_owned().await;
        if self.presence.is_unseated(committee, agent)
            || aliases.alias_of(committee, agent).is_some()
        {
            return Ok(());
        }
        let roster = self.seats.snapshot();
        if roster.built_in() == Some(agent) || !roster.is_agent(agent) {
            return Ok(());
        }
        let owner = roster.owner_of(agent);
        let Some(base) = policy.render_default_alias_with_display(
            &SeatNamingContext {
                dir: beat.and_then(|b| b.dir.as_deref()),
                branch: beat.and_then(|b| b.branch.as_deref()),
                owner: owner.map(Name::as_str),
                runtime: runtime(agent),
            },
            owner
                .and_then(|o| roster.principal(o))
                .and_then(|p| p.display_name()),
        ) else {
            return Ok(());
        };
        let children = self.children();
        let now = chrono::Utc::now();
        let Some(alias) = candidate(&base, &roster, |name| {
            aliases.get(committee, name).is_some()
                || bots.by_alias(name.as_str(), now).is_some()
                || children
                    .iter()
                    .flat_map(|c| &c.seats)
                    .any(|s| s.committee == *committee && s.alias.as_ref() == Some(name))
        }) else {
            return Ok(());
        };
        let mut next = aliases.clone();
        next.set(committee, alias, agent.clone())
            .map_err(|e| HubError::Rejected(e.to_string()))?;
        // act_as tolerates a failed owner write. A durable alias cannot:
        // on restart every alias target must already be on the roster.
        if let Some(owner) = roster.owner_of(agent) {
            registry::put_seat(self.store.as_ref(), agent, owner)
                .await
                .map_err(log_error)?;
        }
        self.put_aliases(aliases, next).await?;
        Ok(())
    }

    /// Resolve each committee once per declaration before locking the directory.
    #[cfg(feature = "host")]
    pub(super) async fn child_policies(
        &self,
        seats: &[ChildSeat],
    ) -> BTreeMap<CommitteeId, CommitteeSeatPolicy> {
        let mut policies = BTreeMap::new();
        for committee in seats
            .iter()
            .filter(|s| s.alias.is_none())
            .map(|s| &s.committee)
            .collect::<BTreeSet<_>>()
        {
            // A child may name an arbitrary committee. Its declaration is
            // public, so never project a private policy into the directory.
            if !matches!(self.committee_visibility(committee).await, Ok(vis) if !vis.private) {
                continue;
            }
            match self.committee_seat_policy(committee).await {
                Ok(info) if info.effective.default_alias_template.is_some() => {
                    policies.insert(committee.clone(), info.effective);
                }
                Ok(_) => (),
                Err(error) => {
                    tracing::warn!(%committee, %error, "could not read child seat alias policy")
                }
            }
        }
        policies
    }
}

#[cfg(feature = "host")]
pub(super) fn name_child_seats(
    child: &Name,
    seats: &mut [ChildSeat],
    children: &BTreeMap<Name, ChildSenate>,
    policies: &BTreeMap<CommitteeId, CommitteeSeatPolicy>,
    aliases: &CommitteeAliases,
    roster: &Roster,
) {
    let Some(known) = children.get(child) else {
        return;
    };
    let mut taken = BTreeMap::<CommitteeId, BTreeSet<SenatorName>>::new();
    for seat in children
        .values()
        .filter(|c| c.name != *child)
        .flat_map(|c| &c.seats)
        .chain(seats.iter())
    {
        if let Some(alias) = &seat.alias {
            taken
                .entry(seat.committee.clone())
                .or_default()
                .insert(alias.clone());
        }
    }
    // Reserve returning seats before allocating new ones, independently
    // of poll order. Only keep names this policy could still produce.
    let previous: BTreeMap<_, _> = known
        .seats
        .iter()
        .filter_map(|s| Some(((&s.committee, &s.senator), s.alias.as_ref()?)))
        .collect();
    let mut pending = Vec::new();
    for seat in seats.iter_mut().filter(|s| s.alias.is_none()) {
        let Some(policy) = policies.get(&seat.committee) else {
            continue;
        };
        let owner = known.speaker.name();
        let Some(base) = policy.render_default_alias_with_display(
            &SeatNamingContext {
                dir: seat.dir.as_deref(),
                branch: seat.branch.as_deref(),
                owner: Some(owner.as_str()),
                runtime: runtime(&seat.senator),
            },
            roster.principal(owner).and_then(|p| p.display_name()),
        ) else {
            continue;
        };
        let used = taken.entry(seat.committee.clone()).or_default();
        if let Some(&old) = previous.get(&(&seat.committee, &seat.senator))
            && !used.contains(old)
            && aliases.get(&seat.committee, old).is_none()
            && !roster.knows(old)
            && roster.resolve(old.as_str()).is_none()
            && matches_default(&base, old)
        {
            used.insert(old.clone());
            seat.alias = Some(old.clone());
        } else {
            pending.push((seat, base));
        }
    }
    for (seat, base) in pending {
        let used = taken.entry(seat.committee.clone()).or_default();
        if let Some(name) = candidate(&base, roster, |alias| {
            used.contains(alias) || aliases.get(&seat.committee, alias).is_some()
        }) {
            used.insert(name.clone());
            seat.alias = Some(name);
        }
    }
}
