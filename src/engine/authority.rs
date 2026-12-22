//! Whether an actor's standing still holds, judged against one roster.
//!
//! [`auth`](crate::engine::auth) says who sent a request and remembers which
//! [`Grant`]s it relied on. This module says whether those grants hold. Every
//! check takes the roster to judge against, so a caller that awaited must
//! pass a fresh one.

use crate::engine::chairs::ChairView;
use crate::{
    Address, Appointment, AppointmentBasis, Kind, Name, NewEvent, Roster, SenatorKind, SenatorName,
    meta,
};

/// An assignment must not carry a second path to authorize work or
/// speak for the office. Check the current roster on every handoff.
pub(crate) fn privileged(roster: &Roster, owner: &Name, seat: &SenatorName) -> bool {
    roster
        .secretaries()
        .values()
        .any(|list| list.contains(seat))
        || roster.is_active_execution_proxy(seat, chrono::Utc::now())
        || roster.may_act_for_office(owner, seat)
}

/// The appointment under which `chair` may put `worker` to work now, or `None`.
/// This is the whole rule; the committee's writer supplies what its log says.
///
/// Both must belong to one person: somebody else's agent still needs that
/// person's consent. A worker that also acts for the Speaker's office is
/// refused, so an assignment cannot reach the office's powers.
pub(crate) fn assigns<'a>(
    view: &'a ChairView,
    roster: &Roster,
    chair: &SenatorName,
    worker: &SenatorName,
) -> Option<&'a Appointment> {
    let appointment = view.appointment().filter(|a| &a.chair == chair)?;
    let owner = roster.owner_of(chair)?;
    (chair != worker
        && roster.kind_of(worker) == SenatorKind::Agent
        && roster.owner_of(worker) == Some(owner)
        && view.secretaries().current(worker).is_none()
        && !privileged(roster, owner, worker))
    .then_some(appointment)
}

/// The authority `by` has to appoint `chair` on the committee `view` is of.
/// A secretary moves work through chairs, so it does not appoint itself.
pub(crate) fn appoints(
    view: &ChairView,
    roster: &Roster,
    by: &Address,
    unverified: bool,
    chair: &SenatorName,
) -> Option<AppointmentBasis> {
    if let Some(basis) = speaker_basis(roster, by, unverified) {
        return Some(basis);
    }
    let held = view.secretaries().current(by.as_senator()?)?;
    (&held.secretary != chair).then(|| AppointmentBasis::Secretary {
        secretary: held.secretary.clone(),
        appointment: held.id.clone(),
    })
}

/// Whether `chair` may be handed work by `from`: it holds an appointment, and
/// one person runs both. Another person's agent still needs that person's
/// consent, which a secretary cannot give.
pub(crate) fn receives(
    view: &ChairView,
    roster: &Roster,
    from: &SenatorName,
    chair: &SenatorName,
) -> bool {
    from != chair
        && view.appointment().is_some_and(|a| &a.chair == chair)
        && roster.owner_of(from).is_some()
        && roster.owner_of(from) == roster.owner_of(chair)
}

/// The author and worker of a plain request from one senator to another: the
/// only shape a chair's assignment takes, as a new thread or inside one.
/// Anything that carries another provenance is judged by that instead.
pub(crate) fn plain_request(event: &NewEvent) -> Option<(&SenatorName, &SenatorName)> {
    let [to] = event.to.as_slice() else {
        return None;
    };
    let carries_other = [
        meta::EXECUTION_AUTH,
        meta::DELEGATION,
        meta::DELEGATION_PENDING,
        meta::ORIGIN,
        meta::INTENDED,
        meta::CHAIR_DISCUSSION,
        meta::BATCH_DISPATCH,
        meta::ACTION_DISPATCH,
        meta::ORDER_RUN,
        meta::HANDOFF,
    ]
    .iter()
    .any(|key| event.meta.contains_key(*key));
    (event.kind == Kind::Request
        && event.on_behalf_of.is_none()
        && event.source.is_none()
        && !event.body.trim().is_empty()
        && !carries_other)
        .then_some(())?;
    Some((event.from.as_senator()?, to.as_senator()?))
}

/// The appointer, when `by` is this Senate's Speaker.
pub(crate) fn speaker(roster: &Roster, by: &Address) -> Option<SenatorName> {
    let by = by.as_senator()?;
    (roster.office()?.desk_owner() == Some(by)).then(|| by.clone())
}

/// The basis of what the Speaker appoints, saying whether its session decided.
pub(crate) fn speaker_basis(
    roster: &Roster,
    by: &Address,
    unverified: bool,
) -> Option<AppointmentBasis> {
    speaker(roster, by).map(|speaker| AppointmentBasis::Speaker {
        session: roster.is_agent(&speaker),
        speaker,
        unverified,
    })
}

/// Ends the refusal of a decision made on a state that is gone. The caller
/// gets it as [`STATE_CHANGED`](crate::api::code::STATE_CHANGED).
pub(crate) const STALE: &str = "changed after this was decided";

/// Appointments replace the older grants. While appointed authority is on, no
/// new one is issued or widened. What was issued before runs out by its own
/// rules, and can be narrowed or revoked.
pub(crate) const RETIRED: &str = "appointed authority is on in this Senate: appoint a chair or a secretary instead of issuing this older kind of authorization";

/// Whether `event` would issue an older kind of authorization: a budget for
/// child requests, a personal secretary's request, or a proxy's approval.
pub(crate) fn issues_retired(event: &NewEvent) -> bool {
    event.meta.contains_key(meta::DELEGATION_BUDGET)
        || crate::ExecutionAuthPayload::of_new(event).is_some_and(|auth| {
            matches!(
                auth.mode,
                crate::ExecutionAuthMode::PersonalSecretary { .. }
                    | crate::ExecutionAuthMode::SecretaryProxy { .. }
            )
        })
}

/// Whether every proxy in `wanted` was held before and lasts no longer.
pub(crate) fn proxies_within(
    wanted: &[crate::ExecutionProxyGrant],
    held: &[crate::ExecutionProxyGrant],
) -> bool {
    wanted.iter().all(|new| {
        held.iter().any(|old| {
            old.secretary == new.secretary
                && old
                    .expires_at
                    .is_none_or(|end| new.expires_at.is_some_and(|new| new <= end))
        })
    })
}

/// A grant an authenticated operation was admitted on, besides the
/// principal itself. Recorded where the HTTP layer checks it, rechecked
/// wherever the bearer is: the writer, a guarded command, a direct write.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Grant {
    /// Acting for the Speaker's office as this senator.
    Office(crate::SenatorName),
    Delegation {
        owner: Name,
        chair: crate::SenatorName,
        worker: Option<crate::SenatorName>,
        expires_at: chrono::DateTime<chrono::Utc>,
    },
    /// A desk secretary's execution proxy, issued by this person.
    Proxy {
        secretary: crate::SenatorName,
        authorized_by: Name,
    },
}

impl Grant {
    pub(crate) fn holds(&self, roster: &crate::Roster, person: &Name) -> bool {
        match self {
            Self::Delegation {
                owner,
                chair,
                worker,
                expires_at,
            } => {
                person == owner
                    && roster.principal(owner).is_some_and(|p| p.kind.is_person())
                    && roster.owner_of(chair) == Some(owner)
                    && worker.as_ref().is_none_or(|seat| {
                        seat != chair
                            && roster.owner_of(seat) == Some(owner)
                            && !privileged(roster, owner, seat)
                    })
                    && chrono::Utc::now() < *expires_at
            }
            Self::Office(acted_by) => roster.may_act_for_office(person, acted_by),
            Self::Proxy {
                secretary,
                authorized_by,
            } => proxy_matches(roster, secretary, authorized_by, chrono::Utc::now()),
        }
    }
}

/// Check both facts against one office snapshot. Each admission and write
/// must supply the current roster and time, including after an await.
pub(crate) fn proxy_matches(
    roster: &crate::Roster,
    secretary: &crate::SenatorName,
    authorized_by: &Name,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    roster.office().is_some_and(|office| {
        office
            .desk_owner()
            .is_some_and(|owner| owner.name() == authorized_by)
            && office.has_active_execution_proxy(secretary, now)
    })
}

/// Whether `person` may act for the Speaker's office as `acted_by`; when it
/// may, the current request is admitted on that grant from now on.
pub(crate) fn office(roster: &crate::Roster, person: &Name, acted_by: &crate::SenatorName) -> bool {
    let grant = Grant::Office(acted_by.clone());
    grant.holds(roster, person) && {
        crate::engine::auth::rely(grant);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(s: &str) -> Name {
        Name::new(s).expect("a valid name")
    }

    #[test]
    fn proxy_matches_only_the_issuing_desk_before_expiry() {
        use crate::{ExecutionProxyGrant, Principal, Roster, SenatorName, roster::SpeakerName};

        let owner: SenatorName = "alice".parse().unwrap();
        let agent: SenatorName = "clerk".parse().unwrap();
        let mut roster = Roster::new(vec![Principal::new(name("alice"))], vec![])
            .unwrap()
            .with_speaker(SpeakerName::id("senator::alice".parse().unwrap()))
            .unwrap();
        roster.seat(agent.clone(), owner.name()).unwrap();
        roster
            .set_secretaries(owner.clone(), vec![agent.clone()])
            .unwrap();
        let expiry = chrono::DateTime::UNIX_EPOCH;
        let before = expiry - chrono::Duration::seconds(1);
        roster
            .set_execution_proxies(
                owner.clone(),
                vec![ExecutionProxyGrant {
                    secretary: agent.clone(),
                    expires_at: Some(expiry),
                }],
            )
            .unwrap();
        assert!(proxy_matches(&roster, &agent, owner.name(), before));
        assert!(!proxy_matches(&roster, &agent, &name("bob"), before));
        assert!(!proxy_matches(&roster, &agent, owner.name(), expiry));
        roster.set_execution_proxies(owner.clone(), vec![]).unwrap();
        assert!(!proxy_matches(&roster, &agent, owner.name(), before));
    }
}
