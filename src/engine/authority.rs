//! Whether an actor's standing still holds, judged against one roster.
//!
//! [`auth`](crate::engine::auth) says who sent a request and remembers which
//! [`Grant`]s it relied on. This module says whether those grants hold. Every
//! check takes the roster to judge against, so a caller that awaited must
//! pass a fresh one.

use crate::{Name, Roster, SenatorName};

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
