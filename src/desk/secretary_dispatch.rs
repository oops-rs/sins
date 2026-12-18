//! Runtime availability and the boundary for covering an away principal.
//! The host chooses its candidate ordering and when to wake an eligible seat.

use crate::SenatorName;
use serde::{Deserialize, Serialize};

/// Physical and logical availability of an appointed secretary runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SecretaryAvailability {
    /// Connected with an active stream/session, exact turn state unspecified.
    Online,
    /// Connected and currently executing a turn.
    Running,
    /// Connected and idle, ready to accept a push or claim immediately.
    Idle,
    /// Terminal/process released into hibernation; `wakeable` records whether
    /// current policy and recovery state permit an automatic demand wake.
    Hibernated { wakeable: bool },
    /// Single-flight wake is currently in progress.
    Waking,
    /// No active connection or wakeable sleeping session.
    Offline,
    /// Explicitly paused or stopped by an operator; never auto-woken.
    ExplicitlyStopped,
    /// Previous wake or runtime launch failed; skipped until recovered.
    Failed,
}

impl SecretaryAvailability {
    /// Whether the runtime is already live and does not need a cold wake.
    pub fn is_immediately_ready(self) -> bool {
        matches!(self, Self::Online | Self::Running | Self::Idle)
    }

    /// Whether the candidate can accept work now or after an automatic wake.
    pub fn is_logically_available(self) -> bool {
        matches!(
            self,
            Self::Online
                | Self::Running
                | Self::Idle
                | Self::Waking
                | Self::Hibernated { wakeable: true }
        )
    }

    /// Whether assigning work to this candidate requires triggering a wake.
    pub fn needs_wake(self) -> bool {
        matches!(self, Self::Hibernated { wakeable: true })
    }

    /// Whether a local bridge should keep its logical seat stream open so the
    /// server treats this candidate as reachable on demand.
    ///
    /// Returns `false` for `Failed`, `ExplicitlyStopped`, `Offline`, and
    /// `Hibernated { wakeable: false }`, preventing a non-recoverable sleeping
    /// secretary from blocking failover to later candidates.
    pub fn maintains_logical_presence(self) -> bool {
        self.is_logically_available()
    }
}

/// Select the first external agent secretary covering an away principal.
///
/// Mirrors Senate's away-cover chain: stops when reaching `stop_at` (for
/// example the built-in session, which runs its own timer after earlier
/// agents) or a non-agent entry, and returns the first logically available
/// agent secretary before that boundary.
pub fn select_away_cover_secretary(
    secretaries: &[SenatorName],
    stop_at: Option<&SenatorName>,
    mut is_agent: impl FnMut(&SenatorName) -> bool,
    mut availability: impl FnMut(&SenatorName) -> SecretaryAvailability,
) -> Option<SenatorName> {
    for secretary in secretaries {
        if stop_at == Some(secretary) || !is_agent(secretary) {
            return None;
        }
        if availability(secretary).is_logically_available() {
            return Some(secretary.clone());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn away_cover_stops_at_the_reserved_seat() {
        let desk: Vec<SenatorName> = ["offline", "sleeping", "active"]
            .into_iter()
            .map(|name| name.parse().unwrap())
            .collect();
        let first = |stop| {
            select_away_cover_secretary(
                &desk,
                stop,
                |_| true,
                |worker| {
                    if worker == &desk[0] {
                        SecretaryAvailability::Offline
                    } else if worker == &desk[1] {
                        SecretaryAvailability::Hibernated { wakeable: true }
                    } else {
                        SecretaryAvailability::Online
                    }
                },
            )
        };
        assert_eq!(first(None), Some(desk[1].clone()));
        assert_eq!(first(Some(&desk[1])), None);
    }
}
