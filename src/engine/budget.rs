//! Finite, owner-defined budget windows. Computing a schedule does not issue authority.
use super::{ConfigError, ServiceExecutionPolicy, service::MAX_POLICY_DAYS};
use crate::EventId;
use chrono::{DateTime, Duration, Utc};
use sha2::{Digest, Sha256};

/// Split a policy's fixed lifetime into non-overlapping UTC periods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetSchedule {
    pub starts_at: DateTime<Utc>,
    pub periods: u8,
}

/// One half-open window. Persist the family and zero-based index with each
/// allocation so a later retry can recover the same policy and slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetWindow {
    pub family_id: EventId,
    pub policy_id: EventId,
    pub index: u8,
    pub starts_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub series_end: DateTime<Utc>,
}

impl BudgetWindow {
    pub fn contains(&self, now: DateTime<Utc>) -> bool {
        self.starts_at <= now && now < self.expires_at
    }
}

impl BudgetSchedule {
    /// Compute boundaries from the original anchor, rounding interior offsets
    /// down to microseconds. Preserve both supplied endpoints exactly.
    pub fn windows(
        &self,
        policy: &ServiceExecutionPolicy,
    ) -> Result<Vec<BudgetWindow>, ConfigError> {
        let count = i64::from(self.periods);
        let span = policy.expires_at.signed_duration_since(self.starts_at);
        if count == 0 || span < Duration::seconds(count) || span > Duration::days(MAX_POLICY_DAYS) {
            return Err(ConfigError::Invalid(format!(
                "budget requires at least one period, at least one second per period and at most {} days in total",
                MAX_POLICY_DAYS
            )));
        }
        let overflow = || ConfigError::Invalid("budget boundary outside supported range".into());
        let micros = span.num_microseconds().ok_or_else(overflow)?;
        let mut windows = Vec::with_capacity(usize::from(self.periods));
        let mut starts_at = self.starts_at;
        for index in 0..self.periods {
            let end = i64::from(index) + 1;
            let expires_at = if end == count {
                policy.expires_at
            } else {
                let offset = micros.checked_mul(end).ok_or_else(overflow)? / count;
                self.starts_at
                    .checked_add_signed(Duration::microseconds(offset))
                    .ok_or_else(overflow)?
            };
            // Versioned, fixed-width identity. Changes to authorization terms
            // must be rejected by the family binding, never mint new slots.
            let mut hash = Sha256::new();
            hash.update(b"sins:budget-window:v1\0");
            hash.update(policy.id.to_string().as_bytes());
            hash.update([index]);
            let mut bytes = [0; 16];
            bytes.copy_from_slice(&hash.finalize()[..16]);
            windows.push(BudgetWindow {
                family_id: policy.id.clone(),
                policy_id: EventId::from_bytes(bytes),
                index,
                starts_at,
                expires_at,
                series_end: policy.expires_at,
            });
            starts_at = expires_at;
        }
        Ok(windows)
    }
}

impl BudgetWindow {
    pub(super) fn prefix(&self) -> String {
        format!("service-window:v1:{}:", self.family_id)
    }
    pub(super) fn marker(&self) -> String {
        format!("{}{}", self.prefix(), self.index)
    }
    // A backwards clock adjustment cannot reopen unused slots in an earlier
    // period once a later one has committed. Markers share the root transaction.
    pub(super) fn permits_history(&self, used: &[(String, serde_json::Value)]) -> bool {
        let prefix = self.prefix();
        used.iter().all(|(key, v)| {
            v.as_bool() == Some(true)
                && key
                    .strip_prefix(&prefix)
                    .and_then(|s| s.parse::<u8>().ok())
                    .is_some_and(|index| index <= self.index)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn policy(expires_at: DateTime<Utc>) -> ServiceExecutionPolicy {
        ServiceExecutionPolicy {
            id: EventId::from_bytes([7; 16]),
            committee: "ios".parse().unwrap(),
            chair: "lead".parse().unwrap(),
            prompt: "Count reports".into(),
            expires_at,
            max_runs: 2,
        }
    }

    #[test]
    fn leap_day_and_remainder_have_no_gap_or_overlap() {
        let start: DateTime<Utc> = "2024-02-28T00:00:00Z".parse().unwrap();
        let end: DateTime<Utc> = "2024-03-02T00:00:00.000002345Z".parse().unwrap();
        let schedule = BudgetSchedule {
            starts_at: start,
            periods: 3,
        };
        let policy = policy(end);
        let windows = schedule.windows(&policy).unwrap();
        assert_eq!(windows.len(), 3);
        assert_eq!(windows[0].starts_at, start);
        assert_eq!(
            windows[1].starts_at,
            "2024-02-29T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(
            windows[2].starts_at,
            start + Duration::days(2) + Duration::microseconds(1)
        );
        assert_eq!(windows[2].expires_at, end);
        for (i, window) in windows.iter().enumerate() {
            assert_eq!(usize::from(window.index), i);
            assert_eq!(window.family_id, policy.id);
            assert_eq!(window.series_end, end);
            assert!(!window.contains(window.starts_at - Duration::microseconds(1)));
            assert!(window.contains(window.starts_at));
            assert!(window.contains(window.expires_at - Duration::nanoseconds(1)));
            assert!(!window.contains(window.expires_at));
        }
        for pair in windows.windows(2) {
            assert_eq!(pair[0].expires_at, pair[1].starts_at);
        }
    }

    #[test]
    fn stable_ids_are_scoped_to_family_and_index() {
        let start = DateTime::<Utc>::UNIX_EPOCH;
        let schedule = BudgetSchedule {
            starts_at: start,
            periods: u8::MAX,
        };
        let mut policy = policy(start + Duration::days(MAX_POLICY_DAYS));
        let first = schedule.windows(&policy).unwrap();
        assert_eq!(first, schedule.windows(&policy).unwrap());
        let ids: BTreeSet<_> = first.iter().map(|w| &w.policy_id).collect();
        assert_eq!(ids.len(), usize::from(u8::MAX));
        policy.id = EventId::from_bytes([8; 16]);
        assert!(
            schedule
                .windows(&policy)
                .unwrap()
                .iter()
                .all(|w| !ids.contains(&w.policy_id))
        );
    }

    #[test]
    fn bounds_reject_invalid_and_unrepresentable_spans() {
        let start = DateTime::<Utc>::UNIX_EPOCH;
        let mut schedule = BudgetSchedule {
            starts_at: start,
            periods: 2,
        };
        for span in [
            Duration::seconds(-1),
            Duration::zero(),
            Duration::microseconds(1_999_999),
            Duration::days(MAX_POLICY_DAYS) + Duration::nanoseconds(1),
        ] {
            assert!(schedule.windows(&policy(start + span)).is_err());
        }
        assert!(
            schedule
                .windows(&policy(start + Duration::seconds(2)))
                .is_ok()
        );
        schedule.periods = 0;
        assert!(
            schedule
                .windows(&policy(start + Duration::seconds(2)))
                .is_err()
        );
        schedule.starts_at = DateTime::<Utc>::MIN_UTC;
        schedule.periods = 1;
        assert!(schedule.windows(&policy(DateTime::<Utc>::MAX_UTC)).is_err());
    }

    #[test]
    fn later_durable_activity_blocks_a_clock_rollback() {
        let anchor = DateTime::<Utc>::UNIX_EPOCH;
        let w = BudgetSchedule {
            starts_at: anchor,
            periods: 3,
        }
        .windows(&policy(anchor + Duration::days(3)))
        .unwrap();
        let markers = [(w[1].marker(), serde_json::Value::Bool(true))];
        assert!(!w[0].permits_history(&markers));
        assert!(w[1].permits_history(&markers));
        assert!(w[2].permits_history(&markers));
        assert!(!w[1].permits_history(&[(w[1].marker(), serde_json::Value::Null)]));
    }
}
