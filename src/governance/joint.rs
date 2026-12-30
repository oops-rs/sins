//! Standing person-authorized routes between existing committee logs.
use crate::conference::Unrecorded;
use crate::{Address, CommitteeId, Kind, Locale};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JointScope {
    #[default]
    Execute,
    Discuss,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JointParticipants {
    /// Whoever chairs a member committee when the message is sent. Any
    /// person who has access to that committee can name its chair, so while
    /// appointed authority is off a mandate with [`JointScope::Execute`]
    /// trusts all of them to authorize requests in the other committees.
    #[default]
    Chairs,
    #[serde(rename = "all", alias = "all_members")]
    AllMembers,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JointStatus {
    Active,
    Expired,
    Dissolved,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JointMandate {
    pub name: CommitteeId,
    pub committees: Vec<CommitteeId>,
    #[serde(default)]
    pub participants: JointParticipants,
    #[serde(default)]
    pub scope: JointScope,
    #[serde(default = "default_ttl")]
    pub ttl_secs: Option<u64>,
    /// Commander's intent: what the mandate is for, in one line, so chairs
    /// and the person confirming it see the purpose, not only the names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
}

/// The longest goal a mandate keeps, in characters.
pub const GOAL_CHARS: usize = 280;

pub const fn default_ttl() -> Option<u64> {
    Some(7 * 86400)
}

impl JointMandate {
    pub fn validate(
        &self,
        now: DateTime<Utc>,
        locale: Locale,
    ) -> Result<Option<DateTime<Utc>>, &'static str> {
        if self.goal.as_deref().is_some_and(|goal| {
            goal.trim().is_empty()
                || goal.chars().count() > GOAL_CHARS
                || goal.chars().any(char::is_control)
        }) {
            return Err(locale.pick(
                "目标须为一行非空文本，最多 280 个字符。",
                "The goal must be one non-empty line of at most 280 characters.",
            ));
        }
        let unique: BTreeSet<_> = self.committees.iter().collect();
        if unique.len() < 2 || unique.len() != self.committees.len() {
            return Err(locale.pick(
                "至少需要两个不同的委员会，且不能重复。",
                "Specify at least two distinct committees without duplicates.",
            ));
        }
        self.ttl_secs
            .map(|secs| {
                i64::try_from(secs)
                    .ok()
                    .filter(|s| *s > 0)
                    .and_then(TimeDelta::try_seconds)
                    .and_then(|ttl| now.checked_add_signed(ttl))
                    .ok_or(locale.pick(
                        "有效期必须为可表示的正时长。",
                        "TTL must be a positive representable duration.",
                    ))
            })
            .transpose()
    }
}

impl JointCommittee {
    /// The note each member committee keeps of a mandate that ended: what
    /// it was, what it was for, how long it stood, and how it came out.
    pub fn roll_up(&self, summary: Option<&str>, locale: Locale) -> Option<String> {
        let ended = self.dissolved_at?;
        let m = &self.mandate;
        let committees = m
            .committees
            .iter()
            .map(CommitteeId::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        let goal = m
            .goal
            .as_deref()
            .unwrap_or_else(|| locale.pick("（未说明）", "(not stated)"));
        let lasted = duration_text(ended - self.created_at);
        let outcome = summary
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| locale.pick("（未填写总结）", "(no summary given)"));
        let who = self.authorized_by.in_text();
        Some(locale.pick(
            format!(
                "联席委员会 joint:{} 已解散。\n成员：{committees}\n目标：{goal}\n持续：{lasted}（由 {who} 授权）\n结果：{outcome}",
                m.name
            ),
            format!(
                "Joint mandate joint:{} dissolved.\nCommittees: {committees}\nGoal: {goal}\nDuration: {lasted} (authorized by {who})\nOutcome: {outcome}",
                m.name
            ),
        ))
    }
}

fn duration_text(span: TimeDelta) -> String {
    let secs = span.num_seconds().max(0);
    let (d, h, m) = (secs / 86400, secs % 86400 / 3600, secs % 3600 / 60);
    match (d, h) {
        (0, 0) => format!("{m}m"),
        (0, _) => format!("{h}h{m:02}m"),
        _ => format!("{d}d{h:02}h"),
    }
}

/// What the person says when dissolving a mandate: how it came out.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JointDissolve {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// The longest outcome summary a roll-up keeps, in characters.
pub const SUMMARY_CHARS: usize = 2000;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JointCommittee {
    #[serde(flatten)]
    pub mandate: JointMandate,
    pub authorized_by: Address,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub dissolved_at: Option<DateTime<Utc>>,
    /// How it came out, as the person who dissolved it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// The member committees whose log may not hold the note of the
    /// dissolution yet. The server goes on writing it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owed: Vec<CommitteeId>,
    /// The member committees that refused that note.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unrecorded: Vec<Unrecorded>,
}

/// Server-stamped authority on the source receipt and destination delivery.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JointProvenance {
    pub name: CommitteeId,
    pub authorized_by: Address,
}
impl JointProvenance {
    pub fn of(event: &crate::Event) -> Option<Self> {
        Some(Self {
            name: event.meta.get(crate::meta::JOINT)?.as_str()?.parse().ok()?,
            authorized_by: event
                .meta
                .get(crate::meta::JOINT_AUTHORIZER)?
                .as_str()?
                .parse()
                .ok()?,
        })
    }
    pub fn badge(&self, locale: Locale) -> String {
        let who = self.authorized_by.in_text();
        let name = &self.name;
        locale.pick(
            format!("由 {who} 通过 joint:{name} 授权"),
            format!("authorized by {who} via joint:{name}"),
        )
    }
}

/// Snapshot for CLI and API readers. The server computes status at read time.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JointInfo {
    #[serde(flatten)]
    pub joint: JointCommittee,
    pub status: JointStatus,
}

impl JointCommittee {
    pub fn info(self, now: DateTime<Utc>) -> JointInfo {
        JointInfo {
            status: self.status(now),
            joint: self,
        }
    }

    pub fn status(&self, now: DateTime<Utc>) -> JointStatus {
        if self.dissolved_at.is_some() {
            JointStatus::Dissolved
        } else if self.expires_at.is_some_and(|time| time <= now) {
            JointStatus::Expired
        } else {
            JointStatus::Active
        }
    }

    /// When it was dissolved or expired, whichever came first.
    #[cfg(feature = "memory")]
    pub(crate) fn ended(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let expired = self.expires_at.filter(|time| *time <= now);
        self.dissolved_at.into_iter().chain(expired).min()
    }

    /// Whether a member of a committee may send under the mandate, or only its chair.
    #[cfg(feature = "memory")]
    pub(crate) fn open_to(&self, is_chair: bool, is_member: bool) -> bool {
        is_chair || is_member && self.mandate.participants == JointParticipants::AllMembers
    }

    pub fn covers(
        &self,
        from: &CommitteeId,
        to: &CommitteeId,
        kind: &Kind,
        now: DateTime<Utc>,
    ) -> bool {
        self.status(now) == JointStatus::Active
            && from != to
            && self.mandate.committees.contains(from)
            && self.mandate.committees.contains(to)
            && (matches!(kind, Kind::Question | Kind::Note)
                || (*kind == Kind::Request && self.mandate.scope == JointScope::Execute))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ttl_boundary_dissolution_and_scope_are_independent() {
        let now = Utc::now();
        let mandate: JointMandate =
            serde_json::from_value(json!({"name":"audit","committees":["a","b"]}))
                .expect("valid mandate");
        let mut joint = JointCommittee {
            authorized_by: Address::Speaker,
            created_at: now,
            dissolved_at: None,
            summary: None,
            owed: vec![],
            unrecorded: vec![],
            expires_at: mandate.validate(now, Locale::En).expect("valid duration"),
            mandate,
        };
        let a = joint.mandate.committees[0].clone();
        let b = joint.mandate.committees[1].clone();
        let deadline = now + TimeDelta::days(7);
        assert!(joint.covers(
            &a,
            &b,
            &Kind::Request,
            deadline - TimeDelta::microseconds(1)
        ));
        assert!(!joint.covers(&a, &b, &Kind::Request, deadline));
        joint.expires_at = None;
        assert!(joint.covers(&b, &a, &Kind::Request, deadline));
        assert!(!joint.covers(&a, &a, &Kind::Request, now));
        assert!(!joint.covers(&a, &b, &Kind::Decision, now));
        joint.mandate.scope = JointScope::Discuss;
        assert!(!joint.covers(&a, &b, &Kind::Request, now));
        assert!(joint.covers(&a, &b, &Kind::Question, now));
        joint.dissolved_at = Some(now);
        assert!(!joint.covers(&a, &b, &Kind::Question, now));
        for secs in [0, u64::MAX] {
            joint.mandate.ttl_secs = Some(secs);
            assert!(joint.mandate.validate(now, Locale::Zh).is_err());
        }
    }

    #[test]
    fn goal_is_optional_and_validated() {
        let now = Utc::now();
        let old: JointMandate =
            serde_json::from_value(json!({"name":"audit","committees":["a","b"]}))
                .expect("a mandate stored before goals still reads");
        assert_eq!(old.goal, None);
        assert!(!serde_json::to_string(&old).expect("json").contains("goal"));
        let mut mandate: JointMandate = serde_json::from_value(
            json!({"name":"audit","committees":["a","b"],"goal":"Ship the v2 wire format"}),
        )
        .expect("mandate with a goal");
        assert!(mandate.validate(now, Locale::En).is_ok());
        for bad in ["  ", "two\nlines", &"x".repeat(GOAL_CHARS + 1)] {
            mandate.goal = Some(bad.to_owned());
            assert!(mandate.validate(now, Locale::En).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn roll_up_records_goal_duration_and_outcome_once_dissolved() {
        let now = Utc::now();
        let mandate: JointMandate = serde_json::from_value(
            json!({"name":"migrate","committees":["a","b"],"goal":"Move both to v2"}),
        )
        .expect("mandate");
        let mut joint = JointCommittee {
            authorized_by: Address::Speaker,
            created_at: now,
            dissolved_at: None,
            summary: None,
            owed: vec![],
            unrecorded: vec![],
            expires_at: None,
            mandate,
        };
        assert_eq!(joint.roll_up(Some("done"), Locale::En), None);
        joint.dissolved_at = Some(now + TimeDelta::hours(26) + TimeDelta::minutes(5));
        let note = joint
            .roll_up(Some("  Both migrated. "), Locale::En)
            .expect("note");
        assert!(note.starts_with("Joint mandate joint:migrate dissolved."));
        assert!(note.contains("Committees: a, b"));
        assert!(note.contains("Goal: Move both to v2"));
        assert!(note.contains("Duration: 1d02h"));
        assert!(note.contains("Outcome: Both migrated."));
        joint.mandate.goal = None;
        let bare = joint.roll_up(None, Locale::En).expect("note");
        assert!(bare.contains("Goal: (not stated)") && bare.contains("(no summary given)"));
    }
}
