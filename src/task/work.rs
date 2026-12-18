//! Work runs: the Speaker doing coding work on a person's request, and how a
//! run shows up in the log.
//!
//! # A run is a task thread
//!
//! A run's thread is rooted at a Speaker `note` with no `to` (nobody's
//! session is pushed it), `on_behalf_of` the person who asked, and
//! [`meta::WORK`] carrying a [`WorkRun`] in state
//! [`WorkState::Queued`]. [`TaskBoard`](crate::TaskBoard) treats such a root
//! as a task, so the run gets a card and the server's `threads` route like
//! any other task. Every later change is a Speaker `status` in the thread
//! whose `meta.work` is the run as it is now (the whole [`WorkRun`], not a
//! diff) and whose [`StatusPayload`](crate::StatusPayload) moves the card:
//! steps while it runs, the PR / branch links and the summary when it ends.
//!
//! | [`WorkState`] | card ([`StatusState`]) |
//! | --- | --- |
//! | `queued`, `running` | `processing` |
//! | `succeeded` | `active` |
//! | `failed`, `timed_out` | `suspended`, waiting on the requester |
//! | `refused` | `archived` |
//!
//! Only the Speaker writes `meta.work`; the server refuses the key from
//! senators. The latest `meta.work` in a thread is the run's state
//! ([`WorkRun::latest`]), so a restarted Speaker knows from the log alone
//! which run was in flight.
//!
//! # Whose work
//!
//! A run starts from one agent's checkpoint, so it names that agent by path
//! ([`WorkRun::target_agent`]). A person asking for "alice's work" to be
//! continued has not said which of alice's agents; that is settled against
//! the roster before a run exists, and a run never holds a person where an
//! agent belongs. The one who asked is always a person
//! ([`WorkRun::requester`]): guests and agents do not order work.
//!
//! # Branches
//!
//! The host supplies branch names. Replay preserves the recorded names
//! even when the host changes its naming convention.
//!
//! # Reassignment
//!
//! Handing an agent's work to another agent is presence, not a work run: a
//! server-written `presence` event with
//! [`PresenceState::Reassigned`](crate::PresenceState::Reassigned) and
//! [`new_owner`](crate::PresencePayload::new_owner), requested by the Speaker
//! through `Admin::reassign`. It stands until it is
//! explicitly undone (a reassignment of the agent back to itself, which
//! writes `online`); the old owner's heartbeats do not end it.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::event::{Event, Kind, StatusState, meta};
use crate::ids::{Name, Seq};
use crate::locale::Locale;
use crate::senator::SenatorName;

/// Where a run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkState {
    /// Confirmed; waiting for a runner.
    Queued,
    Running,
    Succeeded,
    /// The agent or the runner failed; any work is kept on the branch.
    Failed,
    /// The wall clock ran out; any work is kept on the branch.
    TimedOut,
    /// A rule refused the order; nothing ran.
    Refused,
}

impl WorkState {
    pub const ALL: [WorkState; 6] = [
        Self::Queued,
        Self::Running,
        Self::Succeeded,
        Self::Failed,
        Self::TimedOut,
        Self::Refused,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::Refused => "refused",
        }
    }

    /// The run is over: nothing more will happen to it on its own.
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::Running)
    }

    /// The card state this run state shows as (module docs).
    pub fn status_state(self) -> StatusState {
        match self {
            Self::Queued | Self::Running => StatusState::Processing,
            Self::Succeeded => StatusState::Active,
            Self::Failed | Self::TimedOut => StatusState::Suspended,
            Self::Refused => StatusState::Archived,
        }
    }

    /// The state in words, as the card and the thread show it.
    pub fn label(self, locale: Locale) -> &'static str {
        match self {
            Self::Queued => locale.pick("排队中", "queued"),
            Self::Running => locale.pick("运行中", "running"),
            Self::Succeeded => locale.pick("已完成", "done"),
            Self::Failed => locale.pick("失败", "failed"),
            Self::TimedOut => locale.pick("超时", "timed out"),
            Self::Refused => locale.pick("未运行", "not run"),
        }
    }
}

impl std::fmt::Display for WorkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `meta["work"]`: one run, as it is at this event. Written by the Speaker
/// only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkRun {
    /// The Speaker's run number, taken from the requesting chat sequence.
    pub run_id: u64,
    /// The person who asked and confirmed.
    pub requester: Name,
    /// The agent whose checkpoint the run starts from.
    pub target_agent: SenatorName,
    /// The task, in the requester's words.
    pub instruction: String,
    /// The branch the run creates and pushes.
    pub branch: String,
    pub state: WorkState,
    /// The checkpoint branch the run starts from (read, never written).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<String>,
    /// The checkpoint commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    /// The checkpoint's remote URL (no credentials).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_url: Option<String>,
    /// The seq of the checkpoint event the run starts from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_seq: Option<Seq>,
    /// The `chat` whose thread the request was restated and confirmed in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_in: Option<Seq>,
    /// The PR, once opened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    /// The branch head pushed, if anything was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pushed_commit: Option<String>,
    /// What was done, or why it stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// What a person could do next (after a run that did not succeed).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub next_steps: Vec<String>,
}

impl WorkRun {
    pub const META_KEY: &'static str = meta::WORK;

    /// The run carried by `event`'s `meta.work`, if the Speaker wrote it and
    /// it parses.
    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Speaker {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::WORK)?.clone()).ok()
    }

    /// The payload as a `meta` value.
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// The latest run state in a thread's events (root first, as
    /// `Admin::thread` returns them).
    pub fn latest<'a>(thread: impl IntoIterator<Item = &'a Event>) -> Option<Self> {
        thread.into_iter().filter_map(Self::of).last()
    }
}

/// Whether `event` is the root of a work run's thread (module docs).
pub fn is_work_root(event: &Event) -> bool {
    event.kind == Kind::Note
        && event.thread.is_none()
        && event.from == Address::Speaker
        && event.meta.contains_key(meta::WORK)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CommitteeId;
    use crate::event::NewEvent;
    use crate::testing::assert_senate_vocabulary;
    use chrono::Utc;

    fn c() -> CommitteeId {
        CommitteeId::new("refund-v2").unwrap()
    }

    fn run(state: WorkState) -> WorkRun {
        WorkRun {
            run_id: 7,
            requester: Name::new("bob").unwrap(),
            target_agent: "claude".parse().unwrap(),
            instruction: "把重试路径做完".into(),
            branch: "senate/refund-v2/speaker-7".into(),
            state,
            base_branch: Some("senate/refund-v2/alice".into()),
            base_commit: Some("abc".into()),
            repo_url: None,
            checkpoint_seq: Some(Seq(3)),
            requested_in: Some(Seq(7)),
            pr_url: None,
            pushed_commit: None,
            summary: None,
            next_steps: Vec::new(),
        }
    }

    #[test]
    fn a_run_round_trips_and_only_the_speakers_counts() {
        let root = NewEvent::new(c(), Kind::Note, Address::Speaker, "把重试路径做完")
            .with_meta(meta::WORK, run(WorkState::Queued).value())
            .into_event(Seq(8), Utc::now());
        assert!(is_work_root(&root));
        assert_eq!(WorkRun::of(&root), Some(run(WorkState::Queued)));
        assert_eq!(root.meta[meta::WORK]["state"], "queued");
        let forged = NewEvent::new(c(), Kind::Note, "senator::forger".parse().unwrap(), "x")
            .with_meta(meta::WORK, run(WorkState::Succeeded).value())
            .into_event(Seq(9), Utc::now());
        assert!(!is_work_root(&forged));
        assert_eq!(WorkRun::of(&forged), None);
        let done = NewEvent::new(c(), Kind::Status, Address::Speaker, "")
            .in_thread(Seq(8))
            .with_meta(meta::WORK, run(WorkState::TimedOut).value())
            .into_event(Seq(10), Utc::now());
        let latest = WorkRun::latest([&root, &forged, &done]).unwrap();
        assert_eq!(latest.state, WorkState::TimedOut);
        assert!(latest.state.is_terminal());
        assert_eq!(latest.state.status_state(), StatusState::Suspended);
        assert!(!WorkState::Running.is_terminal());
    }

    #[test]
    fn a_run_names_a_person_who_asked_and_one_agent_to_start_from() {
        let value = run(WorkState::Queued).value();
        assert_eq!(value["requester"], "bob");
        assert_eq!(value["target_agent"], "claude");
        // Neither field takes the other's shape, or a wildcard.
        for (field, bad) in [
            ("requester", "bob/claude"),
            ("requester", "senator::bob"),
            ("target_agent", "*"),
            ("target_agent", "senator::claude"),
        ] {
            let mut v = value.clone();
            v[field] = bad.into();
            assert!(
                serde_json::from_value::<WorkRun>(v).is_err(),
                "{field}={bad}"
            );
        }
    }

    #[test]
    fn a_run_state_is_labelled_in_each_language() {
        let zh: Vec<_> = WorkState::ALL.iter().map(|s| s.label(Locale::Zh)).collect();
        assert_eq!(zh, ["排队中", "运行中", "已完成", "失败", "超时", "未运行"]);
        let en: Vec<_> = WorkState::ALL.iter().map(|s| s.label(Locale::En)).collect();
        assert_eq!(
            en,
            [
                "queued",
                "running",
                "done",
                "failed",
                "timed out",
                "not run"
            ]
        );
        for label in zh.iter().chain(&en) {
            assert_senate_vocabulary(label);
        }
        // The wire name is not a label and is never translated.
        assert_eq!(WorkState::TimedOut.to_string(), "timed_out");
    }
}
