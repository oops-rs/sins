//! Per-recipient obligations, relief and watchdog state.
use super::*;

/// `meta` key naming a solicited external-bot call on a Speaker root.
pub const BOT_CALL_ID_META: &str = meta::BOT_CALL_ID;
/// `meta` key of a server watchdog note ([`WatchdogPayload`]).
pub const WATCHDOG_META: &str = meta::WATCHDOG;

/// Whether `event` is the root of a solicited external-bot call: a
/// `question` or `request` the Speaker wrote to a guest, carrying
/// [`BOT_CALL_ID_META`]. It is a task thread: the guest owes an answer.
pub fn is_bot_call_root(event: &Event) -> bool {
    matches!(event.kind, Kind::Question | Kind::Request)
        && event.thread.is_none()
        && event.from == Address::Speaker
        && event.meta.contains_key(BOT_CALL_ID_META)
        && event.to.iter().any(|a| a.as_guest().is_some())
}

/// Whether `address` is a recipient a task thread holds to account: an
/// agent, a guest (a solicited bot) or a child Senate's office. People,
/// the Speaker, the chair link and the committee are not.
fn is_obligated(address: &Address, people: &People) -> bool {
    people.is_agent_address(address) || address.as_guest().is_some() || address.as_child().is_some()
}

/// Why a recipient owes the thread nothing more, whether it answered or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Relief {
    /// The thread was explicitly assigned to someone else.
    Reassigned,
    /// A person took the thread over.
    TakenOver,
}

/// What the log says about one addressed recipient of a task thread, since
/// it was last asked (the root, or a later `request`/`question` naming it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecipientFacts {
    pub recipient: Address,
    /// The event that opened the recipient's current obligation window.
    pub addressed_seq: Seq,
    pub addressed_at: DateTime<Utc>,
    /// Its (non-provisional) answer in this window: its own, or one written
    /// on its behalf ([`RecipientFacts::covered`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered: Option<(Seq, DateTime<Utc>)>,
    /// The answer was written on its behalf by someone else (a cover).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub covered: bool,
    /// Its latest `status` (or its own message) in this window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<(Seq, DateTime<Utc>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relieved: Option<Relief>,
    /// The latest of: when it was asked, its progress, its answer.
    pub last_recipient_activity: DateTime<Utc>,
}

impl RecipientFacts {
    fn asked(recipient: Address, event: &Event) -> Self {
        Self {
            recipient,
            addressed_seq: event.seq,
            addressed_at: event.ts,
            answered: None,
            covered: false,
            progress: None,
            relieved: None,
            last_recipient_activity: event.ts,
        }
    }

    fn ask_again(&mut self, event: &Event) {
        *self = Self::asked(self.recipient.clone(), event);
    }
}

/// A watchdog note already in a thread's log ([`WatchdogPayload`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchdogMark {
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    pub phase: WatchdogPhase,
    pub recipient: String,
}

/// The stall a watchdog note reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogPhase {
    /// A recipient is unseated or away and has not answered.
    OrphanedRecipient,
    /// A released request has had no status or answer from a recipient.
    SilentRequest,
    /// Delivered work has awaited acceptance with nobody acting on it.
    StaleAcceptance,
    /// An action dispatch's seat reported `started` and no verified
    /// `completed` or `failed` followed ([`crate::action`]).
    ActionStartedSilent,
}

impl WatchdogPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrphanedRecipient => "orphaned_recipient",
            Self::SilentRequest => "silent_request",
            Self::StaleAcceptance => "stale_acceptance",
            Self::ActionStartedSilent => "action_started_silent",
        }
    }
}

/// `meta["watchdog"]` on a `note` the server (`from: committee`) writes in a
/// stalled task thread. The notes in the log are the watchdog's only
/// memory: what was already reported is folded from them
/// ([`ThreadObligations::watchdog`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchdogPayload {
    pub root: Seq,
    pub recipient: String,
    pub phase: WatchdogPhase,
    pub age_secs: u64,
}

impl WatchdogPayload {
    /// The payload of a watchdog note: only the committee's own.
    pub fn of(event: &Event) -> Option<Self> {
        Self::in_note(&event.kind, &event.from, &event.meta)
    }

    /// The same of a note that is not stored yet.
    #[cfg(feature = "memory")]
    pub(crate) fn of_new(event: &crate::NewEvent) -> Option<Self> {
        Self::in_note(&event.kind, &event.from, &event.meta)
    }

    fn in_note(kind: &Kind, from: &Address, meta: &Map<String, Value>) -> Option<Self> {
        if *kind != Kind::Note || *from != Address::Committee {
            return None;
        }
        Self::deserialize(meta.get(WATCHDOG_META)?).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// The per-recipient obligations of one task thread, folded from its log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadObligations {
    pub root: Seq,
    /// The root is a solicited external-bot call ([`is_bot_call_root`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bot_call: bool,
    /// The root waited for a triage verdict ([`needs_triage`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub gated: bool,
    pub recipients: Vec<RecipientFacts>,
    /// When the thread last started awaiting acceptance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_since: Option<(Seq, DateTime<Utc>)>,
    /// Who delivered the work that awaits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_by: Option<Address>,
    /// When the thread last went to somebody else
    /// ([`ThreadSummary::next_owner`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_since: Option<(Seq, DateTime<Utc>)>,
    /// Watchdog notes already in the thread, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub watchdog: Vec<WatchdogMark>,
}

impl ThreadObligations {
    pub(super) fn of_root(event: &Event, people: &People) -> Self {
        let mut recipients: Vec<RecipientFacts> = Vec::new();
        for to in event.to.iter().filter(|a| is_obligated(a, people)) {
            if !recipients.iter().any(|r| &r.recipient == to) {
                recipients.push(RecipientFacts::asked(to.clone(), event));
            }
        }
        // Most threads have one, and a grown Vec has room for four.
        recipients.shrink_to_fit();
        Self {
            root: event.seq,
            bot_call: is_bot_call_root(event),
            gated: needs_triage(event, people),
            recipients,
            acceptance_since: None,
            delivered_by: None,
            assigned_since: None,
            watchdog: Vec::new(),
        }
    }

    pub fn recipient(&self, recipient: &Address) -> Option<&RecipientFacts> {
        self.recipients.iter().find(|r| &r.recipient == recipient)
    }

    /// Whether a watchdog note for `phase` and `recipient` was already
    /// written after `window` (the seq the stalled window opened at).
    pub fn reported(&self, phase: WatchdogPhase, recipient: &str, window: Seq) -> bool {
        self.watchdog
            .iter()
            .any(|m| m.phase == phase && m.recipient == recipient && m.seq > window)
    }

    /// From `event` on the thread is for `to` alone.
    pub(super) fn assign(&mut self, to: Option<&Address>, event: &Event) {
        self.assigned_since = Some((event.seq, event.ts));
        for facts in &mut self.recipients {
            if Some(&facts.recipient) != to {
                facts.relieved = Some(Relief::Reassigned);
            }
        }
        if let Some(to) = to {
            self.ask(to, event);
        }
    }

    fn ask(&mut self, recipient: &Address, event: &Event) {
        match self
            .recipients
            .iter_mut()
            .find(|r| &r.recipient == recipient)
        {
            Some(facts) => facts.ask_again(event),
            None => self
                .recipients
                .push(RecipientFacts::asked(recipient.clone(), event)),
        }
    }
}

/// Where one recipient's obligation stands ([`classify_recipient`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecipientObligation {
    /// The root still waits for a verdict, or was parked on a person.
    AwaitingTriage,
    /// Its seat on the committee was explicitly taken away.
    Unseated,
    /// Its presence is absent, taken over or reassigned.
    AbsentOrOffline,
    /// Delivered, and it has said nothing since.
    DeliveredSilent,
    /// It answered, and the thread awaits the opener's acceptance.
    AwaitingAcceptance,
    /// It reported progress but has not answered yet.
    Active,
    /// It answered (itself or covered).
    Answered,
    /// It owes nothing any more: reassigned or taken over.
    Relieved,
}

/// One recipient's obligation, as of `now`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecipientStatus {
    pub recipient: Address,
    pub obligation: RecipientObligation,
    /// Since when the obligation has been in this state.
    pub since: DateTime<Utc>,
    pub age_secs: u64,
    /// The seq its current obligation window opened at.
    pub window: Seq,
    pub last_recipient_activity: DateTime<Utc>,
    /// The person answerable for it: the agent's owner, else the thread's
    /// opener when a person, else the person it is escalated to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accountable_person: Option<Name>,
}

/// Live inputs to [`classify_recipient`] that the log does not hold.
#[derive(Debug, Clone, Copy)]
pub struct ObligationInputs<'a> {
    /// Each agent's live presence and since when.
    pub presence: &'a BTreeMap<SenatorName, (crate::PresenceState, DateTime<Utc>)>,
    /// For the owners of agents.
    pub roster: Option<&'a crate::Roster>,
    pub now: DateTime<Utc>,
}

/// Classify one recipient of a task thread. Pure: everything it reads is
/// passed in. `unseated_since` is when its seat was taken away, if it was.
pub fn classify_recipient(
    thread: &ThreadSummary,
    obligations: &ThreadObligations,
    facts: &RecipientFacts,
    unseated_since: Option<DateTime<Utc>>,
    people: &People,
    inputs: ObligationInputs<'_>,
) -> RecipientStatus {
    let agent = people.as_agent(&facts.recipient);
    let gated = obligations.gated
        && !thread.is_authorized()
        && match thread.triage {
            None => true,
            Some(TriageVerdict::NeedsHuman) => {
                thread.escalation.is_some() || thread.state == StatusState::Suspended
            }
            Some(_) => false,
        };
    let away = agent
        .and_then(|a| inputs.presence.get(a))
        .filter(|(state, _)| state.has_left());
    let (obligation, since) = if let Some((_, at)) = facts.answered {
        match obligations.acceptance_since {
            Some((_, accepting)) if thread.awaiting_acceptance => {
                (RecipientObligation::AwaitingAcceptance, accepting.max(at))
            }
            _ => (RecipientObligation::Answered, at),
        }
    } else if facts.relieved.is_some() {
        (RecipientObligation::Relieved, facts.last_recipient_activity)
    } else if let Some(at) = unseated_since {
        (RecipientObligation::Unseated, at.max(facts.addressed_at))
    } else if let Some((_, at)) = away {
        (
            RecipientObligation::AbsentOrOffline,
            (*at).max(facts.addressed_at),
        )
    } else if gated {
        (RecipientObligation::AwaitingTriage, facts.addressed_at)
    } else if let Some((_, at)) = facts.progress {
        (RecipientObligation::Active, at)
    } else {
        (RecipientObligation::DeliveredSilent, facts.addressed_at)
    };
    let person = |a: &Address| {
        a.as_senator()
            .filter(|s| people.is_person(s))
            .map(|s| s.name().clone())
    };
    let accountable_person = agent
        .and_then(|a| inputs.roster.and_then(|r| r.owner_of(a)).cloned())
        .or_else(|| person(&thread.from))
        .or_else(|| thread.on_behalf_of.as_ref().and_then(person))
        .or_else(|| thread.escalated_now().cloned())
        .or_else(|| thread.escalated_to.clone());
    RecipientStatus {
        recipient: facts.recipient.clone(),
        obligation,
        since,
        age_secs: u64::try_from((inputs.now - since).num_seconds()).unwrap_or(0),
        window: facts.addressed_seq,
        last_recipient_activity: facts.last_recipient_activity,
        accountable_person,
    }
}

impl TaskBoard {
    /// The per-recipient obligations of the task thread rooted at `root`.
    pub fn obligations(&self, root: Seq) -> Option<&ThreadObligations> {
        self.obligations.get(&root)
    }

    /// When `agent`'s seat on the committee was taken away, if it is
    /// unseated now.
    pub fn unseated_since(&self, agent: &SenatorName) -> Option<DateTime<Utc>> {
        self.seat_changes
            .get(agent)
            .filter(|(_, _, action)| *action == crate::CommitteeSeatAction::Unseat)
            .map(|(_, ts, _)| *ts)
    }

    /// Every recipient's obligation on an open task thread; empty for an
    /// archived or unknown one.
    pub fn recipient_obligations(
        &self,
        root: Seq,
        inputs: ObligationInputs<'_>,
    ) -> Vec<RecipientStatus> {
        let (Some(thread), Some(obligations)) =
            (self.threads.get(&root), self.obligations.get(&root))
        else {
            return Vec::new();
        };
        if thread.state == StatusState::Archived {
            return Vec::new();
        }
        obligations
            .recipients
            .iter()
            .map(|facts| {
                let unseated = self
                    .people
                    .as_agent(&facts.recipient)
                    .and_then(|a| self.unseated_since(a));
                classify_recipient(thread, obligations, facts, unseated, &self.people, inputs)
            })
            .collect()
    }

    /// Fold a reply into the obligations of its thread, after the thread
    /// itself took it in. `was_awaiting` is whether the thread awaited
    /// acceptance before.
    pub(super) fn fold_obligation(&mut self, root: Seq, event: &Event, was_awaiting: Option<bool>) {
        let (Some(thread), Some(ob)) = (self.threads.get(&root), self.obligations.get_mut(&root))
        else {
            return;
        };
        if let Some(mark) = WatchdogPayload::of(event) {
            ob.watchdog.push(WatchdogMark {
                seq: event.seq,
                ts: event.ts,
                phase: mark.phase,
                recipient: mark.recipient,
            });
            return;
        }
        if !thread.awaiting_acceptance {
            (ob.acceptance_since, ob.delivered_by) = (None, None);
        } else if was_awaiting != Some(true) || ob.acceptance_since.is_none() {
            ob.acceptance_since = Some((event.seq, event.ts));
            ob.delivered_by = Some(event.from.clone());
        }
        if is_provisional(event) {
            return;
        }
        if let Some(assignee) = mailbox_assignee(event) {
            let assignee = Some(&assignee).filter(|to| is_obligated(to, &self.people));
            ob.assign(assignee, event);
            return;
        }
        let by_recipient = |r: &RecipientFacts| r.recipient == event.from;
        match event.kind {
            Kind::Answer => {
                for facts in ob.recipients.iter_mut().filter(|r| {
                    r.recipient == event.from || event.on_behalf_of.as_ref() == Some(&r.recipient)
                }) {
                    facts.answered = Some((event.seq, event.ts));
                    facts.covered = facts.recipient != event.from;
                    facts.last_recipient_activity = event.ts;
                }
            }
            Kind::Status => {
                if StatusPayload::of(event).is_some_and(|s| s.takeover.is_some()) {
                    for facts in ob.recipients.iter_mut().filter(|r| r.answered.is_none()) {
                        facts.relieved = Some(Relief::TakenOver);
                    }
                }
                for facts in ob.recipients.iter_mut().filter(|r| by_recipient(r)) {
                    facts.progress = Some((event.seq, event.ts));
                    facts.last_recipient_activity = event.ts;
                }
            }
            Kind::Question | Kind::Request | Kind::Note
                if ob.recipients.iter().any(by_recipient) =>
            {
                for facts in ob.recipients.iter_mut().filter(|r| by_recipient(r)) {
                    facts.progress = Some((event.seq, event.ts));
                    facts.last_recipient_activity = event.ts;
                }
            }
            // A follow-up ask opens a new window for whom it names. One that
            // names nobody is for all that have the thread by then.
            Kind::Question | Kind::Request => {
                let asked: Vec<Address> = if !event.to.is_empty() {
                    let named = event.to.iter().filter(|a| is_obligated(a, &self.people));
                    named.cloned().collect()
                } else if self.offered.contains(&root) {
                    thread.agents.iter().map(Address::senator).collect()
                } else {
                    let left = |r: &&RecipientFacts| r.relieved != Some(Relief::Reassigned);
                    let still = ob.recipients.iter().filter(left);
                    still.map(|r| r.recipient.clone()).collect()
                };
                for to in &asked {
                    ob.ask(to, event);
                }
            }
            _ => {}
        }
    }
}
