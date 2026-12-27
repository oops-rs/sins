//! Apply committed events to the task board.
use super::*;

impl TaskBoard {
    /// The board of a committee whose Senate's people are `people`.
    pub fn new(people: People) -> Self {
        Self {
            people,
            ..Self::default()
        }
    }

    /// A separate, on-demand fold for readers outside the task inbox.
    pub fn with_discussions(people: People) -> Self {
        Self {
            include_discussions: true,
            ..Self::new(people)
        }
    }

    /// The last seq folded in.
    pub fn head(&self) -> Seq {
        self.head
    }

    pub fn output_level(&self) -> OutputLevel {
        self.output_level
    }

    pub fn get(&self, root: Seq) -> Option<&ThreadSummary> {
        self.threads.get(&root).map(Box::as_ref)
    }

    /// Downstream `(committee, root_seq)` when the Speaker delivered `root` across committees.
    pub fn delivered_target(&self, root: Seq) -> Option<&(crate::CommitteeId, Seq)> {
        self.delivered_targets.get(&root)
    }

    /// All unarchived questions from one author, including desk discussions.
    pub fn open_questions_by<'a>(
        &'a self,
        author: &'a Address,
    ) -> impl Iterator<Item = &'a ThreadSummary> {
        self.threads
            .values()
            .chain(self.discussions.values())
            .map(Box::as_ref)
            .filter(move |thread| {
                &thread.from == author
                    && thread.kind == Kind::Question
                    && thread.state != StatusState::Archived
            })
    }

    /// Threads in `state` (all when `None`), longest in that state first.
    pub fn threads(&self, state: Option<StatusState>) -> Vec<&ThreadSummary> {
        self.threads_where(|t| state.is_none_or(|s| t.state == s))
    }

    /// The threads `keep` accepts, longest in their state first.
    pub(crate) fn threads_where(
        &self,
        keep: impl Fn(&ThreadSummary) -> bool,
    ) -> Vec<&ThreadSummary> {
        let mut out: Vec<_> = self
            .threads
            .values()
            .map(Box::as_ref)
            .filter(|t| keep(t))
            .collect();
        out.sort_by_key(|t| (t.since, t.root));
        out
    }

    /// Committee discussion threads in addition to tasks. Unanswered standalone
    /// notes and chats do not form discussion threads until they get a reply.
    pub fn committee_threads(
        &self,
        state: Option<StatusState>,
        include_archived: bool,
        before: Option<Seq>,
        limit: usize,
    ) -> Vec<&ThreadSummary> {
        let mut rows: Vec<_> = self
            .threads
            .values()
            .chain(self.discussions.values().filter(|t| {
                t.updated > t.root
                    || matches!(t.kind, Kind::Question | Kind::Request)
                    || t.activity
                        .as_ref()
                        .is_some_and(|a| a.other_committee.is_some())
            }))
            .map(Box::as_ref)
            .filter(|t| state.is_none_or(|s| t.state == s))
            .filter(|t| include_archived || t.state != StatusState::Archived)
            .filter(|t| before.is_none_or(|before| t.updated < before))
            .collect();
        rows.sort_unstable_by_key(|t| std::cmp::Reverse(t.updated));
        rows.truncate(limit);
        rows
    }

    /// [`TaskBoard::threads`] narrowed to those addressed to `agent`: one
    /// agent's inbox, not its person's.
    pub fn threads_for(
        &self,
        agent: &SenatorName,
        state: Option<StatusState>,
    ) -> Vec<&ThreadSummary> {
        self.threads_where(|t| state.is_none_or(|s| t.state == s) && t.is_for(agent))
    }

    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        // Raw bot messages must never reopen a task or change who owes a
        // reply. Only an admitted Speaker question enters the task board.
        if event.is_bot_chat() {
            return;
        }
        if let Some(level) = OutputLevel::of(event) {
            self.output_level = level;
        }
        if let Some(change) = crate::CommitteeSeatChange::of(event) {
            self.seat_changes
                .insert(change.senator.clone(), (event.seq, event.ts, change.action));
        }
        match event.thread {
            None => self.observe_root(event),
            Some(root) => {
                let was_awaiting = self.threads.get(&root).map(|t| t.awaiting_acceptance);
                self.observe_reply(root, event);
                self.fold_obligation(root, event, was_awaiting);
            }
        }
    }

    fn observe_root(&mut self, event: &Event) {
        self.fold_root(event, false);
    }

    // Only the authenticated query path calls this after verifying the
    // durable slot reservation. Normal inbox folding ignores control notes.
    #[cfg(feature = "memory")]
    pub(crate) fn observe_bound_root(&mut self, event: &Event) {
        self.head = event.seq;
        self.fold_root(event, true);
    }

    fn fold_root(&mut self, event: &Event, bound: bool) {
        // Put to an agent here, or to a child Senate's office: the child
        // reports on the thread as an agent would (it parks it on a person,
        // resumes it, answers it). `agents` stays this Senate's own.
        let is_task = bound
            || (matches!(event.kind, Kind::Question | Kind::Request)
                && event
                    .to
                    .iter()
                    .any(|a| self.people.is_agent_address(a) || a.as_child().is_some()))
            || is_bot_call_root(event)
            || crate::work::is_work_root(event);
        let mut agents: Vec<_> = event
            .to
            .iter()
            .filter_map(|a| self.people.as_agent(a).cloned())
            .collect();
        agents.shrink_to_fit();
        let threads = if is_task {
            &mut self.threads
        } else if self.include_discussions && is_message(event) {
            &mut self.discussions
        } else {
            return;
        };
        threads.insert(
            event.seq,
            Box::new(ThreadSummary {
                root: event.seq,
                kind: event.kind.clone(),
                from: event.from.clone(),
                on_behalf_of: event.on_behalf_of.clone(),
                to: event.to.clone(),
                agents,
                title: untitled(&event.body),
                state: StatusState::Processing,
                since: event.seq,
                since_ts: event.ts,
                updated: event.seq,
                activity: self.include_discussions.then(|| ThreadActivity {
                    last_at: event.ts,
                    last_author: activity_author(event),
                    opener: event.is_chair_discussion().then(|| activity_author(event)),
                    addressee: event
                        .to
                        .is_empty()
                        .then(|| crate::locator::intended(event).map(|locator| locator.to_string()))
                        .flatten(),
                    message_count: u64::from(is_message(event)),
                    other_committee: other_committee(event),
                }),
                steps: Vec::new(),
                links: Vec::new(),
                owner: None,
                triage: TriagePayload::of(event).map(|t| t.verdict),
                escalated_to: None,
                takeover: None,
                reason: None,
                answered: false,
                answered_by: None,
                reopened: false,
                escalation: None,
                directed: Vec::new(),
                desk_person: root_desk_person(event),
                execution_auth: crate::ExecutionAuthPayload::decode(&event.meta),
                origin: crate::Origin::of(event),
                answer_seq: None,
                answer_line: None,
                phase: None,
                artifacts: Vec::new(),
                next_owner: None,
                awaiting_acceptance: false,
                linked_downstream: None,
            }),
        );
        if is_task {
            self.obligations
                .insert(event.seq, ThreadObligations::of_root(event, &self.people));
        }
    }

    fn observe_reply(&mut self, root: Seq, event: &Event) {
        if event.from == Address::Speaker
            && let Some(outcome) = event.meta.get(meta::DESK_OUTCOME)
            && outcome.get("kind").and_then(Value::as_str) == Some("delivered")
            && let Some(committee) = outcome
                .get("committee")
                .and_then(Value::as_str)
                .and_then(|c| crate::CommitteeId::new(c).ok())
            && let Some(seq) = outcome.get("seq").and_then(Value::as_u64)
        {
            self.delivered_targets.insert(root, (committee, Seq(seq)));
        }
        let Some(thread) = self
            .threads
            .get_mut(&root)
            .or_else(|| self.discussions.get_mut(&root))
        else {
            return;
        };
        thread.updated = event.seq;
        if let Some(assignee) = mailbox_assignee(event) {
            thread.agents = self
                .people
                .as_agent(&assignee)
                .cloned()
                .into_iter()
                .collect();
            thread.next_owner = Some(assignee);
            thread.owner = None;
            return;
        }
        // An already-forwarded request authorized after the fact: the
        // server checked the grant against this root when it was written.
        if !thread.is_authorized()
            && let Some(grant) = crate::ExecutionAuthPayload::grant_of(event)
        {
            thread.execution_auth = Some(grant);
        }
        if let Some(activity) = &mut thread.activity {
            activity.last_at = event.ts;
            activity.last_author = activity_author(event);
            activity.message_count += u64::from(is_message(event));
            if activity.other_committee.is_none() {
                activity.other_committee = other_committee(event);
            }
        }
        let enter = |thread: &mut ThreadSummary, state: StatusState| {
            if thread.state != state {
                thread.state = state;
                thread.since = event.seq;
                thread.since_ts = event.ts;
            }
        };
        if event.from == Address::Speaker
            && let Some(triage) = TriagePayload::of(event)
        {
            thread.triage = Some(triage.verdict);
        }
        // A person speaking in the thread answers what was addressed to
        // them before, and ends an escalation to them: it lasts until they
        // act. A provisional answer is the Speaker's, not theirs.
        let by_person = person_of(event.uplink_chat_sender().unwrap_or(&event.from));
        let seen = seen_by_author(event);
        let mut acted = false;
        //
        // A `chat` is the exception for the escalation: a person's words in
        // a chat group are the Speaker's to read (a hand-off, a takeover),
        // and it writes the status that follows.
        if let Some(person) = &by_person
            && !is_provisional(event)
        {
            // Only what they had seen is answered; a message that carries
            // no `seen` answers everything before it.
            thread
                .directed
                .retain(|d| &d.person != person || seen.is_some_and(|s| d.seq > s));
            if event.kind != Kind::Chat
                && thread
                    .escalation
                    .as_ref()
                    .is_some_and(|e| &e.to == person && seen.is_none_or(|s| s >= e.seq))
            {
                thread.escalation = None;
                acted = true;
            }
        }
        match event.kind {
            // A provisional answer only says where the question stands: the
            // thread stays open for the agent or a person.
            Kind::Answer if is_provisional(event) => {}
            Kind::Answer => {
                thread.answered = true;
                thread.answered_by = Some(event.from.clone());
                thread.reopened = false;
                thread.answer_seq = Some(event.seq);
                thread.answer_line = Some(summarize_line(&event.body));
                // An answer from the agent does not withdraw its own
                // escalation.
                if thread.state != StatusState::Archived && thread.escalation.is_none() {
                    enter(thread, StatusState::Active);
                }
            }
            Kind::Status => {
                let Some(status) = StatusPayload::of(event) else {
                    return;
                };
                let archives = status.state == StatusState::Archived;
                let takes = status.takeover.is_some();
                // Its author takes an escalation back; so does the Senate
                // above, when the person it was passed to answered there
                // (`from: committee` is written in process only, by the
                // uplink: no senator can append as it).
                let withdraws = status.withdraw
                    && thread
                        .escalation
                        .as_ref()
                        .is_some_and(|e| e.by == event.from || event.from == Address::Committee);
                // An office of a child Senate that the root does not name
                // speaks for its own question alone: what others delivered
                // still awaits acceptance when it takes that back.
                let asked_later =
                    event.from.as_child().is_some() && !thread.to.contains(&event.from);
                if archives || takes {
                    thread.escalation = None;
                } else if withdraws && let Some(gone) = thread.escalation.take() {
                    thread
                        .directed
                        .retain(|d| !(d.escalated && d.seq == gone.seq));
                }
                if let Some(to) = &status.escalated_to
                    && !archives
                    && !takes
                {
                    thread.escalation = Some(Escalation {
                        to: to.clone(),
                        by: event.from.clone(),
                        seq: event.seq,
                        ts: event.ts,
                        reason: status.reason.clone(),
                    });
                }
                // A progress update under an escalation keeps it: the
                // thread stays parked on the person and the reason stays.
                let under_escalation = thread.escalation.is_some()
                    && !(status.escalated_to.is_some()
                        && thread
                            .escalation
                            .as_ref()
                            .is_some_and(|e| e.seq == event.seq));
                if !under_escalation {
                    enter(thread, status.state);
                    thread.reason = status.reason.clone();
                }
                if let Some(title) = status.title {
                    thread.title = title;
                }
                if let Some(steps) = status.steps {
                    thread.steps = steps;
                }
                if let Some(links) = status.links {
                    thread.links = links;
                }
                if let Some(phase) = status.phase {
                    thread.phase = Some(phase);
                }
                if !status.artifacts.is_empty() {
                    thread.artifacts = status.artifacts;
                }
                if let Some(next_owner) = status.next_owner {
                    thread.next_owner = Some(next_owner);
                }
                if archives {
                    thread.awaiting_acceptance = false;
                } else if status.awaiting_acceptance {
                    thread.awaiting_acceptance = true;
                } else if status.state == StatusState::Processing
                    && !under_escalation
                    && !(withdraws && asked_later)
                {
                    thread.awaiting_acceptance = false;
                }
                // A session is an agent's; the asker archiving its own
                // thread (it is not addressed to it) names no owner.
                let asker_only = !thread.to.contains(&event.from)
                    && (thread.from == event.from
                        || thread.on_behalf_of.as_ref() == Some(&event.from));
                if thread.owner.is_none()
                    && !asker_only
                    && let Some(session) = status.session
                    && let Some(agent) = self.people.as_agent(&event.from)
                {
                    thread.owner = Some(TaskOwner {
                        agent: agent.clone(),
                        session,
                    });
                }
                if status.escalated_to.is_some() {
                    thread.escalated_to = status.escalated_to.clone();
                }
                if status.takeover.is_some() {
                    thread.takeover = status.takeover;
                }
                if let Some(to) = status.escalated_to.filter(|_| !archives && !takes) {
                    note_directed(
                        thread,
                        event,
                        &to,
                        true,
                        status.reason.as_deref().unwrap_or(""),
                    );
                }
                return;
            }
            // Words after an answer, from anyone but its author and the
            // Speaker's own bookkeeping, ask for more.
            Kind::Question | Kind::Request | Kind::Note | Kind::Chat
                if thread.answered
                    && event.from != Address::Speaker
                    && WatchdogPayload::of(event).is_none()
                    && thread.answered_by.as_ref() != Some(&event.from) =>
            {
                thread.reopened = true;
                thread.awaiting_acceptance = false;
            }
            _ => {}
        }
        // The person's words leave an escalation's park: the agent's turn.
        if acted
            && event.kind != Kind::Answer
            && thread.state == StatusState::Suspended
            && thread.takeover.is_none()
        {
            enter(thread, StatusState::Processing);
        }
        if matches!(
            event.kind,
            Kind::Answer
                | Kind::Question
                | Kind::Request
                | Kind::Note
                | Kind::Chat
                | Kind::Decision
        ) && !is_provisional(event)
        {
            for to in event.to.iter().filter_map(person_of) {
                if by_person.as_ref() != Some(&to) {
                    note_directed(thread, event, &to, false, &event.body);
                }
            }
        }
    }
}
