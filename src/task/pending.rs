//! What waits for whom on a committee, and why.
use super::*;

/// Why something is on somebody's list ([`Pending`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PendingReason {
    /// Something to decide: what a task needs to know before it goes on, a
    /// proposal, who gets a message, whether a terminal may go on, or what to do
    /// about somebody who did not act.
    Decision,
    /// A request handed to the chair, to accept or to refuse
    /// ([`Handoff`](crate::Handoff)).
    Handoff,
    /// Delivered work, to accept or to send back.
    Acceptance,
    /// A question to answer, or a request to carry out.
    Answer,
    /// Something new to read in a task, or a note to an office. Nothing waits for
    /// it. A note that opens a thread and names a person is not listed: they learn
    /// of it when it is written ([`attention`]).
    News,
    /// A reason from a later version.
    #[serde(other)]
    Other,
}

impl PendingReason {
    /// Whether something waits until they act.
    pub fn waits(self) -> bool {
        self != Self::News
    }
}

/// One thing on a committee that waits for somebody, or is new to them. What
/// waits for two of them, or for two reasons, is there twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Pending {
    /// The first event of its thread.
    pub root: Seq,
    /// For whom: an agent, a person, a child Senate or an office. An office
    /// stays one, whoever holds it.
    pub on: Address,
    pub reason: PendingReason,
    /// Whose it is, when `on` is asked in their place: they are away, or did not
    /// act in time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instead_of: Vec<Address>,
    /// The event that asks for it, and when it was written.
    pub seq: Seq,
    pub since: DateTime<Utc>,
    /// Who asks, or delivered the work.
    pub from: Address,
    /// The title of its thread, or the first line of its first event.
    pub title: String,
    /// What is asked, when that is not the first event of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

#[cfg(feature = "memory")]
impl TaskBoard {
    /// What the task threads wait for, by the rule of [`ThreadSummary::waits`],
    /// and for whom: each that waits is there. With `news`, also what was said to a
    /// person after it that they did not answer ([`ThreadSummary::directed`]).
    pub(crate) fn pending(&self, news: Option<Seq>) -> Vec<Pending> {
        let mut out = Vec::new();
        for (root, thread) in &self.threads {
            if thread.state != StatusState::Archived {
                thread.pending(self.obligations.get(root), news, &mut out);
            }
        }
        out
    }
}

#[cfg(feature = "memory")]
impl ThreadSummary {
    /// The thread as it is now waits for `on`.
    pub(crate) fn waits_for(&self, on: Address, reason: PendingReason) -> Pending {
        Pending {
            root: self.root,
            on,
            reason,
            instead_of: Vec::new(),
            seq: self.since,
            since: self.since_ts,
            from: self.from.clone(),
            title: self.title.clone(),
            text: None,
        }
    }

    /// Who has the thread while no agent does.
    fn waits_for_no_agent(&self, owed: Option<&ThreadObligations>) -> Pending {
        let is_taken = owed.is_some_and(|owed| {
            let mut left = owed.recipients.iter().map(|facts| facts.relieved);
            left.any(|relief| relief == Some(Relief::TakenOver))
        });
        if let Some(person) = self.takeover.as_ref().filter(|_| is_taken) {
            return self.waits_for(Address::senior(person), PendingReason::Answer);
        }
        // It went to a person or an office. The log keeps obligations of agents only.
        if let Some(owner) = &self.next_owner {
            let mut row = self.waits_for(owner.clone(), PendingReason::Answer);
            if let Some(assigned) = owed.and_then(|owed| owed.assigned_since) {
                (row.seq, row.since) = assigned;
            }
            return row;
        }
        // Somebody has to say who gets it.
        self.waits_for(Address::Speaker, PendingReason::Decision)
    }

    /// Which agent parked the thread, if one that has it did.
    fn parked_by(&self, owed: Option<&ThreadObligations>) -> Option<Address> {
        let said = owed?.recipients.iter();
        let said = said.filter_map(|facts| Some((facts.progress?.0, &facts.recipient)));
        let (_, by) = said.filter(|(seq, _)| *seq >= self.since).max()?;
        Some(by.clone())
    }

    fn pending(&self, owed: Option<&ThreadObligations>, news: Option<Seq>, out: &mut Vec<Pending>) {
        // A person and somebody else can have one thing to decide each.
        let escalation = self.escalation.as_ref().map(|e| {
            let on = Address::senior(&e.to);
            (on, e.seq, e.ts, &e.by, &e.reason)
        });
        let waiting =
            (self.waiting.as_ref()).map(|w| (w.on.clone(), w.seq, w.ts, &w.by, &w.reason));
        for (on, seq, since, from, text) in escalation.into_iter().chain(waiting) {
            out.push(Pending {
                seq,
                since,
                from: from.clone(),
                text: text.clone(),
                ..self.waits_for(on, PendingReason::Decision)
            });
        }
        match self.waits() {
            None | Some(WaitsOn::Decision { .. }) => {}
            Some(WaitsOn::Person) if self.escalation.is_some() => {}
            Some(WaitsOn::Person) => {
                // A person works on it now, or whoever parked it named nobody:
                // then it is with the one it is done for.
                let mut row = match &self.takeover {
                    Some(person) => self.waits_for(Address::senior(person), PendingReason::Answer),
                    None => {
                        let owner = self.acceptance_owner();
                        let mut row = self.waits_for(owner, PendingReason::Decision);
                        row.from = self.parked_by(owed).unwrap_or(row.from);
                        row
                    }
                };
                row.text.clone_from(&self.reason);
                out.push(row);
            }
            Some(WaitsOn::Acceptance { owner }) => {
                let mut row = self.waits_for(owner, PendingReason::Acceptance);
                if let Some(owed) = owed
                    && let (Some((seq, since)), Some(by)) =
                        (owed.acceptance_since, &owed.delivered_by)
                {
                    (row.seq, row.since, row.from) = (seq, since, by.clone());
                }
                out.push(row);
            }
            Some(WaitsOn::Agents) => {
                let all = owed.map_or(&[][..], |owed| &owed.recipients);
                let mut open: Vec<_> = all.iter().filter(|f| f.relieved.is_none()).collect();
                // Of several, those who did not answer yet.
                if open.iter().any(|facts| facts.answered.is_none()) {
                    open.retain(|facts| facts.answered.is_none());
                }
                if open.is_empty() {
                    out.push(self.waits_for_no_agent(owed));
                }
                out.extend(open.into_iter().map(|facts| Pending {
                    seq: facts.addressed_seq,
                    since: facts.addressed_at,
                    ..self.waits_for(facts.recipient.clone(), PendingReason::Answer)
                }));
            }
        }
        let asked = self.escalation.as_ref().map(|e| e.seq);
        let new = (self.directed.iter())
            .filter(|d| news.is_some_and(|after| d.seq > after) && Some(d.seq) != asked);
        out.extend(new.map(|d| Pending {
            seq: d.seq,
            since: d.ts,
            from: d.from.clone(),
            text: Some(d.line.clone()),
            ..self.waits_for(Address::senior(&d.person), PendingReason::News)
        }));
    }
}
