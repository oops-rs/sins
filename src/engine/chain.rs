//! The command chain: an agent answers to the appointed chair of its committee,
//! the chair to the Speaker, and only the Speaker to a person.
//!
//! [`Chain`] is the one place that says who is above whom. A committee's writer
//! asks it what becomes of a new request:
//!
//! - what somebody gives to those right below it starts at once. A chair's work
//!   for its agents is stamped before this is asked
//!   ([`authority::assigns`]); here it is the Speaker's;
//! - anything else is for the appointed chair to decide, whoever it was put to.
//!   It is handed over as [`HandoffBasis::Chain`];
//! - what no chair can decide, its own requests among them, goes to the
//!   Speaker's desk.
//!
//! What a person writes to its own agents or to an office stays as written. So
//! does what already carries an authority of its own.

use super::{authority, chairs::ChairView, handoffs};
use crate::{
    Address, Appointment, EventId, ExecutionAuthMode, ExecutionAuthPayload, Handoff, HandoffBasis,
    Kind, Locale, Locator, Name, NewEvent, Office, Redirected, Roster, SenatorKind, SenatorName,
    Seq, TriagePayload, TriageVerdict, meta, triage,
};

/// Who is above whom on one committee, as its writer reads it now.
pub(crate) struct Chain<'a> {
    view: &'a ChairView,
    roster: &'a Roster,
    office: Office,
    /// An appointed chair that can take work on. A person who chairs is asked
    /// by the Speaker, like any other person.
    chair: Option<&'a Appointment>,
    /// Whether the Speaker may read the committee.
    desk: bool,
    takes_work: &'a dyn Fn(&SenatorName) -> bool,
}

/// Who runs `senator`: the owner of an agent, else the principal itself.
fn runs<'a>(roster: &'a Roster, senator: &SenatorName) -> Option<&'a Name> {
    let principal = || roster.principal(senator.name()).map(|p| &p.handle);
    roster.owner_of(senator).or_else(principal)
}

/// Whether `speaker` holds the office and may give `worker` work without asking
/// anybody: the same person or service runs both. A person who is Speaker has
/// its own ways to do so.
pub(crate) fn commands(roster: &Roster, speaker: &Name, worker: &SenatorName) -> bool {
    let Some(office) = roster.office().filter(|o| o.kind != SenatorKind::Person) else {
        return false;
    };
    let holder = office.desk_owner().filter(|holder| *holder == speaker);
    holder.is_some_and(|speaker| {
        let owner = roster.owner_of(worker);
        speaker != worker
            && roster.kind_of(worker) == SenatorKind::Agent
            && owner.is_some()
            && owner == runs(roster, speaker)
    })
}

/// Who wrote `event`: its sender or, for the Speaker's office, who acted for it.
fn author(event: &NewEvent) -> Option<SenatorName> {
    match &event.from {
        Address::Speaker => event.meta.get(meta::ACTED_BY)?.as_str()?.parse().ok(),
        from => from.as_senator().cloned(),
    }
}

/// Whom `event` is put to. A secretary that its text calls is told by a notice
/// of its own, so it counts only if nobody else is named.
fn asked(event: &NewEvent) -> Vec<Address> {
    let called = (event.meta.get(meta::SECRETARY_SUMMON)).and_then(|called| called.as_str());
    let others = event
        .to
        .iter()
        .filter(|to| called.is_none() || to.as_senator().map(SenatorName::as_str) != called);
    let others: Vec<_> = others.cloned().collect();
    if others.is_empty() {
        event.to.clone()
    } else {
        others
    }
}

/// Whether somebody with the authority for it has settled what becomes of
/// `event`, or who picks its recipient. The server writes as the committee.
fn is_settled(event: &NewEvent) -> bool {
    event.from == Address::Committee
        || ExecutionAuthPayload::of_new(event).is_some()
        || [
            meta::ACTION_DISPATCH,
            meta::CHAIR_DISCUSSION,
            meta::HANDOFF,
            meta::ORDER_RUN,
            meta::PICK,
        ]
        .iter()
        .any(|key| event.meta.contains_key(*key))
}

/// Send `event` to `to` instead, and keep what its sender wrote.
fn redirect(event: &mut NewEvent, to: Address) {
    if event.to != [to.clone()] {
        let was = Redirected {
            to: std::mem::replace(&mut event.to, vec![to]),
        };
        event.meta.insert(Redirected::META_KEY.into(), was.value());
    }
}

impl<'a> Chain<'a> {
    /// `takes_work`: whether an agent can be given work on this committee.
    /// `reads`: whether a principal may read it. `None` without a Speaker.
    pub(crate) fn new(
        view: &'a ChairView,
        roster: &'a Roster,
        takes_work: &'a dyn Fn(&SenatorName) -> bool,
        reads: impl Fn(&Name) -> bool,
    ) -> Option<Self> {
        let office = roster.office()?;
        let runner = office.desk_owner().and_then(|owner| runs(roster, owner));
        Some(Self {
            view,
            roster,
            chair: view.appointment().filter(|term| {
                roster.kind_of(&term.chair) == SenatorKind::Agent && takes_work(&term.chair)
            }),
            desk: runner.is_some_and(reads),
            office,
            takes_work,
        })
    }

    /// The chair `senator` answers to. `None`: it answers to the Speaker, whose
    /// secretaries and those of the committee stand beside the chair, or it is
    /// the Speaker.
    fn chair_over(&self, senator: &SenatorName) -> Option<&'a Appointment> {
        self.chair.filter(|term| {
            &term.chair != senator
                && self.office.desk_owner() != Some(senator)
                && !self.office.works_desk(senator)
                && self.view.secretaries().current(senator).is_none()
        })
    }

    /// The agent `speaker` puts to work by naming `to`, with the term under
    /// which it chairs, if it does.
    fn starts(
        &self,
        speaker: &SenatorName,
        to: &Address,
    ) -> Option<(SenatorName, Option<EventId>)> {
        let worker = match to {
            Address::Chair => &self.chair?.chair,
            to => to.as_senator()?,
        };
        let term = self.chair.filter(|term| &term.chair == worker);
        let over = self.chair_over(worker);
        (over.is_none_or(|term| &term.chair == speaker)
            && commands(self.roster, speaker.name(), worker)
            && (self.takes_work)(worker))
        .then(|| (worker.clone(), term.map(|term| term.id.clone())))
    }

    /// See that the new request `event` waits for nobody but whoever is right
    /// above its sender, unless its sender is the Speaker.
    pub(crate) fn route(&self, event: &mut NewEvent) {
        if event.kind != Kind::Request || event.to.is_empty() || is_settled(event) {
            return;
        }
        let (author, asked) = (author(event), asked(event));
        let signed = event.from == Address::Speaker;
        // Not what it passes on for somebody, nor what a person chose to send
        // from its desk without an authorization.
        let own_word = event.on_behalf_of.is_none()
            && event.source.is_none()
            && !event.meta.contains_key(meta::DESK_PERSON);
        let speaker =
            (author.as_ref()).filter(|by| own_word && self.office.desk_owner() == Some(*by));
        if let Some(speaker) = speaker
            && let [to] = asked.as_slice()
            && let Some((worker, appointment)) = self.starts(speaker, to)
        {
            let stamp = ExecutionAuthPayload {
                authorized_by: speaker.name().clone(),
                mode: ExecutionAuthMode::Speaker { appointment },
                note: None,
                target_event_id: None,
            };
            event
                .meta
                .insert(meta::EXECUTION_AUTH.into(), stamp.value());
            return redirect(event, Address::senator(&worker));
        }
        // A request inside a thread is a message there and starts nothing.
        if event.thread.is_some() || !self.is_undecided(event, author.as_ref(), &asked) {
            return;
        }
        let asker = handoffs::asker(&event.from, event.on_behalf_of.as_ref(), &event.meta);
        let down =
            (asked.iter()).any(|to| *to == Address::Chair || self.roster.is_agent_address(to));
        let chair = self.chair.filter(|term| {
            let not_its_own = |who: &Option<SenatorName>| who.as_ref() != Some(&term.chair);
            asker.is_some()
                && not_its_own(&asker)
                && not_its_own(&author)
                // What a secretary asks of those above goes past the chair.
                && (down || (author.as_ref()).is_none_or(|by| self.chair_over(by).is_some()))
                // What the Speaker asks goes to a chair that can give it out.
                && (speaker.is_none() || asked.iter().all(|to| self.gives_out(term, to)))
        });
        if let Some(term) = chair {
            let mut handoff = Handoff::new(HandoffBasis::Chain, term.id.clone());
            handoff.asked_for = match asked.as_slice() {
                [Address::Senator(one)] if one != &term.chair => Some(one.clone()),
                _ => None,
            };
            // The verdict on a relayed message named the person.
            event.meta.remove(meta::TRIAGE);
            event.meta.insert(meta::HANDOFF.into(), handoff.value());
            redirect(event, Address::senator(&term.chair));
        } else if self.desk && !signed && speaker.is_none() && !self.asks_speaker(&asked) {
            if let [to @ Address::Senator(_)] = asked.as_slice()
                && !event.meta.contains_key(meta::INTENDED)
            {
                let meant = Locator::on(event.committee.clone(), to.clone());
                let meant = meant.to_string().into();
                event.meta.insert(meta::INTENDED.into(), meant);
            }
            redirect(event, Address::Speaker);
        }
    }

    /// Whether the new root `event` waits for somebody's word that its sender,
    /// `author`, may not ask for itself.
    fn is_undecided(
        &self,
        event: &NewEvent,
        author: Option<&SenatorName>,
        asked: &[Address],
    ) -> bool {
        let now = crate::storage::now();
        let root = event.clone().into_event(Seq::ZERO, now);
        let verdict = TriagePayload::of(&root)
            .or_else(|| triage::deterministic_root_triage(&root, self.roster, Locale::En));
        if let Some(verdict) = verdict {
            return verdict.verdict == TriageVerdict::NeedsHuman;
        }
        if triage::is_by_person(&root, self.roster) {
            return false;
        }
        asked.iter().any(|to| match to {
            Address::Chair => true,
            Address::Speaker => author.is_some_and(|by| self.chair_over(by).is_some()),
            // What the office signs is not judged, and it may ask any person.
            to if event.from == Address::Speaker => self.roster.is_agent_address(to),
            to => self.roster.is_person_address(to),
        })
    }

    /// Whether the chair of `term` can put `to` to work, or is meant itself.
    fn gives_out(&self, term: &Appointment, to: &Address) -> bool {
        *to == Address::Chair
            || to.as_senator().is_some_and(|worker| {
                worker == &term.chair
                    || authority::assigns(self.view, self.roster, &term.chair, worker).is_some()
            })
    }

    /// Whether the person who is Speaker is the one `asked` would wait for: that
    /// is right above whoever has no chair, so it stays as it is.
    fn asks_speaker(&self, asked: &[Address]) -> bool {
        let speaker = (self.office.kind == SenatorKind::Person)
            .then(|| self.office.desk_owner())
            .flatten();
        speaker.is_some_and(|speaker| {
            asked.iter().all(|to| {
                to.as_senator()
                    .is_some_and(|to| runs(self.roster, to) == Some(speaker.name()))
            })
        })
    }
}
