//! The command chain: an agent answers to the appointed chair of its committee,
//! the chair to the Speaker, and only the Speaker to a person.
//!
//! [`Chain`] is the one place that says who is above whom. A committee's writer
//! asks it who is to deal with a new event.
//!
//! What becomes of a new request ([`Chain::route`]):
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
//!
//! Whom any other event may name ([`Chain::lift`]): whoever is right above its
//! sender, and anybody beside or below. Somebody further above is replaced by
//! the one right above, unless they spoke in the thread themselves. A person may
//! name anybody, and so may the Speaker. A proposal is put to the one right above
//! in any case, who puts it to the next by a revision of their own.

use std::collections::BTreeSet;

use serde::Deserialize as _;
use serde_json::{Map, Value};

use super::{authority, chairs::ChairView, handoffs};
use crate::{
    Address, Appointment, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Handoff,
    HandoffBasis, Kind, Locale, Locator, Name, NewEvent, Office, Redirected, Roster, SenatorKind,
    SenatorName, Seq, StatusPayload, StatusState, TaskBoard, ThreadSummary, TriagePayload,
    TriageVerdict, meta, task, triage,
};

/// Who is above whom on one committee, as its writer reads it now.
pub(crate) struct Chain<'a> {
    view: &'a ChairView,
    roster: &'a Roster,
    office: Office,
    /// An appointed chair that can take work on. A person who chairs is asked
    /// by the Speaker, like any other person.
    chair: Option<&'a Appointment>,
    /// Whether the Speaker may read the committee, so that its desk can decide.
    desk: bool,
    takes_work: &'a dyn Fn(&SenatorName) -> bool,
}

/// Who runs `senator`: the owner of an agent, else the principal itself.
pub(crate) fn runs<'a>(roster: &'a Roster, senator: &SenatorName) -> Option<&'a Name> {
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
        speaker != worker && owner.is_some() && owner == runs(roster, speaker)
    })
}

/// Whether `event` is the word of the Speaker's office although its sender wrote it
/// under their own name: whatever the Speaker says, and an answer of the person who
/// runs it and may step in.
pub(crate) fn speaks_for_office(roster: &Roster, event: &NewEvent) -> bool {
    let office = roster.office();
    let speaker = office.as_ref().and_then(Office::desk_owner);
    speaker
        .zip(event.from.as_senator().filter(|_| event.kind != Kind::Chat))
        .is_some_and(|(speaker, by)| {
            speaker == by
                || event.kind == Kind::Answer
                    && roster.kind_of(by).is_human_person()
                    && runs(roster, speaker) == Some(by.name())
        })
}

/// Who wrote an event: its sender or, for the Speaker's office, who acted for it.
fn author(from: &Address, meta: &Map<String, Value>) -> Option<SenatorName> {
    match from {
        Address::Speaker => meta.get(meta::ACTED_BY)?.as_str()?.parse().ok(),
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

/// Whether `event` carries an authority of its own already: a stamp, or the
/// approval that enacted the standing order it runs for.
fn is_settled(event: &NewEvent) -> bool {
    ExecutionAuthPayload::of_new(event).is_some() || event.meta.contains_key(meta::ORDER_RUN)
}

/// Let `event` name `names` instead, and keep what its sender wrote. An office
/// is told whom a new thread was meant for.
pub(crate) fn redirect(event: &mut NewEvent, names: Redirected) {
    let now = Redirected::named_by(event);
    if now == names {
        return;
    }
    let first =
        (event.meta.get(Redirected::META_KEY)).and_then(|was| Redirected::deserialize(was).ok());
    let was = first.unwrap_or(now);
    if event.thread.is_none()
        && matches!(names.to.as_slice(), [Address::Chair | Address::Speaker])
        && let [to @ Address::Senator(_)] = asked(event).as_slice()
        && !event.meta.contains_key(meta::INTENDED)
    {
        let meant = Locator::on(event.committee.clone(), to.clone()).to_string();
        event.meta.insert(meta::INTENDED.into(), meant.into());
    }
    if let Some(assignee) = event.meta.get_mut(meta::THREAD_ASSIGNEE) {
        *assignee = serde_json::json!(names.next_owner);
    }
    names.put_in(event);
    event.meta.insert(Redirected::META_KEY.into(), was.value());
}

fn send(event: &mut NewEvent, to: Address) {
    let to = Redirected::named(&[to], None);
    redirect(event, to);
}

/// Who asks by `event`. The Speaker's office sends the invitations to a
/// conference for whoever convenes it.
pub(crate) fn sender(event: &NewEvent) -> Address {
    let invite = (event.meta.get(meta::CONFERENCE_INVITE))
        .filter(|_| event.from == Address::Speaker)
        .and_then(|invite| crate::ConferenceInvitePayload::deserialize(invite).ok());
    invite.map_or_else(|| event.from.clone(), |invite| invite.convener)
}

/// Who did not act, if `event` is the watchdog's report of that.
fn stalled(event: &NewEvent) -> Option<Address> {
    let report = event.meta.get(meta::WATCHDOG)?;
    let report = task::WatchdogPayload::deserialize(report).ok()?;
    report.recipient.parse().ok()
}

/// Who spoke in a thread themselves. Nobody goes through a superior to answer
/// them there.
#[derive(Default)]
struct Present {
    office: bool,
    people: BTreeSet<Name>,
}

impl<'a> Chain<'a> {
    /// `takes_work`: whether an agent can be given work on this committee.
    /// `reads`: whether a principal may read it, or for `None` somebody who is
    /// not known here. `None` without a Speaker.
    pub(crate) fn new(
        view: &'a ChairView,
        roster: &'a Roster,
        takes_work: &'a dyn Fn(&SenatorName) -> bool,
        reads: impl Fn(Option<&Name>) -> bool,
    ) -> Option<Self> {
        let office = roster.office()?;
        // The agent of another Senate has its desk brought to it.
        let desk = match office.desk_owner() {
            Some(owner) => runs(roster, owner).is_some_and(|runner| reads(Some(runner))),
            None => reads(None),
        };
        Some(Self {
            view,
            roster,
            chair: view.appointment().filter(|term| takes_work(&term.chair)),
            desk,
            office,
            takes_work,
        })
    }

    fn is_speaker(&self, senator: &SenatorName) -> bool {
        self.office.desk_owner() == Some(senator)
    }

    /// Whether a chair is appointed that can decide now.
    pub(crate) fn has_chair(&self) -> bool {
        self.chair.is_some()
    }

    /// Whether the Speaker may read the committee, so that something from there can
    /// be for the desk.
    pub(crate) fn has_desk(&self) -> bool {
        self.desk
    }

    /// The office that has yet to put a proposal forward, by its latest `revision`:
    /// the one it was put to. `None`: it is for a person to decide. What a former
    /// Speaker asked of a person is for the Speaker of now, who may ask again.
    pub(crate) fn decides(&self, revision: &Event) -> Option<Address> {
        let holds = |by: SenatorName| self.is_speaker(&by) || self.office.works_desk(&by);
        let is_above = match &revision.from {
            Address::Speaker => !author(&revision.from, &revision.meta).is_none_or(holds),
            from => self.above(from).is_some(),
        };
        let chair = self.has_chair() && revision.to.contains(&Address::Chair);
        is_above.then_some(if chair {
            Address::Chair
        } else {
            Address::Speaker
        })
    }

    /// The chair `senator` answers to. `None`: it answers to the Speaker, whose
    /// secretaries and those of the committee stand beside the chair, or it is
    /// the Speaker.
    fn chair_over(&self, senator: &SenatorName) -> Option<&'a Appointment> {
        self.chair.filter(|term| {
            &term.chair != senator
                && !self.is_speaker(senator)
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
    /// above its sender, unless its sender is the Speaker. Returns `false` if it
    /// still needs the approval of whoever runs the agents it asks.
    pub(crate) fn route(&self, event: &mut NewEvent) -> bool {
        if event.kind != Kind::Request || event.to.is_empty() || is_settled(event) {
            return true;
        }
        let (author, asked) = (author(&event.from, &event.meta), asked(event));
        // Not what it passes on for somebody, nor what a person chose to send
        // from its desk without an authorization.
        let own_word = event.on_behalf_of.is_none() && !event.meta.contains_key(meta::DESK_PERSON);
        let speaker = (author.as_ref()).filter(|by| own_word && self.is_speaker(by));
        let office = event.from == Address::Speaker || speaker.is_some();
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
            send(event, Address::senator(&worker));
            return true;
        }
        // A request inside a thread is a message there and starts nothing.
        if event.thread.is_some() || !self.is_undecided(event, author.as_ref(), office, &asked) {
            return true;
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
            send(event, Address::senator(&term.chair));
        } else if self.desk && !office && !self.asks_speaker(&asked) {
            send(event, Address::Speaker);
        } else {
            return false;
        }
        true
    }

    /// Whether the new root `event` waits for somebody's word that its sender,
    /// `author`, may not ask for itself. `office`: it is the Speaker's.
    fn is_undecided(
        &self,
        event: &NewEvent,
        author: Option<&SenatorName>,
        office: bool,
        asked: &[Address],
    ) -> bool {
        let now = crate::storage::now();
        let root = event.clone().into_event(Seq::ZERO, now);
        let verdict = TriagePayload::of(&root)
            .or_else(|| triage::deterministic_root_triage(&root, self.roster, Locale::En));
        if let Some(verdict) = verdict {
            return verdict.verdict == TriageVerdict::NeedsHuman;
        }
        if triage::written_by_person(&root, self.roster).is_some() {
            return false;
        }
        asked.iter().any(|to| match to {
            Address::Chair => true,
            Address::Speaker => author.is_some_and(|by| self.chair_over(by).is_some()),
            // What the office signs is not judged, and it may ask any person.
            to if office => self.roster.is_agent_address(to),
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

    /// The office right above `author`. `None`: it may ask anybody, or there is
    /// nobody above it who can read this.
    fn above(&self, author: &Address) -> Option<Address> {
        let chair = match author.as_senator() {
            _ if *author == Address::Speaker => return None,
            Some(senator) if self.is_speaker(senator) || self.is_person(senator) => return None,
            Some(senator) => self.chair_over(senator),
            // Such as a child Senate, a bot, or what comes from the Senate above.
            None => None,
        };
        let desk = self.desk.then_some(Address::Speaker);
        chair.map(|_| Address::Chair).or(desk)
    }

    fn is_person(&self, senator: &SenatorName) -> bool {
        self.roster.kind_of(senator).is_human_person()
    }

    /// The senator that `address` stands for.
    fn holder<'b>(&'b self, address: &'b Address) -> Option<&'b SenatorName> {
        match address {
            Address::Chair => self.chair.map(|term| &term.chair),
            Address::Speaker => self.office.desk_owner(),
            address => address.as_senator(),
        }
    }

    fn present(&self, thread: &[Event]) -> Present {
        let mut present = Present::default();
        for event in thread.iter().filter(|event| !crate::is_provisional(event)) {
            let by = event.uplink_chat_sender().unwrap_or(&event.from);
            let by = by.as_senator();
            // What the office only records there is said to nobody.
            present.office |= by.is_some_and(|by| self.is_speaker(by))
                || event.from == Address::Speaker
                    && TriagePayload::of(event).is_none()
                    && !event.meta.contains_key(meta::DESK_OUTCOME);
            // A person also takes part by a chat that the Speaker relays, by what
            // it sends from the desk and by the work it approves.
            let approved = ExecutionAuthPayload::of(event)
                .filter(|auth| auth.mode == ExecutionAuthMode::Direct)
                .map(|auth| auth.authorized_by);
            let by = by.filter(|by| self.is_person(by)).map(SenatorName::name);
            let by = by.or_else(|| triage::written_by_person(event, self.roster));
            present.people.extend(by.cloned());
            present.people.extend(task::desk_person(event));
            present.people.extend(approved);
        }
        present
    }

    /// Whether `to` is further above than `above`, and not `present`.
    fn is_beyond(&self, above: &Address, to: &Address, present: &Present) -> bool {
        let who = to.as_senator();
        if *to == Address::Speaker || who.is_some_and(|who| self.is_speaker(who)) {
            return *above == Address::Chair && !present.office;
        }
        who.is_some_and(|who| self.is_person(who) && !present.people.contains(who.name()))
    }

    /// Whom the new `event` of `by` is to name instead of whom it does; `None` if
    /// that may stay. `thread` is what the log holds of its thread. While it is
    /// not known, the answer is only what may have to change. An error says why
    /// it cannot be stored.
    pub(crate) fn lift(
        &self,
        event: &NewEvent,
        by: &Address,
        thread: Option<&[Event]>,
    ) -> Result<Option<Redirected>, String> {
        // The watchdog reports whoever did not act, so that is whose superior
        // has to know. A person and the Speaker have none.
        let stalled = stalled(event);
        if stalled.is_some() && event.thread.is_none() {
            // That the Speaker is away. Only the person who runs it can help.
            return Ok(None);
        }
        let over = stalled.as_ref().and_then(|stalled| self.above(stalled));
        let told = over.clone().or(stalled);
        let Some(above) = over.or_else(|| self.above(by)) else {
            return Ok(None);
        };
        let said = thread.unwrap_or_default();
        let present = self.present(said);
        let beyond = |to: &Address| self.is_beyond(&above, to, &present);
        // What is for a person in whose name somebody asked goes to that one.
        let instead = |to: &Address| {
            let asked = said.iter().filter(|e| e.on_behalf_of.as_ref() == Some(to));
            let mut asked = asked.map(|e| &e.from).filter(|from| *from != by);
            let asked = asked.find(|from| match from.as_senator() {
                Some(agent) => (self.takes_work)(agent),
                None => **from == Address::Speaker && self.desk,
            });
            asked.unwrap_or(&above).clone()
        };
        let was = Redirected::named_by(event);
        let mut now = was.clone();
        now.to.extend(told.filter(|told| !was.to.contains(told)));
        let (up, stay) = now.to.into_iter().partition::<Vec<_>, _>(beyond);
        now.to = stay;
        // A proposal waits for a person to decide, also when it names nobody.
        let proposed = event.meta.contains_key(meta::PROPOSAL);
        let proposed = proposed.then(|| above.clone());
        for to in up.iter().map(instead).chain(proposed) {
            let holder = self.holder(&to);
            let mut known = now.to.iter();
            if !known.any(|known| *known == to || holder.is_some() && self.holder(known) == holder)
            {
                now.to.push(to);
            }
        }
        let status = StatusPayload::of_new(event);
        if let Some(status) = status.filter(|status| status.state != StatusState::Archived) {
            let parks = status.state == StatusState::Suspended;
            let parks = parks && (&was.escalated_to, &was.waiting_on) == (&None, &None);
            let awaits = status.awaiting_acceptance && was.next_owner.is_none();
            if thread.is_none() && (parks || awaits) {
                return Ok(Some(now));
            }
            let task = (parks || awaits).then(|| self.task(event, said)).flatten();
            let waits_already =
                || (task.as_ref()).is_some_and(|t| t.escalation.is_some() || t.waiting.is_some());
            let misplaced = match (&was.escalated_to, &was.waiting_on) {
                (Some(person), _) => {
                    let person = Address::senior(person);
                    beyond(&person) || !person.as_senator().is_some_and(|who| self.is_person(who))
                }
                // Nobody chairs, or it would wait for itself.
                (_, Some(Address::Chair)) => {
                    (self.chair).is_none_or(|term| Some(&term.chair) == by.as_senator())
                }
                (_, Some(on)) => beyond(on),
                // It would wait for a person whom nobody tells.
                (None, None) => parks && present.people.is_empty() && !waits_already(),
            };
            if misplaced {
                if !now.to.contains(&above) {
                    now.to.push(above.clone());
                }
                now.escalated_to = None;
                now.waiting_on = Some(above.clone());
            }
            let owner = was.next_owner.clone();
            let owner = owner.or_else(|| Some(task.filter(|_| awaits)?.acceptance_owner()));
            if let Some(owner) = owner.filter(beyond) {
                now.next_owner = Some(instead(&owner));
            }
        }
        if event.meta.contains_key(meta::THREAD_ASSIGNEE) && now.next_owner != was.next_owner {
            // A mailbox is an agent's, not an office's.
            let agent = (now.next_owner.as_ref()).and_then(|to| self.holder(to));
            let agent = agent.filter(|agent| (self.takes_work)(agent));
            let agent = agent.map(Address::senator).ok_or_else(|| {
                format!("{by} may not assign a thread to a person; `{above}` decides who has it")
            })?;
            now.to = vec![agent.clone()];
            now.next_owner = Some(agent);
        }
        Ok((now != was).then_some(now))
    }

    /// The task as `thread` leaves it, before `event`.
    fn task(&self, event: &NewEvent, thread: &[Event]) -> Option<ThreadSummary> {
        let board = board_of(self.view, self.roster, thread);
        board.get(event.thread?).cloned()
    }
}

/// The tasks in `thread`, all events of one thread.
pub(crate) fn board_of(view: &ChairView, roster: &Roster, thread: &[Event]) -> TaskBoard {
    let mut board = TaskBoard::new(roster.people()).chaired_by(view.fold().clone());
    thread.iter().for_each(|event| board.observe(event));
    board
}

/// Who asked what is over with a new event in a thread, given its task `before` and
/// `after` that: whoever wrote the question and whoever put it to a person.
pub(crate) fn askers(before: &ThreadSummary, after: &ThreadSummary) -> Vec<Address> {
    let mut askers = Vec::new();
    if let Some(asked) = &before.waiting
        && after.waiting.is_none()
    {
        askers.push(asked.by.clone());
    }
    if let Some(asked) = &before.escalation
        && let Some(first) = &asked.passed_on
        && after.escalation.is_none()
    {
        askers.extend([first.by.clone(), asked.by.clone()]);
    }
    askers
}
