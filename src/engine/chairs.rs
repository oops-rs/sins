//! Who chairs a committee, as the server reads it.
//!
//! [`ChairView`] is [`ChairFold`] with one reading added. The first agent
//! to take a seat on a committee chairs it; the log shows a seat by the
//! agent's `presence`, but the leases hold an agent's first appearance
//! unwritten (only later transitions are logged). So an agent's first
//! event of its own on the committee counts as its seat too, whichever
//! comes first. Both are facts of the log: any reader that knows the
//! Senate's people reads the same chair.

use crate::{
    Appointment, ChairFold, ChairSource, ChairState, Event, People, SecretaryFold, SenatorName, Seq,
};

/// A committee's chair, folded from its log (see the module docs).
#[derive(Debug, Clone)]
pub(crate) struct ChairView {
    fold: ChairFold,
    secretaries: SecretaryFold,
    people: People,
}

impl ChairView {
    pub(crate) fn new(people: People) -> Self {
        Self {
            fold: ChairFold::new(),
            secretaries: SecretaryFold::default(),
            people,
        }
    }

    pub(crate) fn head(&self) -> Seq {
        self.fold.head()
    }

    pub(crate) fn observe(&mut self, event: &Event) {
        if event.seq <= self.fold.head() {
            return;
        }
        self.fold.observe(event);
        self.secretaries.observe(event);
        if let Some(agent) = self.people.as_agent(&event.from) {
            self.fold.observe_agent(agent, event.seq);
        }
    }

    pub(crate) fn fold(&self) -> &ChairFold {
        &self.fold
    }

    pub(crate) fn people(&self) -> &People {
        &self.people
    }

    /// The appointment in force, if the chair may authorize work.
    pub(crate) fn appointment(&self) -> Option<&Appointment> {
        self.fold.appointment()
    }

    /// Every appointment on this committee, oldest first.
    pub(crate) fn appointments(&self) -> &[Appointment] {
        self.fold.appointments()
    }

    /// What a decision about the chair is made on.
    pub(crate) fn state(&self) -> ChairState {
        ChairState {
            chair: self.chair().map(|(chair, _)| chair.clone()),
            latest: self.appointments().last().cloned(),
        }
    }

    /// Who may appoint this committee's chair besides the Speaker.
    pub(crate) fn secretaries(&self) -> &SecretaryFold {
        &self.secretaries
    }

    /// The chair and how it was found; `None` for a committee with no
    /// event yet.
    pub(crate) fn chair(&self) -> Option<(&SenatorName, ChairSource)> {
        self.fold.chair()
    }
}
