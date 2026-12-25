//! The roster as a running server keeps it.
//!
//! [`Seats`] holds the one [`Roster`] of the Senate this server serves, behind
//! a lock. People come from the roster the server was built with (by default
//! the configuration's); agents are seated into it as they connect
//! ([`Seats::act_as`]). A new claim goes to the registry before it is
//! published, with a second check under the write lock.
//!
//! The daemon's built-in session is a senator of the roster too, but nobody
//! acts as it over HTTP: it writes in process.
//!
//! The Speaker's office ([`Roster::office`]) is a fact of the roster and of
//! no committee's log, so nothing in a log says when it changes. [`Seats`]
//! says: every change of the roster that leaves another office is told to
//! whoever follows [`Seats::office_changes`] (every open stream, which
//! passes it on).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::{
    CommitteeId, EventId, Name, Office, Principal, Roster, RosterConfig, RosterError, SenatorName,
    Seq,
};
use tokio::sync::watch;

pub(crate) struct Seats {
    /// Shared with those who read it. A change while one of them still holds it
    /// copies it once.
    roster: RwLock<Arc<Roster>>,
    /// Serialize personal grants and team changes against writer admission.
    pub(crate) personal_gate: Arc<tokio::sync::RwLock<()>>,
    /// Whether chairs may authorize work under an appointment. Changed only
    /// under `personal_gate`, which writers hold while they rely on it.
    appointed_authority: std::sync::atomic::AtomicBool,
    /// The Speaker's office of `roster` as it is now.
    office: watch::Sender<Option<Office>>,
    /// Only committees that owe something.
    owed: Mutex<HashMap<CommitteeId, OwedEnds>>,
}

/// What a committee's log does not say yet about changes of the people. Kept
/// here and not by the committee's writer: the writer may be unable to read the
/// log, or to run at all, until the people have changed back.
#[derive(Default)]
pub(crate) struct OwedEnds {
    /// People that the committee's delegations were not compared with yet.
    pub(crate) unchecked: Vec<Arc<Roster>>,
    /// Delegations that a change ended, by grant and with the thread of each.
    /// None of them grants anything, whoever the people are by then.
    pub(crate) ended: BTreeMap<EventId, Seq>,
}

impl OwedEnds {
    pub(crate) fn is_empty(&self) -> bool {
        self.unchecked.is_empty() && self.ended.is_empty()
    }

    /// Have the delegations compared with these people too.
    pub(crate) fn check(&mut self, people: Arc<Roster>) {
        if !self.unchecked.contains(&people) {
            self.unchecked.push(people);
        }
    }
}

impl Seats {
    pub(crate) fn new(roster: Roster) -> Self {
        Self {
            office: watch::Sender::new(roster.office()),
            roster: RwLock::new(Arc::new(roster)),
            personal_gate: Default::default(),
            appointed_authority: Default::default(),
            owed: Default::default(),
        }
    }

    /// Look at what `committee` owes its log, or change it.
    pub(crate) fn owed<T>(
        &self,
        committee: &CommitteeId,
        look: impl FnOnce(&mut OwedEnds) -> T,
    ) -> T {
        let mut all = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        let owed = all.entry(committee.clone()).or_default();
        let out = look(owed);
        if owed.is_empty() {
            all.remove(committee);
        }
        out
    }

    pub(crate) fn appointed_authority(&self) -> bool {
        self.appointed_authority
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn set_appointed_authority(&self, on: bool) {
        self.appointed_authority
            .store(on, std::sync::atomic::Ordering::Release);
    }

    /// The Speaker's office, and every later change of it.
    pub(crate) fn office_changes(&self) -> watch::Receiver<Option<Office>> {
        self.office.subscribe()
    }

    /// Notify followers of [`Seats::office_changes`] even when the [`Office`]
    /// value itself did not change (for example, when triage capability toggles).
    pub(crate) fn notify_office(&self) {
        let now = self.snapshot().office();
        self.office.send_modify(|office| *office = now);
    }

    /// `roster` was changed (its lock is still held, so two changes are
    /// told in their order): tell the office if it is another one now.
    fn changed(&self, roster: &Roster) {
        let now = roster.office();
        self.office.send_if_modified(|office| {
            let moved = *office != now;
            if moved {
                *office = now;
            }
            moved
        });
    }

    /// The roster as it is now.
    pub(crate) fn snapshot(&self) -> Arc<Roster> {
        self.roster
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Change the roster under its lock.
    pub(crate) fn update<R>(&self, change: impl FnOnce(&mut Roster) -> R) -> R {
        let mut roster = self.roster.write().unwrap_or_else(PoisonError::into_inner);
        let roster = Arc::make_mut(&mut roster);
        let out = change(roster);
        self.changed(roster);
        out
    }

    /// Check before reserving a name in the store. Existing names need no write.
    pub(crate) fn needs_registration(
        &self,
        person: &Name,
        senator: &SenatorName,
    ) -> Result<bool, RosterError> {
        let roster = self.roster.read().unwrap_or_else(PoisonError::into_inner);
        if roster.built_in() == Some(senator) {
            return Err(RosterError::NotYours {
                person: person.clone(),
                senator: senator.clone(),
                reason: "it is the built-in session, which writes in process",
            });
        }
        roster.may_act_as(person, senator)?;
        Ok(senator != person && !roster.is_agent(senator))
    }

    /// Publish an agent after the durable claim.
    pub(crate) fn act_as(&self, person: &Name, senator: &SenatorName) -> Result<bool, RosterError> {
        let mut roster = self.roster.write().unwrap_or_else(PoisonError::into_inner);
        let roster = Arc::make_mut(&mut roster);
        roster.may_act_as(person, senator)?;
        let new = roster.seat(senator.clone(), person)?;
        if new {
            self.changed(roster);
        }
        Ok(new)
    }

    /// Seat an agent the log has already seen, with no person authenticating:
    /// a restarted server seats again the agents it finds in the log (their
    /// principals come from the store's registry, seated before this).
    pub(crate) fn seat_again(&self, agent: SenatorName) -> Result<bool, RosterError> {
        let mut roster = self.roster.write().unwrap_or_else(PoisonError::into_inner);
        let roster = Arc::make_mut(&mut roster);
        let new = roster.seat_again(agent)?;
        if new {
            self.changed(roster);
        }
        Ok(new)
    }

    /// Replace the people, keeping the Speaker, the built-in session, the
    /// secretaries and established names. Removing a principal cannot free
    /// their agents for another principal to register.
    pub(crate) fn replace_principals(&self, principals: Vec<Principal>) -> Result<(), RosterError> {
        let mut roster = self.roster.write().unwrap_or_else(PoisonError::into_inner);
        let roster = Arc::make_mut(&mut roster);
        // The one-principal default for a newly configured Speaker must
        // never transfer an existing Speaker to the last principal left.
        if let Some(speaker) = roster.named_speaker()
            && roster.built_in() != Some(speaker)
        {
            let owner = roster.owner_of(speaker).unwrap_or_else(|| speaker.name());
            if !principals.iter().any(|p| &p.handle == owner) {
                return Err(RosterError::UnknownSenior(owner.clone()));
            }
        }
        let mut config: RosterConfig = roster.to_config();
        for agent in &mut config.agents {
            if let Some(owner) = &agent.owner
                && !principals.iter().any(|p| &p.handle == owner)
            {
                agent.owner = None;
            }
        }
        config.principals = principals;
        *roster = rebuild(config, roster.built_in().cloned())?;
        self.changed(roster);
        Ok(())
    }
}

/// A roster from its configured form plus the built-in session, in the
/// order its rules need: a Speaker that is a principal is named before the
/// built-in session is seated (which it then runs); one that is the
/// built-in session is named after.
pub(crate) fn rebuild(
    mut config: RosterConfig,
    built_in: Option<SenatorName>,
) -> Result<Roster, RosterError> {
    let speaker = config.speaker.take();
    let names_built_in = speaker
        .as_ref()
        .is_some_and(|s| s.id.senate().is_none() && Some(s.id.name()) == built_in.as_ref());
    let mut roster = Roster::try_from(config)?;
    if !names_built_in {
        roster.name_speaker(speaker.clone())?;
    }
    if let Some(built_in) = built_in {
        roster = roster.with_built_in(built_in)?;
    }
    if names_built_in {
        roster.name_speaker(speaker)?;
    }
    Ok(roster)
}
