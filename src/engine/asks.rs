//! What was put to an office or a person on a committee, until they deal with it.
//!
//! What an agent is asked is a task ([`TaskBoard`](crate::TaskBoard)). The
//! Speaker, the chair and a person have no such thread for:
//!
//! - what opens a thread. For an office that is a question, a request or a note,
//!   until the office writes in the thread or relays it. For a person it is a
//!   question or a request.
//! - the permission that a terminal waits for, wherever it was put. Only its
//!   archive ends it: nobody can tell from here that anyone attended to the
//!   terminal.
//! - a question or a request inside a thread, until they say something there or
//!   whoever asked has an answer.
//! - the watchdog's report that an agent or the chair did not act, until the
//!   highest office it names or the one it is about does something.
//!
//! What is for the chair is for whoever chairs when it is read, but nobody is
//! asked by themselves: the chair's own message waits for the next chair. The
//! Speaker's office may deal with it too.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::chairs::ChairView;
use crate::{
    Address, Event, Kind, Name, People, SenatorName, Seq, StatusPayload, StatusState, docket,
    handoff, is_provisional, meta, task, worker,
};

/// One message put to an office or a person.
#[derive(Debug, Clone)]
pub(crate) struct Ask {
    pub event: Event,
    /// Those of them who did not deal with it yet.
    pub to: Vec<Address>,
    /// A terminal waits for a permission.
    pub is_prompt: bool,
    /// Who did not act, if the watchdog reports that.
    pub about: Option<Address>,
}

/// Folded from the log in order.
#[derive(Debug, Clone)]
pub(crate) struct Asks {
    head: Seq,
    chair: ChairView,
    /// By the thread whose events deal with them.
    open: BTreeMap<Seq, Vec<Ask>>,
    /// Root questions to a child Senate that nothing in their thread settles yet.
    of_children: BTreeMap<Seq, (Event, Name)>,
    /// Which Speaker a person was last told is away, and when.
    told_away: Option<(Address, DateTime<Utc>)>,
}

impl Asks {
    pub(crate) fn new(people: People) -> Self {
        Self {
            head: Seq::ZERO,
            chair: ChairView::new(people),
            open: BTreeMap::new(),
            of_children: BTreeMap::new(),
            told_away: None,
        }
    }

    pub(crate) fn head(&self) -> Seq {
        self.head
    }

    pub(crate) fn chair(&self) -> Option<&SenatorName> {
        self.chair.chair().map(|(chair, _)| chair)
    }

    /// The last note that a Speaker is away: which one, and when it was written.
    /// It opens a thread of its own, unlike a report on something that waits.
    pub(crate) fn told_away(&self) -> Option<&(Address, DateTime<Utc>)> {
        self.told_away.as_ref()
    }

    pub(crate) fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        if event.thread.is_none()
            && let Some(report) = task::WatchdogPayload::of(event)
        {
            let who = report.recipient.parse().ok();
            self.told_away = who.map(|who| (who, event.ts));
        }
        self.chair.observe(event);
        let by_chair = self.chair().is_some() && self.chair() == event.from.as_senator();
        self.follow_child(event);
        self.deal_with(event, by_chair);
        if let Some(ask) = self.put(event) {
            let at = event.thread.filter(|_| ask.is_inside());
            let at = self.open.entry(at.unwrap_or(event.seq)).or_default();
            at.push(ask);
        }
    }

    fn follow_child(&mut self, event: &Event) {
        if let Some(child) = docket::asked_of_child(event) {
            let asked = (event.clone(), child.clone());
            self.of_children.insert(event.seq, asked);
        } else if let Some(root) = event.thread
            && let Some((_, child)) = self.of_children.get(&root)
            // The office said it is held or answered for the child, the child
            // replied, or the thread is closed.
            && (event.meta.contains_key(meta::CHILD_OFFLINE)
                || matches!(&event.from, Address::Child { senate, .. } if senate == child)
                || archives(event))
        {
            self.of_children.remove(&root);
        }
    }

    fn deal_with(&mut self, event: &Event, by_chair: bool) {
        let relayed = event.meta.get(meta::RELAYED_FROM).and_then(Value::as_u64);
        let relayed = relayed.map(Seq).filter(|root| event.thread != Some(*root));
        for at in event.thread.into_iter().chain(relayed) {
            let Some(asks) = self.open.get_mut(&at) else {
                continue;
            };
            let word = Word {
                event,
                people: self.chair.people(),
                by_chair,
                inside: event.thread == Some(at),
            };
            asks.retain_mut(|ask| {
                let mut to = std::mem::take(&mut ask.to);
                to.retain(|to| !word.settles(ask, to));
                ask.to = to;
                !ask.to.is_empty()
            });
            if asks.is_empty() {
                self.open.remove(&at);
            }
        }
    }

    /// What `event` puts to an office or a person, if anything.
    fn put(&self, event: &Event) -> Option<Ask> {
        let people = self.chair.people();
        let is_prompt = event.is_hosted_approval(people);
        let asks = matches!(event.kind, Kind::Question | Kind::Request);
        let opens = event.thread.is_none() && (asks || event.kind == Kind::Note);
        let is_for = |to: &Address| match to {
            _ if is_prompt => true,
            Address::Speaker => !task::by_speaker(event) && (asks || opens),
            Address::Chair => asks || opens,
            to => asks && people.is_person_address(to) && event.from != *to,
        };
        let about = (event.thread.and(task::WatchdogPayload::of(event)))
            .and_then(|report| report.recipient.parse().ok())
            // Nobody is above these who could act instead.
            .filter(|who| *who != Address::Speaker && !people.is_person_address(who));
        let mut to: Vec<Address> = Vec::new();
        if let Some(about) = &about {
            let offices = [Address::Speaker, Address::Chair].into_iter();
            to.extend(
                offices
                    .filter(|office| event.to.contains(office) && office != about)
                    .take(1),
            );
        }
        for one in event.to.iter().filter(|to| is_for(to)) {
            if !to.contains(one) {
                to.push(one.clone());
            }
        }
        (!to.is_empty()).then(|| Ask {
            event: event.clone(),
            to,
            is_prompt,
            about,
        })
    }

    /// What is open, by thread and oldest first, and for whom. Of what one of them
    /// was asked inside a thread that is the first only. What an office was asked
    /// there counts from `inside` on and, without it, not at all.
    pub(crate) fn open(&self, inside: Option<DateTime<Utc>>) -> Vec<(&Ask, &Address)> {
        let chair = self.chair().map(Address::senator);
        let mut out: Vec<(&Ask, &Address)> = Vec::new();
        for asks in self.open.values() {
            let began = out.len();
            for ask in asks {
                for to in &ask.to {
                    let counts = !ask.is_inside()
                        || (!is_office(to) || inside.is_some_and(|from| ask.event.ts >= from))
                            && !(out[began..].iter())
                                .any(|(first, known)| first.is_inside() && *known == to);
                    let own = *to == Address::Chair && chair.as_ref() == Some(&ask.event.from);
                    if counts && !own {
                        out.push((ask, to));
                    }
                }
            }
        }
        out
    }

    /// The root questions put to a child Senate that nothing settles yet, each
    /// with the child. Whether it is offline is the server's to say.
    pub(crate) fn of_children(&self) -> impl Iterator<Item = &(Event, Name)> {
        self.of_children.values()
    }
}

impl Ask {
    /// Whether it is a message in a thread about something else.
    pub(crate) fn is_inside(&self) -> bool {
        self.event.thread.is_some() && !self.is_prompt
    }
}

fn is_office(address: &Address) -> bool {
    matches!(address, Address::Speaker | Address::Chair)
}

fn archives(event: &Event) -> bool {
    StatusPayload::of(event).is_some_and(|s| s.state == StatusState::Archived)
}

/// A later event in the thread that somebody was asked in, or one that relays it.
struct Word<'a> {
    event: &'a Event,
    people: &'a People,
    by_chair: bool,
    inside: bool,
}

impl Word<'_> {
    /// Whether it leaves `to` nothing to do about `ask`.
    fn settles(&self, ask: &Ask, to: &Address) -> bool {
        let (event, asked) = (self.event, &ask.event);
        if self.inside && archives(event) {
            return true;
        }
        if ask.is_prompt {
            return false;
        }
        if asked.thread.is_none() && is_office(to) {
            let guess = worker::is_question(asked) && is_provisional(event);
            return self.is_by(asked, to) && !guess
                || *to == Address::Speaker && docket::answered_above(asked, event);
        }
        // They can have written it before they saw the question.
        let seen = task::seen_by_author(event).is_none_or(|seen| seen >= asked.seq);
        self.inside
            && seen
            && !is_provisional(event)
            && (handoff::closes(event)
                || self.is_said_by(ask, to)
                || match &ask.about {
                    Some(about) => self.moves_on(about),
                    None => self.answers(&asked.from),
                })
    }

    /// Whether whoever holds the office `to`, or is that person, wrote it. What the
    /// Speaker asked the chair under its own name waits for the chair.
    fn is_by(&self, asked: &Event, to: &Address) -> bool {
        let event = self.event;
        match to {
            Address::Speaker => task::by_speaker(event),
            Address::Chair => {
                self.by_chair
                    || event.from == Address::Speaker
                    || task::by_speaker(event) && event.from != asked.from
            }
            to => event.uplink_chat_sender().unwrap_or(&event.from) == to,
        }
    }

    /// Whether `to` says something by it. A person's chat is their word, but an
    /// office reads it first. Who asked goes on to do so.
    fn is_said_by(&self, ask: &Ask, to: &Address) -> bool {
        self.is_by(&ask.event, to)
            && self.event.from != ask.event.from
            && (!is_office(to) || task::speaks(self.event, self.people))
    }

    /// Whether `asker` has an answer, or gives it.
    fn answers(&self, asker: &Address) -> bool {
        self.event.kind == Kind::Answer
            && (self.event.from == *asker || self.event.to.contains(asker))
    }

    /// Whether the one that was reported acts, or somebody does so instead.
    fn moves_on(&self, about: &Address) -> bool {
        let event = self.event;
        event.from == *about
            || *about == Address::Chair && self.by_chair
            || event.kind == Kind::Answer && event.on_behalf_of.as_ref() == Some(about)
            || task::mailbox_assignee(event).is_some()
    }
}

#[cfg(test)]
mod tests;
