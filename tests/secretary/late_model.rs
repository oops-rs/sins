//! Random runs of up to three callers at once, checked against a model of the
//! last accepted change.
//!
//! Two secretaries, three committees. Writes on every committee are slow, fail
//! or lose their reply, and writers die. Logs cannot be read for a while. Seats
//! and chairs change, committees are archived, the switch is turned, callers
//! leave, and the server restarts with writes on their way, also under another
//! Speaker.
//!
//! A change is accepted when it is stored. The store notes that, and how long
//! each log was at that moment. [`judge`] then reads everything else from the
//! logs, with a fold of its own, and compares it with what replies and listings
//! said was settled.
use std::collections::{BTreeMap, VecDeque};

use futures::future::{BoxFuture, join_all};
use sins::{ChairPayload, CommitteeSeatChange, SecretaryAction, SecretaryPayload};
use tokio::{
    sync::watch,
    time::{Instant, sleep, timeout},
};

use super::{walk::Dice, *};

const ON: [&str; 3] = ["ios", "web", "ops"];
const WHO: [&str; 2] = ["clerk", "next"];

type Heads = BTreeMap<CommitteeId, Seq>;

impl Dice {
    fn one_in(&mut self, n: u64) -> bool {
        self.roll(n) == 0
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.roll(from.len() as u64) as usize]
    }

    fn seconds(&mut self, below: u64) -> Duration {
        Duration::from_secs(self.roll(below))
    }
}

/// What becomes of one write: it waits, is stored unless a fault comes in, and
/// its caller waits again.
#[derive(Debug)]
struct Plan {
    before: Duration,
    fault: Option<Act>,
    after: Duration,
    /// For any event, not only a secretary's appointment or its end.
    any: bool,
}

/// A change the server stored.
#[derive(Clone)]
struct Accepted {
    id: EventId,
    secretary: SenatorName,
    by: SenatorName,
    committees: BTreeSet<CommitteeId>,
    /// Where the change says it kept an appointment.
    kept: BTreeSet<CommitteeId>,
    /// How long the logs were before and after it was stored.
    before: Heads,
    after: Heads,
}

/// What a reply or a listing said about a change.
#[derive(Clone)]
struct Claim {
    change: EventId,
    pending: BTreeSet<CommitteeId>,
    heads: Heads,
    source: &'static str,
}

/// What is planned and what happened, over all servers of one run.
#[derive(Default)]
struct Book {
    appends: Mutex<BTreeMap<CommitteeId, VecDeque<Plan>>>,
    /// For the records of changes.
    puts: Mutex<VecDeque<Plan>>,
    /// How many reads of a log still fail.
    unreadable: Mutex<BTreeMap<CommitteeId, u64>>,
    /// Every change a caller sent: whose it is and what it names.
    sent: Mutex<Vec<(EventId, &'static str, Vec<&'static str>)>>,
    accepted: Mutex<Vec<Accepted>>,
    claims: Mutex<Vec<Claim>>,
    /// Writes that took longer than the server waits.
    late: AtomicUsize,
    wrong: Mutex<Vec<String>>,
    story: Mutex<Vec<String>>,
}

impl Book {
    fn latest(&self, secretary: &str) -> Option<Accepted> {
        let accepted = self.accepted.lock().unwrap();
        let mine = |a: &&Accepted| a.secretary == seat(secretary);
        accepted.iter().rfind(mine).cloned()
    }

    fn tell(&self, what: String) {
        self.story.lock().unwrap().push(what);
    }

    fn wrong(&self, what: String) {
        self.wrong.lock().unwrap().push(what);
    }

    /// From now on nothing is slow and nothing fails.
    fn calm(&self) {
        self.appends.lock().unwrap().clear();
        self.puts.lock().unwrap().clear();
        self.unreadable.lock().unwrap().clear();
    }
}

async fn heads(store: &dyn LogStore) -> Stored<Heads> {
    let mut heads = Heads::new();
    for committee in ON.map(at) {
        let head = store.head(&committee).await?;
        heads.insert(committee, head);
    }
    Ok(heads)
}

fn field<T: serde::de::DeserializeOwned>(record: &serde_json::Value, name: &str) -> T {
    serde_json::from_value(record[name].clone()).unwrap()
}

/// The part of [`Faulty`] that follows a run's [`Book`], for one server.
pub(in super::super) struct Script {
    book: Arc<Book>,
    /// Nothing waits any more.
    hurry: watch::Sender<bool>,
    /// The server has stopped, and nothing it still sends is stored.
    closed: AtomicBool,
    writing: AtomicUsize,
}

struct Writing<'a>(&'a AtomicUsize);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl Script {
    fn new(book: Arc<Book>) -> Self {
        Self {
            book,
            hurry: watch::channel(false).0,
            closed: Default::default(),
            writing: Default::default(),
        }
    }

    async fn wait(&self, long: Duration) {
        let mut hurry = self.hurry.subscribe();
        let _ = timeout(long, hurry.wait_for(|hurry| *hurry)).await;
    }

    async fn write<T>(
        &self,
        plan: Option<Plan>,
        store: impl Future<Output = Stored<T>>,
    ) -> Stored<T> {
        if self.closed.load(Relaxed) {
            return injected();
        }
        self.writing.fetch_add(1, Relaxed);
        let _writing = Writing(&self.writing);
        let Some(plan) = plan else {
            return store.await;
        };
        self.wait(plan.before).await;
        let done = match plan.fault {
            None => store.await,
            Some(Act::Fail) => injected(),
            Some(Act::LoseReply) => store.await.and_then(|_| injected()),
            Some(Act::Die) => panic!("injected: the writer dies, nothing is on its way"),
            Some(other) => unreachable!("{other:?} is not planned"),
        };
        self.wait(plan.after).await;
        done
    }

    pub(in super::super) async fn append(
        &self,
        store: &dyn LogStore,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
        let ours = event.meta.contains_key(meta::SECRETARY_APPOINTMENT);
        let plan = {
            let mut plans = self.book.appends.lock().unwrap();
            let next = plans.get_mut(&event.committee);
            next.and_then(|plans| plans.pop_front_if(|plan| plan.any || ours))
        };
        if let Some(plan) = &plan
            && plan.before + plan.after > Duration::from_secs(30)
        {
            self.book.late.fetch_add(1, Relaxed);
        }
        self.write(plan, store.append_bound(event, bindings)).await
    }

    pub(in super::super) async fn put_registry(
        &self,
        store: &dyn LogStore,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Stored<()> {
        let Some(secretary) = key.strip_prefix("secretary-scope:") else {
            return self.write(None, store.put_registry(key, value)).await;
        };
        let plan = self.book.puts.lock().unwrap().pop_front();
        let accept = async {
            let record = value.clone().unwrap();
            let before = heads(store).await?;
            store.put_registry(key, value).await?;
            let after = heads(store).await?;
            let id: EventId = field(&record, "id");
            // Stored again once it is complete, or by a repeat.
            if self.book.latest(secretary).is_none_or(|last| last.id != id) {
                self.book.tell(format!("stored {secretary} {record}"));
                self.book.accepted.lock().unwrap().push(Accepted {
                    id,
                    secretary: seat(secretary),
                    by: field(&record, "by"),
                    committees: field(&record, "committees"),
                    kept: field(&record, "kept"),
                    before,
                    after,
                });
            }
            Ok(())
        };
        self.write(plan, accept).await
    }

    pub(in super::super) fn unreadable(&self, committee: &CommitteeId) -> bool {
        let mut unreadable = self.book.unreadable.lock().unwrap();
        let left = unreadable.get_mut(committee).filter(|left| **left > 0);
        left.map(|left| *left -= 1).is_some()
    }
}

/// One run: its server, and the store and the book that outlive it.
struct Run {
    s: Senate,
    store: Arc<Faulty>,
    book: Arc<Book>,
    seed: u64,
    began: Instant,
}

impl Run {
    async fn begin(seed: u64, inner: Arc<dyn LogStore>, book: Arc<Book>) -> Result<Self> {
        let store = Faulty::scripted(inner, Some(Script::new(book.clone())));
        Ok(Self {
            s: Senate::ready(store.clone()).await?,
            store,
            book,
            seed,
            began: Instant::now(),
        })
    }

    fn tell(&self, what: String) {
        let now = self.began.elapsed().as_secs();
        self.book.tell(format!("{now:>5} s {what}"));
    }

    /// Stop this server while its writes are on their way, and start another.
    async fn restart(self, speaker: &str) -> Result<Self> {
        self.tell(format!("restart as {speaker}"));
        let script = self.store.script.as_ref().unwrap();
        let (stopped, ()) = tokio::join!(self.s.stop(), async {
            sleep(Duration::from_millis(200)).await;
            script.hurry.send_replace(true);
        });
        stopped?;
        // As with SQLite's lock: a new server does not start before the last
        // write of the old one has ended.
        script.closed.store(true, Relaxed);
        while script.writing.load(Relaxed) > 0 {
            sleep(Duration::from_millis(10)).await;
        }
        // A server does not start with a log it cannot read.
        self.book.unreadable.lock().unwrap().clear();
        let script = Script::new(self.book.clone());
        let store = Faulty::scripted(self.store.inner.clone(), Some(script));
        Ok(Self {
            s: Senate::open(store.clone(), speaker).await?,
            store,
            ..self
        })
    }

    /// Note what `scope` says is settled, and how long the logs are now.
    async fn claim(&self, scope: &SecretaryScope, source: &'static str) -> Result {
        let heads = heads(self.store.inner.as_ref()).await?;
        self.book.claims.lock().unwrap().push(Claim {
            change: scope.change.clone(),
            pending: scope.pending.iter().map(|p| p.committee.clone()).collect(),
            heads,
            source,
        });
        Ok(())
    }

    /// One caller: a few requests, one after the other. `mostly_changes` has
    /// more of what the fault needs and less of the rest.
    async fn caller(&self, mut dice: Dice, name: usize, mostly_changes: bool) -> Result {
        // By secretary, the state this caller was last shown.
        let mut shown = BTreeMap::new();
        for _ in 0..1 + dice.roll(4) {
            if dice.one_in(2) {
                sleep(dice.seconds(50)).await;
            }
            let (on, who) = (dice.pick(&ON), WHO[usize::from(dice.one_in(4))]);
            // Some callers leave before they are answered.
            let patience = match dice.one_in(5) {
                true => Duration::from_secs(1) + dice.seconds(70),
                false => Duration::from_secs(100_000),
            };
            let step = match mostly_changes {
                true => dice.pick(&[0, 0, 0, 0, 0, 0, 0, 11, 13]),
                false => dice.roll(20),
            };
            let done = match step {
                0..=10 => {
                    let expected = shown.get(who).cloned().filter(|_| dice.one_in(3));
                    let change = self.change(&mut dice, who);
                    self.tell(format!("[{name}] {who}: {} {:?}", change.0, change.1));
                    let made = self.make(who, change, expected);
                    match timeout(patience, made).await {
                        Ok(Ok(scope)) => {
                            self.claim(&scope, "reply").await?;
                            let done = format!("{:?}, {:?}", covered(&scope), pending(&scope));
                            shown.insert(who, scope.state());
                            Ok(Ok(done))
                        }
                        other => other.map(|made| made.map(|_| String::new())),
                    }
                    .map(|made| made.map_err(Into::into))
                }
                11 | 12 => {
                    let ctx = &self.s.0.requests;
                    let listed = list_secretary_scopes(ctx, &self.s.local(), None).await;
                    for scope in listed.into_iter().flatten() {
                        self.claim(&scope, "listing").await?;
                        let who = WHO.into_iter().find(|w| seat(w) == scope.secretary);
                        shown.insert(who.unwrap(), scope.state());
                    }
                    Ok(Ok("listed".into()))
                }
                _ => timeout(patience, self.other(step, &mut dice, on, who)).await,
            };
            self.tell(match done {
                Ok(Ok(done)) => format!("[{name}] {done}"),
                Ok(Err(refused)) => format!("[{name}] refused: {refused}"),
                Err(_) => format!("[{name}] left"),
            });
        }
        Ok(())
    }

    /// A new change, a repeat of the last one or a repeat of any.
    fn change(&self, dice: &mut Dice, who: &'static str) -> (EventId, Vec<&'static str>) {
        let mut sent = self.book.sent.lock().unwrap();
        let mine: Vec<_> = sent.iter().filter(|(_, whose, _)| *whose == who).collect();
        let repeat = match (dice.roll(8), self.book.latest(who)) {
            (0 | 1, Some(last)) => mine.iter().find(|(id, ..)| *id == last.id).copied(),
            (2, _) if !mine.is_empty() => Some(dice.pick(&mine)),
            _ => None,
        };
        if let Some((id, _, to)) = repeat {
            return (id.clone(), to.clone());
        }
        // IDs follow from the seed, so that a seed always gives the same run.
        let id = EventId::derived(0, &format!("{} {}", self.seed, sent.len()));
        let to: Vec<_> = ON.into_iter().filter(|_| dice.one_in(2)).collect();
        sent.push((id.clone(), who, to.clone()));
        (id, to)
    }

    /// Send a change. An answer is about that change, which is stored by then,
    /// and a withdrawal is never refused for good.
    async fn make(
        &self,
        who: &str,
        (id, to): (EventId, Vec<&str>),
        expected: Option<ScopeState>,
    ) -> Reply<SecretaryScope> {
        let change = SetSecretaryScope {
            id: id.clone(),
            secretary: seat(who),
            committees: to.iter().map(|c| at(c)).collect(),
            acted_by: None,
            expected,
            unverified: false,
        };
        let (ctx, local) = (&self.s.0.requests, self.s.local());
        let made = Box::pin(set_secretary_scope(ctx, &local, change)).await;
        match &made {
            Ok(scope) => {
                let accepted = self
                    .book
                    .accepted
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|a| a.id == id);
                if scope.change != id || !accepted {
                    let about = &scope.change;
                    self.book.wrong(format!(
                        "{id} was answered with {about}, stored: {accepted}"
                    ));
                }
            }
            // The same ID sent by another Speaker is another change.
            Err(e) if e.status() == 400 && !format!("{e:?}").contains("names another") => {
                if to.is_empty() {
                    self.book
                        .wrong(format!("withdrawal {id} was refused: {e:?}"));
                }
            }
            Err(_) => {}
        }
        made
    }

    /// Anything but a change or a listing.
    fn other<'a>(
        &'a self,
        step: u64,
        dice: &mut Dice,
        on: &'static str,
        who: &'static str,
    ) -> BoxFuture<'a, Result<String>> {
        let yes = dice.one_in(2);
        match step {
            13 | 14 => Box::pin(async move {
                let action = match yes {
                    true => CommitteeSeatAction::Unseat,
                    false => CommitteeSeatAction::Join,
                };
                self.s.seat_change(on, who, action).await?;
                Ok(format!("{action:?} {who} on {on}"))
            }),
            15 | 16 => {
                let chair = dice.pick(&["ios-lead", "web-lead", "worker"]);
                let by = (!dice.one_in(3)).then_some(who);
                Box::pin(async move {
                    match by {
                        Some(by) => self.s.appoint_as(by, on, chair).await?,
                        None => self.s.appoint(on, chair).await?,
                    };
                    Ok(format!("chair {chair} on {on} by {by:?}"))
                })
            }
            17 => Box::pin(async move {
                self.archive(on, yes).await?;
                Ok(format!("archived {on}: {yes}"))
            }),
            18 => {
                let switch = !dice.one_in(3);
                Box::pin(async move {
                    self.s.1.set_appointed_authority(switch).await?;
                    Ok(format!("switch: {switch}"))
                })
            }
            _ => {
                let reads = 1 + dice.roll(3);
                let mut unreadable = self.book.unreadable.lock().unwrap();
                unreadable.insert(at(on), reads);
                Box::pin(async move { Ok(format!("{on} cannot be read {reads} times")) })
            }
        }
    }

    async fn archive(&self, on: &str, archived: bool) -> Result {
        let id = EventId::new();
        let change = SetArchive(at(on), SetCommitteeArchive { archived, id });
        let (ctx, local) = (&self.s.0.requests, self.s.local());
        Box::pin(invoke(ctx, &local, None, change)).await?;
        Ok(())
    }

    /// Plan what happens to the next writes.
    fn plan(&self, dice: &mut Dice, mostly_changes: bool) {
        const SECONDS: [u64; 8] = [0, 0, 5, 29, 31, 45, 70, 130];
        const FAULTS: [Option<Act>; 8] = [
            None,
            None,
            None,
            None,
            Some(Act::Fail),
            Some(Act::Fail),
            Some(Act::LoseReply),
            Some(Act::Die),
        ];
        let mut appends = self.book.appends.lock().unwrap();
        for on in ON {
            let most = if mostly_changes { 12 } else { 4 };
            let plans = (0..dice.roll(most)).map(|_| Plan {
                before: Duration::from_secs(dice.pick(&SECONDS)),
                fault: dice.pick(&FAULTS),
                after: Duration::from_secs(dice.pick(&SECONDS)),
                any: dice.one_in(4),
            });
            let plans: Vec<_> = plans.collect();
            self.tell(format!("{on}: {plans:?}"));
            appends.entry(at(on)).or_default().extend(plans);
        }
        let puts = (0..dice.roll(6)).map(|_| Plan {
            // The gate is held meanwhile, but no writer is.
            before: dice.seconds(40),
            fault: dice.pick(&[None, None, None, Some(Act::Fail), Some(Act::LoseReply)]),
            after: Duration::ZERO,
            any: true,
        });
        *self.book.puts.lock().unwrap() = puts.collect();
    }

    /// With every fault gone, a repeat of the last change by its own Speaker
    /// completes it.
    async fn settle(mut self) -> Result<Self> {
        for who in WHO {
            let last = self.book.latest(who);
            let by_bob = last.as_ref().is_some_and(|last| last.by == seat("bob"));
            let speaker = if by_bob { "bob" } else { "alice" };
            self = self.restart(speaker).await?;
            self.s.1.set_appointed_authority(true).await?;
            for on in ON {
                self.archive(on, false).await?;
                let join = CommitteeSeatAction::Join;
                self.s.seat_change(on, who, join).await?;
            }
            let Some(last) = last else { continue };
            let to: Vec<_> = last.committees.iter().map(|c| c.as_str()).collect();
            let scope = self.s.set(&last.id, who, &to).await?;
            if !scope.pending.is_empty() {
                let left = pending(&scope);
                self.book.wrong(format!("{} never ends: {left:?}", last.id));
            }
            self.claim(&scope, "last repeat").await?;
        }
        Ok(self)
    }
}

/// One secretary's time in office on one committee.
struct Term {
    appointment: EventId,
    from: Seq,
    to: Option<Seq>,
    /// It ended with the secretary's seat and not by a change.
    unseated: bool,
}

impl Term {
    fn covers(&self, seq: Seq) -> bool {
        self.from <= seq && self.to.is_none_or(|to| to > seq)
    }
}

/// Kept apart from the crate's own fold on purpose.
fn terms(events: &[Event], who: &SenatorName) -> Vec<Term> {
    let mut terms: Vec<Term> = Vec::new();
    for event in events {
        let new = |id: &EventId| terms.iter().all(|t| t.appointment != *id);
        let part = SecretaryPayload::of(event).filter(|p| &p.secretary == who);
        let part = part.map(|p| (p.action, new(&p.id), p.id));
        let current = terms.last_mut().filter(|t| t.to.is_none());
        if let Some(change) = CommitteeSeatChange::of(event) {
            if let Some(term) = current
                && &change.senator == who
                && change.action == CommitteeSeatAction::Unseat
            {
                (term.to, term.unseated) = (Some(event.seq), true);
            }
            continue;
        }
        match (part, current) {
            (Some((SecretaryAction::End, _, id)), Some(term)) if term.appointment == id => {
                term.to = Some(event.seq);
            }
            (Some((SecretaryAction::Appoint, true, appointment)), None) => terms.push(Term {
                appointment,
                from: event.seq,
                to: None,
                unseated: false,
            }),
            _ => {}
        }
    }
    terms
}

/// What the logs show that the last accepted change of the time does not allow.
async fn judge(store: &dyn LogStore, book: &Book) -> Result<Vec<String>> {
    let mut wrong = std::mem::take(&mut *book.wrong.lock().unwrap());
    let accepted = book.accepted.lock().unwrap().clone();
    let claims = book.claims.lock().unwrap().clone();
    for on in ON.map(at) {
        let events = store.read(&on, Seq::ZERO, 100_000).await?;
        assert_eq!(events.last().map(|e| e.seq), Some(store.head(&on).await?));
        for who in WHO.map(seat) {
            let terms = terms(&events, &who);
            let mine: Vec<_> = accepted.iter().filter(|a| a.secretary == who).collect();
            for (n, change) in mine.iter().enumerate() {
                let next = mine.get(n + 1).map(|next| next.before[&on]);
                let claims = claims.iter().filter(|c| c.change == change.id);
                let claims: Vec<_> = claims.collect();
                let found = judge_change(&on, &events, &terms, change, next, &claims);
                wrong.extend(found.into_iter().map(|w| format!("{who} on {on}: {w}")));
            }
            // A chair a secretary appointed was appointed during that term.
            for event in &events {
                let Some(chair) = event.meta.get(meta::CHAIR) else {
                    continue;
                };
                if let Ok(ChairPayload {
                    basis:
                        Some(AppointmentBasis::Secretary {
                            secretary,
                            appointment,
                        }),
                    ..
                }) = serde_json::from_value(chair.clone())
                    && secretary == who
                    && !terms
                        .iter()
                        .any(|t| t.appointment == appointment && t.covers(event.seq))
                {
                    wrong.push(format!("#{} on {on}: {who} is not in office", event.seq));
                }
            }
        }
    }
    Ok(wrong)
}

/// The same for one change on one committee, while it was the last: up to
/// `next`, when a later one was stored.
fn judge_change(
    on: &CommitteeId,
    events: &[Event],
    terms: &[Term],
    change: &Accepted,
    next: Option<Seq>,
    claims: &[&Claim],
) -> Vec<String> {
    let mut wrong = Vec::new();
    let (id, stored) = (&change.id, change.after[on]);
    let named = change.committees.contains(on);
    let written_after = |after: Seq| {
        let ours = events.iter().filter_map(|e| {
            let part = SecretaryPayload::of(e)?;
            Some((e.seq, part)).filter(|(_, part)| part.secretary == change.secretary)
        });
        ours.filter(move |(seq, _)| *seq > after && next.is_none_or(|next| *seq <= next))
    };
    for (seq, part) in written_after(stored).filter(|_| named) {
        if part.action == SecretaryAction::End {
            wrong.push(format!("#{seq} ends what {id} names"));
        }
        if !terms.iter().any(|t| t.from == seq) {
            continue;
        }
        if part.id != *id {
            wrong.push(format!("#{seq} appoints for {} under {id}", part.id));
        }
        // One that the change found or made, and that has ended since.
        let ended = |t: &Term| t.from < seq && t.to.is_some_and(|to| to > stored);
        if change.kept.contains(on) || terms.iter().any(ended) {
            wrong.push(format!("#{seq} makes again what ended under {id}"));
        }
    }
    for claim in claims.iter().filter(|c| !c.pending.contains(on)) {
        let (said, now) = (claim.source, claim.heads[on]);
        if next.is_some_and(|next| now > next) {
            // A later change was stored before the logs were measured.
            continue;
        }
        for (seq, part) in written_after(now) {
            let action = part.action;
            wrong.push(format!(
                "#{seq}: {action:?} after the {said} at #{now} said {id} is settled"
            ));
        }
        let in_office = terms.iter().any(|t| t.covers(now));
        // Only a lost seat excuses that a named committee is not covered.
        let last = terms.iter().rfind(|t| t.from <= now);
        let excused =
            last.is_some_and(|t| t.unseated && (change.kept.contains(on) || t.appointment == *id));
        if in_office != named && !(named && excused) {
            wrong.push(format!(
                "in office at #{now}: {in_office}, though the {said} said {id} is settled"
            ));
        }
    }
    wrong
}

/// What a run did, to tell that the runs are worth something: changes
/// accepted, answers and listings without anything pending, late writes and
/// restarts.
type Tally = [usize; 4];

async fn run(seed: u64, inner: Arc<dyn LogStore>, book: Arc<Book>) -> Result<(Vec<String>, Tally)> {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) + 1);
    let mostly_changes = seed % 2 == 1;
    let mut run = Run::begin(seed, inner.clone(), book.clone()).await?;
    let mut restarts = 0;
    for _ in 0..2 + dice.roll(2) {
        run.plan(&mut dice, mostly_changes);
        let callers = (0..1 + dice.roll(3) as usize)
            .map(|n| Box::pin(run.caller(Dice(dice.roll(1 << 31)), n, mostly_changes)));
        let callers: Vec<_> = callers.collect();
        for done in join_all(callers).await {
            done?;
        }
        if dice.one_in(2) {
            sleep(dice.seconds(200)).await;
        }
        if dice.one_in(2) {
            restarts += 1;
            let speaker = if dice.one_in(3) { "bob" } else { "alice" };
            run = run.restart(speaker).await?;
        }
    }
    // Everything on its way lands.
    sleep(Duration::from_secs(2000)).await;
    book.calm();
    run = run.settle().await?;
    let mut wrong = judge(inner.as_ref(), &book).await?;

    // Nothing is left that would hold up a new change.
    run = run.restart("alice").await?;
    for who in WHO {
        let scope = run.s.set(&EventId::derived(0, who), who, &ON).await?;
        if covered(&scope).len() != ON.len() || !scope.pending.is_empty() {
            wrong.push(format!("a new change is not complete: {scope:?}"));
        }
    }
    run.s.stop().await?;
    let claims = book.claims.lock().unwrap();
    let settled = claims.iter().filter(|c| c.pending.is_empty()).count();
    let accepted = book.accepted.lock().unwrap().len();
    Ok((
        wrong,
        [accepted, settled, book.late.load(Relaxed), restarts],
    ))
}

/// `MODEL_RUNS` runs from the seed `MODEL_FROM` on, or `runs` from 0.
async fn runs(runs: u64, backing: Backing) -> Result {
    let set = |name| std::env::var(name).map(|n| n.parse::<u64>().unwrap());
    let (from, runs) = (
        set("MODEL_FROM").unwrap_or(0),
        set("MODEL_RUNS").unwrap_or(runs),
    );
    let (mut failed, mut total) = (Vec::new(), Tally::default());
    for seed in from..from + runs {
        let dir = tempfile::tempdir()?;
        let book = Arc::new(Book::default());
        let run = Box::pin(run(seed, backing.open(&dir).await?, book.clone()));
        let wrong = match timeout(Duration::from_secs(100_000), run).await {
            Err(_) => vec!["stuck".into()],
            Ok(Err(error)) => vec![error.to_string()],
            Ok(Ok((wrong, tally))) => {
                for (total, n) in total.iter_mut().zip(tally) {
                    *total += n;
                }
                wrong
            }
        };
        if !wrong.is_empty() {
            let story = std::mem::take(&mut *book.story.lock().unwrap());
            failed.push((seed, wrong, story));
        }
    }
    let count = failed.len();
    failed.sort_by_key(|(.., story)| story.len());
    println!("{count} of {runs} runs failed. Accepted, settled, late, restarts: {total:?}");
    // The shortest are the easiest to follow.
    failed.truncate(3);
    assert!(failed.is_empty(), "{failed:#?}");
    assert!(total.iter().all(|n| *n > 0), "{total:?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_logs_agree_with_a_model_of_the_last_accepted_change() -> Result {
    runs(300, Backing::Memory).await
}

#[ignore = "its threads finish in any order, so a seed does not always give the same run"]
#[tokio::test(start_paused = true)]
async fn the_logs_on_sqlite_agree_with_the_model() -> Result {
    runs(20, Backing::Sqlite).await
}
