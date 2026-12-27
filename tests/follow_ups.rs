#![cfg(feature = "host")]
//! What must follow a stored event when its caller goes away or a write fails:
//! a root is triaged, and an unseat closes the questions to the seat and frees
//! its aliases. While the server runs, on a repeat and after a restart.
//! And what must not wait while another committee is busy: a name, a message, a
//! secretary's notice, the list of triggers, who somebody is and the directory,
//! and what other roots are owed.
//! Synthetic identities, an in-memory and a SQLite store.
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, CommitteeSeatAction, Event, EventId, Kind, MirrorRef, Name,
    NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq, TriagePayload,
    api::{Heartbeat, SetCommitteeSeat},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, ops::secretary_work, procedure::invoke},
        procedure::{
            AppendEvent, AssignAlias, ListCommitteeAliases, Procedure, PutChair, ReadDirectory,
            ReadEvents, ReplaceSecretaries, ResolveName, SendHeartbeat, SetArchive, SetSeat,
            SetVisibility, Subscribe, WhoAmI,
        },
    },
    meta,
    secretary_work::{
        IntelligentTaskKind, IntelligentTaskSubmission, SecretaryWorkOp, SecretaryWorkReply,
        SecretaryWorkRequest,
    },
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
    trigger::Admin,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

enum Write<'a> {
    Append(&'a NewEvent),
    Put(&'a str, bool),
    Read(&'a CommitteeId),
}
/// What becomes of the writer whose event was stored without an answer.
#[derive(Clone, Copy, PartialEq)]
enum Lost {
    Error,
    Panic,
}
type Hit = Box<dyn Fn(&Write<'_>) -> bool + Send>;

#[derive(Clone, Copy, PartialEq)]
enum When {
    Before,
    After,
}

/// Forwards to a store. It can stop once, before or after a chosen write, fail
/// the next writes of a kind, and lose the answer to one.
struct Gate {
    inner: Arc<dyn LogStore>,
    hold: Mutex<Option<(When, Hit)>>,
    held: Notify,
    go_on: Notify,
    fail: Mutex<Option<(usize, Hit)>>,
    lose: Mutex<Option<(Lost, Hit)>>,
}

impl Gate {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hold: Mutex::default(),
            held: Notify::new(),
            go_on: Notify::new(),
            fail: Mutex::default(),
            lose: Mutex::default(),
        })
    }
    fn fail(&self, times: usize, hit: impl Fn(&Write<'_>) -> bool + Send + 'static) {
        *self.fail.lock().unwrap() = Some((times, Box::new(hit)));
    }
    /// The next event that matches is stored, but its answer is an error. From
    /// then on its log cannot be read, until `fail` is taken back.
    fn lose(&self, how: Lost, hit: impl Fn(&Write<'_>) -> bool + Send + 'static) {
        *self.lose.lock().unwrap() = Some((how, Box::new(hit)));
    }
    /// How many of the writes to fail have not come yet.
    fn to_fail(&self) -> usize {
        self.fail.lock().unwrap().as_ref().map_or(0, |(n, _)| *n)
    }
    fn check(&self, write: &Write<'_>) -> Stored<Option<When>> {
        if let Some((left, hit)) = self.fail.lock().unwrap().as_mut()
            && *left > 0
            && hit(write)
        {
            *left -= 1;
            return Err(LogError::Task("injected".into()));
        }
        Ok(self
            .hold
            .lock()
            .unwrap()
            .take_if(|(_, hit)| hit(write))
            .map(|(when, _)| when))
    }
    async fn pass(&self, now: When, stop: Option<When>) {
        if stop == Some(now) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
    }
}

#[async_trait]
impl LogStore for Gate {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        let stop = self.check(&Write::Append(&event))?;
        let lose = |(_, hit): &mut (Lost, Hit)| hit(&Write::Append(&event));
        let lost = self.lose.lock().unwrap().take_if(lose).map(|(how, _)| how);
        self.pass(When::Before, stop).await;
        let committee = event.committee.clone();
        let done = self.inner.append(event).await;
        self.pass(When::After, stop).await;
        if let Some(how) = lost {
            done?;
            self.fail(
                usize::MAX,
                move |w| matches!(w, Write::Read(c) if **c == committee),
            );
            assert!(how != Lost::Panic, "injected");
            return Err(LogError::Task("injected".into()));
        }
        done
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        let stop = self.check(&Write::Put(key, value.is_some()))?;
        self.pass(When::Before, stop).await;
        let done = self.inner.put_registry(key, value).await;
        self.pass(When::After, stop).await;
        done
    }
    async fn append_bound(&self, e: NewEvent, b: &[(String, Value)]) -> Stored<Option<Appended>> {
        self.inner.append_bound(e, b).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.inner.registry_value(key).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.check(&Write::Read(c))?;
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, n).await
    }
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, s: Seq) -> Stored<()> {
        self.inner.set_cursor(c, o, n, s).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(&self, c: &CommitteeId, s: Seq, p: &str) -> Stored<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, s, p).await
    }
    async fn mirror_of_message(&self, p: &str, id: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(p, id).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        b: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, b, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        a: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, a).await
    }
}

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}
fn name(n: &str) -> Name {
    Name::new(n).unwrap()
}
fn seat(n: &str) -> SenatorName {
    n.parse().unwrap()
}
fn senator(n: &str) -> Address {
    Address::senator(&seat(n))
}
fn event(kind: Kind, from: &str, to: &str) -> NewEvent {
    NewEvent::new(at("open"), kind, senator(from), "please").to(senator(to))
}
/// Bob's agent asks alice's for work: a person decides.
fn request() -> NewEvent {
    event(Kind::Request, "helper", "codex-worker")
}
fn triage(w: &Write<'_>) -> bool {
    matches!(w, Write::Append(e) if e.meta.contains_key(meta::TRIAGE))
}
fn park(w: &Write<'_>) -> bool {
    matches!(w, Write::Append(e) if e.kind == Kind::Status)
}
fn aliases(w: &Write<'_>) -> bool {
    matches!(w, Write::Put("committee-aliases", _))
}

/// Alice is the Speaker and runs `codex-worker` and `codex-next`. Bob runs `helper`.
struct World {
    host: Option<Host>,
    gate: Arc<Gate>,
    _dir: tempfile::TempDir,
}

impl World {
    async fn on(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = match sqlite {
            true => format!("sqlite:{}", dir.path().join("log.db").display()),
            false => "memory:".into(),
        };
        let gate = Gate::over(sins::storage::connect(&url).await?);
        // `lab` was here long ago, `north` is here.
        for (child, days) in [("lab", 1), ("north", 0)] {
            let seen = Utc::now() - TimeDelta::days(days);
            let record = json!({"name": child, "speaker": "bob", "last_seen": seen});
            gate.put_registry(&format!("child:{child}"), Some(record))
                .await?;
        }
        let mut w = Self {
            host: None,
            gate,
            _dir: dir,
        };
        w.start().await?;
        for (who, agent) in [
            ("alice", "codex-worker"),
            ("alice", "codex-next"),
            ("bob", "helper"),
        ] {
            w.arrive(who, agent).await?;
        }
        Ok(w)
    }

    async fn start(&mut self) -> Result {
        let agents = [
            ("codex-worker", "alice"),
            ("codex-next", "alice"),
            ("helper", "bob"),
        ];
        let roster = RosterConfig {
            principals: vec![
                Principal::new(name("alice")),
                Principal::new(name("bob")),
                Principal {
                    committees: Some([at("other")].into()),
                    ..Principal::new(name("carol"))
                },
            ],
            agents: agents
                .map(|(agent, owner)| SeatedAgent::new(seat(agent), name(owner)))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(name("alice"), "alice-token");
        let mut config = ServerConfig::new(roster, vec![token]);
        config.owners = vec![name("alice")];
        config.triggers = serde_json::from_value(json!({"schedules": [{"name": "sweep",
            "committee": "open", "to": "senator::codex-worker", "kind": "request",
            "prompt": "look", "cron": "0 0 1 1 *", "timezone": "UTC"}, {"name": "tidy",
            "committee": "web", "to": "senator::codex-worker", "kind": "request",
            "prompt": "look", "cron": "0 0 1 1 *", "timezone": "UTC"}]}))?;
        let host = host::launch(
            Server::builder(config, self.gate.clone()),
            Some(name("alice")),
            [name("bob"), name("carol")].into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        self.host = Some(Box::pin(host).await?);
        Ok(())
    }

    async fn stop(&mut self) -> Result {
        Ok(self.host.take().unwrap().runtime.shutdown().await?)
    }

    async fn restart(&mut self) -> Result {
        self.stop().await?;
        *self.gate.fail.lock().unwrap() = None;
        self.start().await
    }

    async fn call<P: Procedure>(&self, who: &str, call: P) -> Reply<P::Output> {
        let h = self.host.as_ref().unwrap();
        let id = match who {
            "alice" => h.local.as_ref().unwrap(),
            _ => &h.managed[&name(who)],
        };
        let person = id.identify(&h.requests).unwrap();
        Box::pin(invoke(&h.requests, &person, None, call)).await
    }

    async fn arrive(&self, who: &str, agent: &str) -> Result {
        let beat = json!({"agent": agent, "sessions": 1, "cursor": 0});
        let beat = SendHeartbeat(at("open"), serde_json::from_value(beat)?);
        self.call(who, beat).await?;
        self.say(event(Kind::Note, agent, agent)).await?;
        Ok(())
    }

    /// Its person says it.
    async fn say(&self, event: NewEvent) -> Reply<Event> {
        let who = match event.from.as_senator().unwrap().as_str() {
            "helper" | "bob" => "bob",
            _ => "alice",
        };
        Ok(self.call(who, AppendEvent(event)).await?.event)
    }

    /// Give `call` up at a write that matches.
    async fn cut<T>(
        &self,
        when: When,
        write: impl Fn(&Write<'_>) -> bool + Send + 'static,
        call: impl Future<Output = T>,
    ) {
        *self.gate.hold.lock().unwrap() = Some((when, Box::new(write)));
        {
            let mut call = Box::pin(call);
            tokio::select! {
                _ = &mut call => panic!("the call ended first"),
                () = self.gate.held.notified() => {}
            }
        }
        self.gate.go_on.notify_one();
    }

    /// Do `meanwhile` while `call` is stopped at a write that matches.
    async fn during<T>(
        &self,
        write: impl Fn(&Write<'_>) -> bool + Send + 'static,
        call: impl Future,
        meanwhile: impl Future<Output = T>,
    ) -> T {
        *self.gate.hold.lock().unwrap() = Some((When::Before, Box::new(write)));
        let other = async {
            self.gate.held.notified().await;
            let done = tokio::time::timeout(Duration::from_secs(5), meanwhile).await;
            self.gate.go_on.notify_one();
            done
        };
        let (_, done) = tokio::join!(call, other);
        done.expect("it waited for the busy committee")
    }

    async fn log(&self) -> Vec<Event> {
        let log = self.gate.inner.read(&at("open"), Seq::ZERO, 500).await;
        log.unwrap()
    }

    /// The replies to the event `id`, none while it is not stored.
    async fn replies(&self, id: &EventId) -> Vec<Event> {
        let log = self.log().await;
        let root = log.iter().find(|e| e.id == *id).map(|e| e.seq);
        let replies = log
            .into_iter()
            .filter(|e| root.is_some() && e.thread == root);
        replies.collect()
    }

    async fn triages(&self, id: &EventId) -> usize {
        let replies = self.replies(id).await;
        replies.iter().filter_map(TriagePayload::of).count()
    }

    async fn alias(&self, agent: &str, alias: &str) -> Reply<SenatorName> {
        let set = json!({"alias": alias, "committee": "open"});
        let set = serde_json::from_value(set).unwrap();
        self.call("alice", AssignAlias(seat(agent), set)).await
    }

    async fn alias_of(&self, agent: &str) -> Option<String> {
        let all = self.call("alice", ListCommitteeAliases).await.unwrap();
        all.alias_of(&at("open"), &seat(agent))
            .map(|a| a.to_string())
    }

    async fn change_seat(&self, change: SetCommitteeSeat) -> Reply<Vec<SenatorName>> {
        let done = self.call("alice", SetSeat(at("open"), change)).await?;
        Ok(done.removed_aliases)
    }

    /// What the registry says is owed.
    async fn owed(&self) -> usize {
        self.gate
            .inner
            .registry("alias-release:")
            .await
            .unwrap()
            .len()
    }
}

fn unseat(agent: &str, keep_alias: bool) -> SetCommitteeSeat {
    SetCommitteeSeat {
        id: EventId::new(),
        senator: seat(agent),
        action: CommitteeSeatAction::Unseat,
        acted_by: None,
        duty: None,
        keep_alias,
    }
}

fn join(agent: &str) -> SetCommitteeSeat {
    SetCommitteeSeat {
        action: CommitteeSeatAction::Join,
        ..unseat(agent, false)
    }
}

/// Wait for what the server does on its own.
async fn soon(what: &str, done: impl AsyncFn() -> bool) {
    let waited = async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), waited).await;
    waited.unwrap_or_else(|_| panic!("not in time: {what}"));
}

async fn on_both(case: impl AsyncFn(&mut World) -> Result) {
    for sqlite in [false, true] {
        let mut w = World::on(sqlite).await.unwrap();
        let done = Box::pin(case(&mut w)).await;
        done.unwrap_or_else(|e| panic!("sqlite={sqlite}: {e}"));
        w.stop().await.unwrap();
    }
}

// ---- Roots ------------------------------------------------------------------

#[tokio::test]
async fn a_root_whose_caller_left_is_triaged() {
    on_both(async |w| {
        let whole = w.say(request()).await?;
        // Before: the root is stored only after its caller has left.
        for when in [When::Before, When::After] {
            let ask = request();
            let stored = |w: &Write<'_>| matches!(w, Write::Append(e) if e.kind == Kind::Request);
            w.cut(when, stored, w.say(ask.clone())).await;
            soon("the triage", async || w.replies(&ask.id).await.len() == 2).await;
            w.say(ask.clone()).await?;
            let mut said = Vec::new();
            for id in [&ask.id, &whole.id] {
                let replies = w.replies(id).await.into_iter();
                said.push(replies.map(|e| (e.kind, e.body)).collect::<Vec<_>>());
            }
            assert_eq!(said[0], said[1]);
        }
        Ok(())
    })
    .await;
}

/// The triage is stored, and the status that parks the thread on its owner
/// is not.
#[tokio::test]
async fn a_repeat_parks_a_root_that_was_only_triaged() {
    on_both(async |w| {
        w.gate.fail(2, park);
        let ask = request();
        let sent = w.say(ask.clone()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        assert_eq!(w.replies(&sent.id).await.len(), 1);
        w.say(ask).await?;
        assert_eq!(w.replies(&sent.id).await.len(), 2);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_failed_triage_is_written_later() {
    on_both(async |w| {
        w.gate.fail(1, triage);
        let sent = w.say(request()).await?;
        soon("the next turn", async || w.triages(&sent.id).await == 1).await;
        // It fails for the task too. Other work wakes it up before its time.
        w.gate.fail(2, triage);
        let sent = w.say(request()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        w.gate.fail(1, triage);
        let other = w.say(request()).await?;
        for id in [&sent.id, &other.id] {
            soon("all of them", async || w.triages(id).await == 1).await;
        }
        Ok(())
    })
    .await;
}

/// The task has failed and waits, so only the repeat can have done it.
#[tokio::test]
async fn a_repeat_answers_after_the_triage() {
    on_both(async |w| {
        w.gate.fail(2, triage);
        let ask = request();
        let sent = w.say(ask.clone()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        assert_eq!(w.triages(&sent.id).await, 0);
        assert_eq!(w.say(ask.clone()).await?, sent);
        assert_eq!(w.triages(&sent.id).await, 1);
        w.say(ask).await?;
        assert_eq!(w.triages(&sent.id).await, 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_root_that_somebody_took_up_is_left_alone() {
    on_both(async |w| {
        w.gate.fail(2, triage);
        let ask = request();
        let sent = w.say(ask.clone()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        let word = event(Kind::Note, "codex-worker", "helper").in_thread(sent.seq);
        w.say(word).await?;
        w.say(ask).await?;
        // This wakes the task, which looks at both.
        w.gate.fail(1, triage);
        let other = w.say(request()).await?;
        soon("the other", async || w.triages(&other.id).await == 1).await;
        let last = w.say(request()).await?;
        assert_eq!(w.triages(&last.id).await, 1);
        assert_eq!(w.triages(&sent.id).await, 0);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_root_is_triaged_once_after_a_restart() {
    on_both(async |w| {
        w.gate.fail(usize::MAX, triage);
        let sent = w.say(request()).await?;
        w.restart().await?;
        assert_eq!(w.triages(&sent.id).await, 1);
        w.restart().await?;
        assert_eq!(w.triages(&sent.id).await, 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_root_for_an_offline_child_is_noted_without_its_caller() {
    on_both(async |w| {
        let child: Address = "lab::open::speaker".parse()?;
        let mut note = event(Kind::Note, "bob", "bob");
        note.to = vec![child.clone()];
        // The other is triaged first, and its call stops after that.
        let mut both = request();
        both.to.push(child);
        for (ask, last) in [(note, false), (both, true)] {
            let id = ask.id.clone();
            let held = async || {
                let replies = w.replies(&id).await;
                let held = |e: &&Event| e.meta.contains_key(meta::CHILD_OFFLINE);
                replies.iter().filter(held).count()
            };
            let stored = {
                let id = id.clone();
                move |w: &Write<'_>| match w {
                    Write::Append(_) if last => park(w),
                    Write::Append(e) => e.id == id,
                    Write::Put(..) | Write::Read(_) => false,
                }
            };
            w.cut(When::After, stored, w.say(ask.clone())).await;
            soon("the note", async || held().await == 1).await;
            w.say(ask).await?;
            assert_eq!(held().await, 1);
        }
        Ok(())
    })
    .await;
}

/// The note about the child Senate is not somebody dealing with the root.
#[tokio::test]
async fn a_root_for_an_offline_child_is_triaged_after_a_failure() {
    on_both(async |w| {
        let both = || {
            let mut ask = request();
            ask.to.push("lab::open::speaker".parse().unwrap());
            ask
        };
        w.gate.fail(1, triage);
        let sent = w.say(both()).await?;
        soon("the next turn", async || w.triages(&sent.id).await == 1).await;
        soon("the note", async || {
            let replies = w.replies(&sent.id).await;
            let mut replies = replies.iter();
            replies.any(|e| e.meta.contains_key(meta::CHILD_OFFLINE))
        })
        .await;

        w.gate.fail(2, triage);
        let ask = both();
        let sent = w.say(ask.clone()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        w.say(ask).await?;
        assert_eq!(w.triages(&sent.id).await, 1);

        w.gate.fail(usize::MAX, triage);
        let sent = w.say(both()).await?;
        w.restart().await?;
        assert_eq!(w.triages(&sent.id).await, 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_trigger_run_whose_caller_left_is_triaged() {
    on_both(async |w| {
        let run = Admin::Run {
            name: "sweep".into(),
        };
        let h = w.host.as_ref().unwrap();
        let alice = h.local.as_ref().unwrap().identify(&h.requests)?;
        let posted =
            |w: &Write<'_>| matches!(w, Write::Append(e) if e.meta.contains_key("trigger"));
        w.cut(
            When::After,
            posted,
            h.requests.clone().manage_trigger(run, &alice),
        )
        .await;
        let log = w.log().await;
        let root = log.iter().find(|e| e.meta.contains_key("trigger")).unwrap();
        soon("the triage", async || w.triages(&root.id).await == 1).await;
        Ok(())
    })
    .await;
}

// ---- Unseats ----------------------------------------------------------------

fn seat_change(w: &Write<'_>) -> bool {
    matches!(w, Write::Append(e) if e.meta.contains_key(meta::COMMITTEE_SEAT))
}

fn seat_removed(w: &Write<'_>) -> bool {
    matches!(w, Write::Append(e) if e.from == Address::Speaker && e.thread.is_some())
}

#[tokio::test]
async fn an_unseat_whose_caller_left_frees_the_alias_and_closes_questions() {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        let asked = w
            .say(event(Kind::Question, "helper", "codex-worker"))
            .await?;
        let before = w.replies(&asked.id).await.len();
        let change = unseat("codex-worker", false);
        w.cut(When::After, seat_change, w.change_seat(change.clone()))
            .await;
        soon("the alias", async || {
            w.alias_of("codex-worker").await.is_none()
        })
        .await;
        soon("the question", async || {
            w.replies(&asked.id).await.len() > before
        })
        .await;
        soon("the record", async || w.owed().await == 0).await;
        w.alias("codex-next", "builder").await?;
        // A repeat takes it from nobody.
        assert!(w.change_seat(change).await?.is_empty());
        assert_eq!(w.alias_of("codex-next").await.as_deref(), Some("builder"));
        assert_eq!(w.owed().await, 0);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_repeated_unseat_closes_the_questions_the_first_did_not() {
    on_both(async |w| {
        let asked = w
            .say(event(Kind::Question, "helper", "codex-worker"))
            .await?;
        let before = w.replies(&asked.id).await.len();
        w.gate.fail(2, seat_removed);
        let change = unseat("codex-worker", false);
        w.change_seat(change.clone()).await?;
        soon("two failures", async || w.gate.to_fail() == 0).await;
        assert_eq!(w.replies(&asked.id).await.len(), before);
        w.change_seat(change).await?;
        assert_eq!(w.replies(&asked.id).await.len(), before + 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_alias_an_unseat_owes_is_free_after_a_restart() {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        w.gate.fail(usize::MAX, aliases);
        assert!(w.change_seat(unseat("codex-worker", false)).await.is_err());
        assert_eq!(w.alias_of("codex-worker").await.as_deref(), Some("builder"));
        w.restart().await?;
        soon("the alias", async || {
            w.alias_of("codex-worker").await.is_none()
        })
        .await;
        soon("the record", async || w.owed().await == 0).await;
        w.alias("codex-next", "builder").await?;

        // An alias it is given when it is back is not owed.
        w.change_seat(join("codex-worker")).await?;
        w.alias("codex-worker", "returning").await?;
        w.restart().await?;
        w.gate.fail(1, triage);
        let sent = w.say(request().to(senator("codex-next"))).await?;
        soon("the task's turn", async || w.triages(&sent.id).await == 1).await;
        assert_eq!(
            w.alias_of("codex-worker").await.as_deref(),
            Some("returning")
        );
        assert_eq!(w.alias_of("codex-next").await.as_deref(), Some("builder"));
        Ok(())
    })
    .await;
}

/// An unseat stored by an earlier version has no record either.
#[tokio::test]
async fn an_unseat_that_keeps_the_alias_keeps_it() {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        w.cut(
            When::After,
            seat_change,
            w.change_seat(unseat("codex-worker", true)),
        )
        .await;
        for _ in 0..2 {
            w.gate.fail(1, triage);
            let sent = w.say(request().to(senator("codex-next"))).await?;
            soon("the task's turn", async || w.triages(&sent.id).await == 1).await;
            assert_eq!(w.alias_of("codex-worker").await.as_deref(), Some("builder"));
            w.restart().await?;
        }
        Ok(())
    })
    .await;
}

/// The seat is taken again before the task's turn, and perhaps given up once
/// more, with the alias kept.
async fn an_unseat_undone(again: bool) {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        w.gate.fail(usize::MAX, aliases);
        assert!(w.change_seat(unseat("codex-worker", false)).await.is_err());
        w.change_seat(join("codex-worker")).await?;
        if again {
            w.change_seat(unseat("codex-worker", true)).await?;
        }
        w.restart().await?;
        soon("the record", async || w.owed().await == 0).await;
        assert_eq!(w.alias_of("codex-worker").await.as_deref(), Some("builder"));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_unseat_undone_since_takes_no_alias() {
    an_unseat_undone(false).await;
}

#[tokio::test]
async fn an_unseat_takes_no_alias_that_a_later_one_keeps() {
    an_unseat_undone(true).await;
}

/// The record comes first, so a caller can leave with no unseat stored.
#[tokio::test]
async fn an_unseat_that_was_never_stored_owes_nothing() {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        w.gate.fail(1, seat_change);
        assert!(w.change_seat(unseat("codex-worker", false)).await.is_err());
        w.cut(
            When::After,
            |w| record(w, true),
            w.change_seat(unseat("codex-worker", false)),
        )
        .await;
        w.restart().await?;
        soon("the records", async || w.owed().await == 0).await;
        assert_eq!(w.alias_of("codex-worker").await.as_deref(), Some("builder"));
        Ok(())
    })
    .await;
}

fn record(w: &Write<'_>, put: bool) -> bool {
    matches!(w, Write::Put(key, is) if *is == put && key.starts_with("alias-release:"))
}

/// The first call stored nothing. Whatever the server does about that must not
/// take the record from the repeat.
#[tokio::test]
async fn a_repeated_unseat_keeps_its_record() {
    on_both(async |w| {
        w.alias("codex-worker", "builder").await?;
        w.gate.fail(1, seat_change);
        *w.gate.hold.lock().unwrap() = Some((When::Before, Box::new(|w| record(w, false))));
        let change = unseat("codex-worker", false);
        assert!(w.change_seat(change.clone()).await.is_err());
        let held = w.gate.held.notified();
        let held = tokio::time::timeout(Duration::from_millis(200), held).await;

        // The repeat is stored, and cannot free the alias.
        w.gate.fail(usize::MAX, aliases);
        assert!(w.change_seat(change).await.is_err());
        *w.gate.hold.lock().unwrap() = None;
        if held.is_ok() {
            w.gate.go_on.notify_one();
        }
        w.restart().await?;
        soon("the alias", async || {
            w.alias_of("codex-worker").await.is_none()
        })
        .await;
        soon("the record", async || w.owed().await == 0).await;
        Ok(())
    })
    .await;
}

/// Six roots on `web` wait for a write that does not end. What is owed for
/// them holds up nothing on `open`.
#[tokio::test(start_paused = true)]
async fn a_stuck_committee_delays_no_follow_up_elsewhere() {
    let w = World::on(false).await.unwrap();
    let stuck = |e: NewEvent| NewEvent {
        committee: at("web"),
        ..e
    };
    w.say(stuck(event(Kind::Note, "bob", "bob"))).await.unwrap();
    *w.gate.hold.lock().unwrap() = Some((
        When::Before,
        Box::new(|w| matches!(w, Write::Append(e) if e.committee == at("web"))),
    ));
    let roots = (0..6).map(|_| w.say(stuck(request())));
    let sent = futures::future::join_all(roots).await;
    assert!(sent.iter().all(|s| s.is_err()), "{sent:?}");

    let since = tokio::time::Instant::now();
    w.gate.fail(1, triage);
    let root = w.say(request()).await.unwrap();
    while w.triages(&root.id).await == 0 {
        assert!(since.elapsed() < Duration::from_secs(200), "not triaged");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let waited = since.elapsed();
    assert!(waited < Duration::from_secs(40), "{waited:?}");
    w.gate.go_on.notify_one();
}

// ---- Names ------------------------------------------------------------------

/// `open` and `other` have an alias `main`, each for its own agent, and `other`
/// is busy with a write. Only `other` has a `spare`.
#[tokio::test]
async fn a_name_does_not_wait_for_another_committee() {
    on_both(async |w| {
        let there = |body: &str| {
            let from = senator("alice");
            NewEvent::new(at("other"), Kind::Note, from, body)
        };
        w.say(there("hello")).await?;
        for (agent, alias, committee) in [
            ("codex-worker", "main", "open"),
            ("codex-next", "main", "other"),
            ("claude-third", "spare", "other"),
        ] {
            let set = serde_json::from_value(json!({"alias": alias, "committee": committee}))?;
            w.call("alice", AssignAlias(seat(agent), set)).await?;
        }
        let find = async |name: &str| {
            let query = json!({"name": name, "committee": "open"});
            let query = ResolveName(serde_json::from_value(query).unwrap());
            let found = w.call("bob", query).await.unwrap();
            serde_json::to_string(&found).unwrap()
        };
        let slow = |w: &Write<'_>| matches!(w, Write::Append(e) if e.body == "slow");
        let write = async || {
            let sent = w.say(event(Kind::Note, "helper", "main")).await.unwrap();
            assert_eq!(sent.to, [senator("codex-worker")]);
        };
        w.during(slow, w.say(there("slow")), write()).await;
        for (name, says) in [
            ("senator::main", "senator::codex-worker"),
            ("open::senator::main", "senator::codex-worker"),
            ("open::senator::spare", "has no senator spare"),
            ("open::senator::zzz", "has no senator zzz"),
            (
                "open::senator::codex-w",
                "did you mean [senator::codex-worker]?",
            ),
        ] {
            let found = w.during(slow, w.say(there("slow")), find(name)).await;
            assert!(found.contains(says), "{name}: {found}");
        }
        Ok(())
    })
    .await;
}

/// `web` and `yard` have an alias each and no event yet: nothing can have made
/// them private. Each is busy with its first event.
#[tokio::test]
async fn a_name_does_not_wait_for_a_committee_without_events() {
    on_both(async |w| {
        for (agent, alias, committee) in [
            ("codex-worker", "main", "open"),
            ("codex-next", "main", "web"),
            ("claude-third", "spare", "yard"),
        ] {
            let set = serde_json::from_value(json!({"alias": alias, "committee": committee}))?;
            w.call("alice", AssignAlias(seat(agent), set)).await?;
        }
        let send = w.say(event(Kind::Note, "helper", "main"));
        let sent = w.during(slow("slow"), w.say(noted("web", "slow")), send);
        assert_eq!(sent.await?.to, [senator("codex-worker")]);

        let find = json!({"name": "senator::spare", "committee": "open"});
        let find = w.call("bob", ResolveName(serde_json::from_value(find)?));
        let found = w.during(slow("slow"), w.say(noted("yard", "slow")), find);
        let found = serde_json::to_string(&found.await?)?;
        assert!(found.contains("senator::claude-third"), "{found}");
        Ok(())
    })
    .await;
}

// ---- The secretary ----------------------------------------------------------

fn noted(committee: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), Kind::Note, senator("bob"), body)
}

/// The next write of the note `body` does not end by itself.
fn slow(body: &'static str) -> impl Fn(&Write<'_>) -> bool + Send + 'static {
    move |w| matches!(w, Write::Append(e) if e.body == body)
}

impl World {
    /// `codex-worker` is the office's secretary. `other` has a log too.
    async fn with_secretary(&self) -> Result {
        let set = serde_json::from_value(json!({"secretaries": ["codex-worker"]}))?;
        self.call("alice", ReplaceSecretaries(seat("alice"), set))
            .await?;
        let set = serde_json::from_value(json!({"alias": "secretary", "committee": "office"}))?;
        self.call("alice", AssignAlias(seat("codex-worker"), set))
            .await?;
        for committee in ["office", "other"] {
            self.say(noted(committee, "hello")).await?;
        }
        Ok(())
    }

    /// The office's log as its secretary's person reads it.
    async fn office(&self) -> Vec<String> {
        let read = serde_json::from_value(json!({"after": 0})).unwrap();
        let page = self.call("alice", ReadEvents(at("office"), read)).await;
        let page = page.unwrap().events.into_iter();
        page.map(|e| e.body).collect()
    }
}

/// Nor does one that calls the secretary change by it: the call comes later.
#[tokio::test]
async fn a_message_does_not_wait_for_the_office() {
    on_both(async |w| {
        w.with_secretary().await?;
        let busy = || w.say(noted("office", "slow"));
        let plain = w.during(slow("slow"), busy(), w.say(noted("open", "hi")));
        assert!(plain.await?.to.is_empty());

        let ask = noted("open", "@secretary help");
        let id = ask.id.clone();
        let stored = async || w.log().await.into_iter().find(|e| e.id == id);
        let asked = async {
            // It ends with the notice in the office, which has to wait.
            let sent = w.say(ask.clone());
            assert!(
                tokio::time::timeout(Duration::from_secs(1), sent)
                    .await
                    .is_err()
            );
            stored().await.map(|e| e.to)
        };
        let to = w.during(slow("slow"), busy(), asked).await;
        assert_eq!(to, Some(vec![senator("codex-worker")]));
        assert_eq!(Some(w.say(ask.clone()).await?), stored().await);
        assert_eq!(
            w.office().await,
            ["hello", "slow", "slow", ask.body.as_str()]
        );
        Ok(())
    })
    .await;
}

/// The office's log cannot be read. Only a message that calls the secretary
/// needs it, under any name.
#[tokio::test]
async fn a_message_is_stored_while_the_office_cannot_be_read() {
    on_both(async |w| {
        w.with_secretary().await?;
        w.gate.lose(
            Lost::Error,
            |w| matches!(w, Write::Append(e) if e.committee == at("office")),
        );
        assert!(w.say(noted("office", "lost")).await.is_err());
        w.say(noted("open", "hi")).await?;
        w.say(event(Kind::Question, "bob", "codex-next")).await?;
        let mut direct = noted("open", "to its own name");
        direct.to = vec![senator("codex-worker")];
        let mention = noted("open", "@secretary help");
        for ask in [&direct, &mention] {
            let failed = w.say(ask.clone()).await.unwrap_err();
            assert_eq!(failed.status(), 503, "{failed:?}");
        }
        *w.gate.fail.lock().unwrap() = None;
        for ask in [direct, mention] {
            let stored = w.say(ask).await?;
            assert_eq!(stored.to, [senator("codex-worker")]);
            assert!(w.office().await.contains(&stored.body), "{stored:?}");
        }
        Ok(())
    })
    .await;
}

/// The secretary was called from `other` and from `open`, and `other` is busy.
#[tokio::test]
async fn the_office_log_does_not_wait_for_where_the_secretary_was_called() {
    on_both(async |w| {
        w.with_secretary().await?;
        for committee in ["other", "open"] {
            w.say(noted(committee, &format!("@secretary from {committee}")))
                .await?;
        }
        let read = w.during(slow("slow"), w.say(noted("other", "slow")), w.office());
        let all = ["hello", "@secretary from other", "@secretary from open"];
        assert_eq!(read.await, all);
        Ok(())
    })
    .await;
}

// ---- Triggers ---------------------------------------------------------------

#[tokio::test]
async fn the_list_of_triggers_waits_for_no_committee() {
    on_both(async |w| {
        let h = w.host.as_ref().unwrap();
        let alice = h.local.as_ref().unwrap().identify(&h.requests)?;
        let requests = h.requests.clone();
        let list = requests.manage_trigger(Admin::List, &alice);
        let rows = w.during(slow("slow"), w.say(noted("open", "slow")), list);
        assert_eq!(rows.await?[0]["name"], "sweep");
        Ok(())
    })
    .await;
}

/// Alice's change was stored, but neither she nor the committee's writer could
/// learn of it, also when that writer failed. Until the log has been read,
/// nobody is told what the writer said before.
#[tokio::test]
async fn a_committee_whose_writer_missed_a_change_is_not_taken_for_public() {
    for how in [Lost::Error, Lost::Panic] {
        on_both(async |w| {
            w.say(noted("open", "hello")).await?;
            let h = w.host.as_ref().unwrap();
            let bob = h.managed[&name("bob")].identify(&h.requests)?;
            let seen = async || {
                let rows = h.requests.clone().manage_trigger(Admin::List, &bob).await?;
                let rows = rows.as_array().unwrap().iter();
                Reply::Ok(rows.map(|r| r["name"].clone()).collect::<Vec<_>>())
            };
            assert_eq!(seen().await?, ["sweep", "tidy"]);

            w.gate.lose(
                how,
                |w| matches!(w, Write::Append(e) if e.meta.contains_key(meta::COMMITTEE_VISIBILITY)),
            );
            let hide = json!({"private": true, "members": [], "id": EventId::new()});
            let hide = SetVisibility(at("open"), serde_json::from_value(hide)?);
            assert!(w.call("alice", hide).await.is_err());
            // Nobody can say who may see that one.
            assert_eq!(seen().await?, ["tidy"]);
            *w.gate.fail.lock().unwrap() = None;
            assert_eq!(seen().await?, ["tidy"]);
            let page = json!({"after": 0});
            let page = ReadEvents(at("open"), serde_json::from_value(page)?);
            assert_eq!(w.call("bob", page).await.unwrap_err().status(), 404);

            // The writer has said it again: nobody waits for it.
            let say = event(Kind::Note, "alice", "alice");
            let say = w.say(NewEvent {
                body: "slow".into(),
                ..say
            });
            assert_eq!(w.during(slow("slow"), say, seen()).await?, ["tidy"]);

            // With none left, an empty list would say that there are none.
            w.gate.lose(
                how,
                |w| matches!(w, Write::Append(e) if e.committee == at("web")),
            );
            assert!(w.say(noted("web", "lost")).await.is_err());
            let unknown = seen().await.unwrap_err();
            assert!(unknown.message().contains("try again"), "{unknown:?}");
            // Carol is limited to `other`, which has none.
            let carol = h.managed[&name("carol")].identify(&h.requests)?;
            let requests = h.requests.clone();
            let none = requests.manage_trigger(Admin::List, &carol).await?;
            assert_eq!(none, json!([]));
            *w.gate.fail.lock().unwrap() = None;
            assert_eq!(seen().await?, ["tidy"]);
            Ok(())
        })
        .await;
    }
}

// ---- Listings ---------------------------------------------------------------

/// A change of who may read `committee`, with the caller's own access kept.
fn hide(committee: &str, members: &[&str]) -> SetVisibility {
    let change = json!({"private": true, "members": members, "id": EventId::new()});
    SetVisibility(at(committee), serde_json::from_value(change).unwrap())
}

fn archive(committee: &str) -> SetArchive {
    let change = json!({"archived": true, "id": EventId::new()});
    SetArchive(at(committee), serde_json::from_value(change).unwrap())
}

impl World {
    /// The writer of `committee` answers nobody from now on, until
    /// [`World::answer_again`].
    async fn silence(&self, committee: &'static str) {
        let write =
            move |w: &Write<'_>| matches!(w, Write::Append(e) if e.committee == at(committee));
        *self.gate.hold.lock().unwrap() = Some((When::Before, Box::new(write)));
        let mut note = noted(committee, "slow");
        note.from = senator("alice");
        tokio::select! {
            _ = self.say(note) => panic!("it answered"),
            () = self.gate.held.notified() => {}
        }
    }

    fn answer_again(&self) {
        self.gate.go_on.notify_waiters();
    }

    /// The committees `who` is told of: the open ones, then the archived ones.
    async fn told(&self, who: &str) -> Reply<[Vec<String>; 2]> {
        let me = self.call(who, WhoAmI).await?;
        Ok([me.committees, me.archived].map(|ids| ids.iter().map(ToString::to_string).collect()))
    }

    async fn directory(&self, who: &str, committee: Option<&str>) -> Reply<Vec<Value>> {
        let query = serde_json::from_value(json!({"committee": committee})).unwrap();
        let found = self.call(who, ReadDirectory(query)).await?;
        Ok(found.committees.iter().map(|c| json!(c)).collect())
    }

    /// The committees in the directory of `who`.
    async fn shown(&self, who: &str) -> Reply<Vec<String>> {
        let found = self.directory(who, None).await?;
        Ok(found
            .iter()
            .map(|c| c["id"].as_str().unwrap().into())
            .collect())
    }
}

/// `other` and `web` are busy. Nobody asks them who somebody is. The directory
/// waits for both together, and shows them as they can be known without them,
/// and `yard`, which comes after them, as always.
#[tokio::test(start_paused = true)]
async fn a_listing_does_without_a_committee_that_does_not_answer() {
    on_both(async |w| {
        for committee in ["other", "web", "yard"] {
            w.say(noted(committee, "hello")).await?;
            let duty = json!({"senator": "helper", "duty": "reviews"});
            let mut says = noted(committee, "mine").with_meta(meta::DUTY, duty);
            says.from = senator("helper");
            w.say(says).await?;
            for (who, agent) in [("bob", "helper"), ("alice", "codex-worker")] {
                let beat = json!({"agent": agent, "sessions": 1, "cursor": 0});
                let beat = SendHeartbeat(at(committee), serde_json::from_value(beat)?);
                w.call(who, beat).await?;
            }
        }
        // Its chair has not been there since the server started.
        let chair = PutChair {
            committee: at("web"),
            senator: seat("codex-next"),
            acted_by: None,
        };
        w.call("alice", chair).await?;
        let stream = json!({"after": 0, "senator": "helper"});
        let stream = Subscribe(at("web"), serde_json::from_value(stream)?, false);
        let _open = w.call("bob", stream).await?;
        let whole = w.directory("bob", None).await?;
        let ids = ["open", "other", "web", "yard"];
        assert_eq!(whole.iter().map(|c| &c["id"]).collect::<Vec<_>>(), ids);

        w.silence("other").await;
        w.silence("web").await;
        let since = tokio::time::Instant::now();
        assert_eq!(
            w.told("bob").await?,
            [ids.map(String::from).to_vec(), vec![]]
        );
        assert!(since.elapsed() < Duration::from_secs(1), "it waited");

        // One that gives up leaves nothing behind.
        let left = tokio::time::timeout(Duration::from_secs(1), w.directory("bob", None));
        assert!(left.await.is_err());

        let mut expected = whole.clone();
        for (committee, there, helper, active) in [(1, 2, "disconnected", 0), (2, 3, "online", 1)] {
            let entry = &mut expected[committee];
            entry["active_members"] = json!(active);
            let members = entry["members"].as_array_mut().unwrap();
            assert_eq!(members.len(), there, "{members:?}");
            for member in members {
                if member["address"] == "senator::codex-next" {
                    assert_eq!(member["presence"], "absent");
                    assert_eq!(member["role"], "chair");
                    continue;
                }
                assert_eq!(member["presence"], "online");
                let is_helper = member["address"] == "senator::helper";
                assert_eq!(member["duty"], json!(is_helper.then_some("reviews")));
                member["presence"] = json!(if is_helper { helper } else { "disconnected" });
            }
        }
        for asked in [None, Some("web")] {
            let since = tokio::time::Instant::now();
            let found = w.directory("bob", asked).await?;
            let waited = since.elapsed().as_secs();
            assert!((30..32).contains(&waited), "{asked:?}: {waited} s");
            let of = |all: &[Value]| {
                let all = all.iter().filter(|c| asked.is_none_or(|a| c["id"] == a));
                all.cloned().collect::<Vec<_>>()
            };
            assert_eq!(found, of(&expected), "{asked:?}");
        }
        w.answer_again();
        // Both have stored what they were at.
        for committee in ["other", "web"] {
            w.say(noted(committee, "after")).await?;
        }
        let again = w.directory("bob", None).await?;
        for (now, before) in again.iter().zip(&whole) {
            assert_eq!(now["members"], before["members"]);
        }
        Ok(())
    })
    .await;
}

/// Its writer says what changed before it answers the change, so it need not
/// be asked afterwards.
#[tokio::test(start_paused = true)]
async fn a_listing_after_a_change_shows_it_while_the_committee_is_busy() {
    on_both(async |w| {
        for committee in ["other", "web"] {
            w.say(noted(committee, "hello")).await?;
        }
        w.call("alice", hide("other", &["bob"])).await?;
        w.call("alice", archive("web")).await?;
        w.silence("other").await;
        let told = |open: &[&str], archived: &[&str]| {
            [open, archived].map(|ids| ids.iter().map(ToString::to_string).collect::<Vec<_>>())
        };
        assert_eq!(w.told("bob").await?, told(&["open", "other"], &["web"]));
        w.answer_again();

        // Also a change made while a listing waits for another committee.
        w.call("alice", hide("open", &["bob"])).await?;
        w.silence("other").await;
        let (shown, hidden) = tokio::join!(w.shown("bob"), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            w.call("alice", hide("open", &[])).await
        });
        hidden?;
        assert_eq!(shown?, ["other"]);
        w.answer_again();
        w.call("alice", hide("open", &["bob"])).await?;

        w.call("alice", hide("other", &[])).await?;
        w.silence("other").await;
        assert_eq!(w.told("bob").await?, told(&["open"], &["web"]));
        assert_eq!(w.told("carol").await?, told(&[], &[]));
        assert_eq!(w.shown("bob").await?, ["open"]);
        assert!(w.directory("bob", Some("other")).await?.is_empty());
        w.answer_again();
        w.restart().await?;
        w.silence("other").await;
        assert_eq!(w.told("bob").await?, told(&["open"], &["web"]));
        w.answer_again();
        Ok(())
    })
    .await;
}

/// The change was stored, but its writer could not learn of it, also when that
/// writer failed. A listing says so rather than show the state before, or
/// leave the committee out.
#[tokio::test]
async fn a_listing_fails_while_a_committee_does_not_know_its_state() {
    for (how, archives) in [
        (Lost::Error, false),
        (Lost::Panic, false),
        (Lost::Error, true),
        (Lost::Panic, true),
    ] {
        on_both(async |w| {
            w.say(noted("web", "hello")).await?;
            w.gate.lose(
                how,
                |w| matches!(w, Write::Append(e) if e.committee == at("web")),
            );
            if archives {
                w.call("alice", archive("web")).await.unwrap_err();
            } else {
                w.call("alice", hide("web", &[])).await.unwrap_err();
            }
            assert_eq!(w.told("bob").await.unwrap_err().status(), 503);
            for asked in [None, Some("web")] {
                let failed = w.directory("bob", asked).await.unwrap_err();
                assert_eq!(failed.status(), 503, "{asked:?}");
            }
            *w.gate.fail.lock().unwrap() = None;
            let [open, archived] = w.told("bob").await?;
            assert_eq!(open, ["open"]);
            assert_eq!(archived == ["web"], archives, "{archived:?}");
            assert_eq!(w.shown("bob").await?, ["open"]);
            Ok(())
        })
        .await;
    }
}

/// The log lists it from its first event on, and that one makes it private.
#[tokio::test]
async fn a_committee_founded_as_private_is_never_listed_as_public() {
    on_both(async |w| {
        let first = |w: &Write<'_>| matches!(w, Write::Append(e) if e.committee == at("lab"));
        *w.gate.hold.lock().unwrap() = Some((When::After, Box::new(first)));
        let look = async {
            w.gate.held.notified().await;
            let logs = w.gate.inner.committees().await.unwrap();
            assert!(logs.contains(&at("lab")));
            let mut told = Box::pin(w.told("bob"));
            let early = tokio::time::timeout(Duration::from_millis(200), &mut told).await;
            w.gate.go_on.notify_one();
            match early {
                Ok(told) => told,
                Err(_) => told.await,
            }
        };
        let (founded, told) = tokio::join!(w.call("alice", hide("lab", &[])), look);
        founded?;
        assert_eq!(told?[0], ["open"]);
        Ok(())
    })
    .await;
}

// ---- A child Senate that is offline -----------------------------------------

/// The office answers for it. On a committee that is private by then, the
/// answer is for the person who asked, and goes to no child, also not to one
/// that asked.
#[tokio::test]
async fn an_answer_for_an_offline_child_stays_on_a_private_committee() {
    for (private, child_asks) in [(false, false), (true, false), (false, true), (true, true)] {
        on_both(async |w| {
            let lab: Address = "lab::open::speaker".parse()?;
            let mut ask = event(Kind::Question, "bob", "bob");
            ask.to = vec![lab.clone()];
            if child_asks {
                ask.from = "north::open::speaker".parse()?;
            }
            let asker = ask.from.clone();
            let asked = w.call("bob", AppendEvent(ask)).await?.event.seq;
            let set =
                json!({"private": private, "members": ["alice", "bob"], "id": EventId::new()});
            let set = SetVisibility(at("open"), serde_json::from_value(set)?);
            if private {
                w.call("alice", set).await?;
            }
            let work = async |operation| {
                let h = w.host.as_ref().unwrap();
                let alice = h.local.as_ref().unwrap().identify(&h.requests).unwrap();
                let request = SecretaryWorkRequest {
                    actor: seat("alice"),
                    principal: None,
                    operation,
                };
                Box::pin(secretary_work::work(h.requests.clone(), alice, Ok(request))).await
            };
            let list = SecretaryWorkOp::ListIntelligentTasks {
                committee: Some(at("open")),
                kind: Some(IntelligentTaskKind::OfflineCover),
                include_closed: false,
            };
            let SecretaryWorkReply::IntelligentTasks { tasks } = work(list).await? else {
                panic!("no list");
            };
            let offered = tasks.iter().find(|t| t.thread == Some(asked)).unwrap();
            let claim = SecretaryWorkOp::ClaimIntelligentTask {
                task: offered.id.clone(),
                id: EventId::new(),
                lease_secs: None,
            };
            let SecretaryWorkReply::IntelligentTaskSaved { task, .. } = work(claim).await? else {
                panic!("no claim");
            };
            let submit = SecretaryWorkOp::SubmitIntelligentTask {
                task: task.id.clone(),
                id: EventId::new(),
                attempt: task.attempts,
                submission: IntelligentTaskSubmission::OfflineCover {
                    answer: Some("tomorrow".into()),
                },
            };
            work(submit).await?;
            let log = w.log().await;
            let answer = log.iter().find(|e| e.kind == Kind::Answer).unwrap();
            let mut to = vec![asker, lab];
            to.retain(|to| !private || to.as_child().is_none());
            assert_eq!(answer.to, to);
            assert!(answer.body.contains("tomorrow"));
            Ok(())
        })
        .await;
    }
}

// ---- A request to oneself ---------------------------------------------------

/// Only a chair may send one. An alias or `senator::*` stands for its agent, and
/// a mention is no recipient.
#[tokio::test]
async fn a_request_to_oneself_is_refused_by_any_name() {
    on_both(async |w| {
        w.with_secretary().await?;
        w.alias("codex-worker", "deputy").await?;
        w.alias("codex-next", "buddy").await?;
        let chair = PutChair {
            committee: at("open"),
            senator: seat("codex-next"),
            acted_by: None,
        };
        w.call("alice", chair).await?;
        for to in [
            vec!["codex-worker"],
            vec!["deputy"],
            vec!["secretary"],
            vec!["helper", "deputy"],
        ] {
            let mut ask = event(Kind::Request, "codex-worker", to[0]);
            ask.to = to.iter().map(|to| senator(to)).collect();
            let sent = w.say(ask).await.map(|e| e.to);
            let why = sent.expect_err("it was stored").to_string();
            assert!(why.contains("a request to itself"), "{to:?}: {why}");
        }
        // Not by a mention alone either.
        for body in ["@secretary do it", "@office::secretary do it"] {
            let mut ask = event(Kind::Request, "codex-worker", "helper");
            (ask.to, ask.body) = (vec![], body.into());
            let sent = w.say(ask).await.map(|e| e.to);
            let why = sent.expect_err("it was stored").to_string();
            assert!(why.contains("a request to itself"), "{body}: {why}");
        }
        for (from, to) in [("helper", "deputy"), ("codex-next", "buddy")] {
            w.say(event(Kind::Request, from, to)).await?;
        }
        // `senator::*` is the only agent there.
        let beat = json!({"agent": "codex-worker", "sessions": 1, "cursor": 0});
        let beat = SendHeartbeat(at("web"), serde_json::from_value(beat)?);
        w.call("alice", beat).await?;
        let chair = PutChair {
            committee: at("web"),
            senator: seat("alice"),
            acted_by: None,
        };
        w.call("alice", chair).await?;
        let mut alone = event(Kind::Request, "codex-worker", "helper");
        alone.committee = at("web");
        alone.to = vec![Address::AnyAgent];
        let sent = w.say(alone).await.map(|e| e.to);
        let why = sent.expect_err("it was stored").to_string();
        assert!(why.contains("a request to itself"), "{why}");
        // The secretary may say who it is.
        let mut ask = event(Kind::Request, "codex-worker", "helper");
        ask.body = "please answer @secretary".into();
        w.say(ask).await?;
        Ok(())
    })
    .await;
}
