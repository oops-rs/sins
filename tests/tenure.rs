#![cfg(feature = "host")]
//! Personal grants bound to a Chair's tenure, beside the default grants that
//! return with the same Chair. A store wrapper pauses or fails one named
//! write, so each ordering is chosen by the test. Nothing waits on a clock.
use std::{
    future::Future,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use sins::{
    Address, Appended, ChairSource, CommitteeId, CommitteeSeatAction, CommitteeSeatPolicy,
    DuplicateDutyPolicy, DutyPayload, Event, EventId, Kind, MirrorRef, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, SetCommitteeSeat, SetCommitteeSeatPolicy, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{
                dispatch, issue_grant, issue_tenure_grant, put_session, revoke_grant,
            },
            procedure::invoke,
        },
        procedure::{
            AppendEvent, GetChair, PutChair, ReadDelegation, SendHeartbeat, SetSeat, SetSeatPolicy,
            TaskCommand,
        },
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use tokio::sync::oneshot;

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Stored<T> = std::result::Result<T, LogError>;
type Called<T> = std::result::Result<T, ApiFailure>;

enum Fault {
    /// The write never happens.
    Before,
    /// The write is durable and only its acknowledgement is lost.
    After,
    /// Stop just before the write until released.
    Pause(oneshot::Sender<()>, oneshot::Receiver<()>),
}

/// Applies one-shot faults to appends and registry writes by label prefix.
struct Probe {
    inner: Arc<dyn LogStore>,
    faults: Mutex<Vec<(String, Fault)>>,
}

struct Paused {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Probe {
    fn new(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            faults: Mutex::default(),
        })
    }

    fn fail(&self, label: &str, fault: Fault) {
        self.faults.lock().unwrap().push((label.into(), fault));
    }

    fn pause(&self, label: &str) -> Paused {
        let (reached, at) = oneshot::channel();
        let (release, go) = oneshot::channel();
        self.fail(label, Fault::Pause(reached, go));
        Paused {
            reached: at,
            release,
        }
    }

    async fn run<T>(&self, label: String, op: impl Future<Output = Stored<T>>) -> Stored<T> {
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let at = faults.iter().position(|(p, _)| label.starts_with(p));
            at.map(|i| faults.remove(i).1)
        };
        match fault {
            Some(Fault::Before) => return Err(LogError::Task("injected".into())),
            Some(Fault::After) => {
                op.await?;
                return Err(LogError::Task("injected".into()));
            }
            Some(Fault::Pause(reached, go)) => {
                let _ = reached.send(());
                let _ = go.await;
            }
            None => {}
        }
        op.await
    }
}

fn label(event: &NewEvent) -> String {
    let kind = [
        (sins::meta::CHAIR, "chair"),
        (sins::meta::DELEGATION_BUDGET, "root"),
    ]
    .into_iter()
    .find(|(key, _)| event.meta.contains_key(*key))
    .map_or("other", |(_, name)| name);
    format!("append {kind}")
}

#[async_trait]
impl LogStore for Probe {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn close(&self) -> Stored<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.run(label(&event), self.inner.append(event)).await
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
        self.run(label(&event), self.inner.append_bound(event, bindings))
            .await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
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
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, seq: Seq) -> Stored<()> {
        self.inner.set_cursor(c, o, n, seq).await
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
    async fn mirror_of_message(&self, p: &str, m: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(p, m).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, agent).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, serde_json::Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<serde_json::Value>> {
        self.inner.registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: serde_json::Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, serde_json::Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<serde_json::Value>) -> Stored<()> {
        self.run(format!("put {key}"), self.inner.put_registry(key, value))
            .await
    }
}

const AGENTS: [&str; 3] = ["lead", "worker", "codex-assistant"];

fn committee() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn name(agent: &str) -> SenatorName {
    agent.parse().unwrap()
}

async fn open(store: Arc<dyn LogStore>) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: AGENTS
            .map(|s| SeatedAgent::new(name(s), owner.clone()))
            .into(),
        ..Default::default()
    };
    let mut config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(owner.clone(), "test-only")],
    );
    config.owners = vec![owner.clone()];
    Ok(host::launch(
        Server::builder(config, store),
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

fn grant() -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new("alice").unwrap(),
        secretary: name("codex-assistant"),
        committee: committee(),
        chair: name("lead"),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests: 4,
        max_children: 2,
    }
}

/// The public calls a trusted local adapter makes, as the local person.
#[derive(Clone)]
struct Desk(Arc<Host>);

impl Desk {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        Ok(Self(Arc::new(open(store).await?)))
    }
    fn person(&self) -> host::ops::Person {
        let local = self.0.local.as_ref().unwrap();
        local.identify(&self.0.requests).unwrap()
    }
    async fn call<P: sins::engine::procedure::Procedure>(&self, input: P) -> Called<P::Output> {
        Box::pin(invoke(&self.0.requests, &self.person(), None, input)).await
    }
    async fn issue(&self, g: &SecretaryGrant) -> Called<()> {
        Box::pin(issue_grant(&self.0.requests, &self.person(), g.clone())).await
    }
    async fn issue_bound(&self, g: &SecretaryGrant) -> Called<()> {
        Box::pin(issue_tenure_grant(
            &self.0.requests,
            &self.person(),
            g.clone(),
        ))
        .await
    }
    async fn revoke(&self, g: &SecretaryGrant) -> Called<()> {
        Box::pin(revoke_grant(&self.0.requests, &self.person(), &g.id)).await
    }
    async fn dispatch(&self, g: &SecretaryGrant, slot: u32) -> Called<Event> {
        let (ctx, body) = (&self.0.requests, "review".to_string());
        Box::pin(dispatch(
            ctx,
            &self.person(),
            &g.secretary,
            &g.id,
            slot,
            body,
        ))
        .await
    }
    async fn delegate(&self, root: Seq) -> Called<Event> {
        let command = TaskCommand {
            id: EventId::new(),
            committee: committee(),
            from: Address::senator(&name("lead")),
            root,
            operation: ThreadOperation::Delegate {
                worker: name("worker"),
                body: "check".into(),
            },
        };
        Ok(self.call(command).await?.event)
    }
    async fn live(&self, seq: Seq) -> Called<bool> {
        Ok(self.call(ReadDelegation(committee(), seq)).await?.is_some())
    }
    async fn chair(&self) -> Called<(Option<SenatorName>, Option<ChairSource>)> {
        let info = self.call(GetChair(committee())).await?;
        Ok((info.chair, info.source))
    }
    async fn seat_chair(&self, chair: &str) -> Called<()> {
        let put = PutChair {
            committee: committee(),
            senator: name(chair),
            acted_by: None,
        };
        self.call(put).await.map(drop)
    }
    async fn seat(&self, agent: &str, action: CommitteeSeatAction) -> Called<()> {
        let change = SetCommitteeSeat {
            senator: name(agent),
            action,
            id: EventId::new(),
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        self.call(SetSeat(committee(), change)).await.map(drop)
    }
    async fn note(&self, agent: &str, event: impl FnOnce(NewEvent) -> NewEvent) -> Called<()> {
        let from = Address::senator(&name(agent));
        let note = NewEvent::new(committee(), Kind::Note, from, "ready");
        self.call(AppendEvent(event(note))).await.map(drop)
    }
    async fn beat(&self, agent: &str, left: bool) -> Called<()> {
        let beat = Heartbeat {
            agent: name(agent),
            dir: None,
            branch: None,
            sessions: u32::from(!left),
            cursor: Seq::ZERO,
            left,
            paused: false,
            hosted: None,
        };
        self.call(SendHeartbeat(committee(), beat)).await.map(drop)
    }
    async fn appoint(&self) -> Called<()> {
        let session = SetSecretarySession {
            senator: name("codex-assistant"),
            appointed: true,
        };
        let (ctx, owner) = (self.0.requests.clone(), Ok("alice".to_string()));
        Box::pin(put_session(ctx, self.person(), owner, Ok(session)))
            .await
            .map(drop)
    }
    /// Three seated agents and an appointed session. No Chair is set.
    async fn seat_all(&self) -> Result<()> {
        for agent in AGENTS {
            self.note(agent, |note| note).await?;
            self.beat(agent, false).await?;
        }
        Ok(self.appoint().await?)
    }
    async fn prepare(&self) -> Result<()> {
        self.seat_all().await?;
        Ok(self.seat_chair("lead").await?)
    }
    async fn close(self) -> Result<()> {
        let host = Arc::into_inner(self.0).expect("the last handle");
        Ok(host.runtime.shutdown().await?)
    }
}

/// A SQLite file is opened again. A memory log lives as long as its process,
/// so there the same store gets a new engine, which replays it.
enum Backend {
    Memory(Arc<dyn LogStore>),
    Sqlite(tempfile::TempDir),
}

impl Backend {
    fn memory() -> Self {
        Self::Memory(Arc::new(MemoryStore::new()))
    }
    fn sqlite() -> Self {
        Self::Sqlite(tempfile::tempdir().unwrap())
    }
    async fn open(&self) -> Result<Desk> {
        let store = match self {
            Self::Memory(store) => store.clone(),
            Self::Sqlite(dir) => {
                let url = format!("sqlite:{}", dir.path().join("history.db").display());
                sins::storage::connect(&url).await?
            }
        };
        Desk::open(store).await
    }
    async fn restart(&self, desk: Desk) -> Result<Desk> {
        desk.close().await?;
        self.open().await
    }
}

/// How the Chair leaves office before the same agent is appointed again.
#[derive(Clone, Copy)]
enum Leave {
    /// Another agent is appointed.
    Replaced,
    /// The Chair's seat is removed and the first seated agent succeeds it.
    Unseated,
    /// An agent of the same owner takes the offline Chair's duty.
    DutyReplaced,
}

impl Leave {
    async fn setup(self, d: &Desk) -> Result<()> {
        if let Self::DutyReplaced = self {
            let policy = CommitteeSeatPolicy {
                duplicate_duty: Some(DuplicateDutyPolicy::ReplaceOwn),
                ..Default::default()
            };
            let change = SetCommitteeSeatPolicy {
                policy: Some(policy),
                id: EventId::new(),
            };
            d.call(SetSeatPolicy(committee(), change)).await?;
            duty(d, "lead", RELEASE).await?;
        }
        Ok(())
    }

    async fn leave(self, d: &Desk) -> Result<()> {
        match self {
            Self::Replaced => d.seat_chair("worker").await?,
            Self::Unseated => d.seat("lead", CommitteeSeatAction::Unseat).await?,
            Self::DutyReplaced => {
                d.beat("lead", true).await?;
                duty(d, "worker", RELEASE).await?;
            }
        }
        let expected = match self {
            Self::Replaced => ChairSource::Set,
            _ => ChairSource::FirstAgent,
        };
        assert_eq!(d.chair().await?, (Some(name("worker")), Some(expected)));
        Ok(())
    }

    async fn back(self, d: &Desk) -> Result<()> {
        if let Self::DutyReplaced = self {
            duty(d, "worker", "Triage crash reports for the iOS client").await?;
        }
        if !matches!(self, Self::Replaced) {
            d.seat("lead", CommitteeSeatAction::Join).await?;
            d.beat("lead", false).await?;
        }
        d.seat_chair("lead").await?;
        assert_eq!(
            d.chair().await?,
            (Some(name("lead")), Some(ChairSource::Set))
        );
        Ok(())
    }
}

const RELEASE: &str = "Review the release checklist for the iOS client";

async fn duty(d: &Desk, agent: &str, duty: &str) -> Called<()> {
    let payload = DutyPayload {
        senator: name(agent),
        duty: duty.into(),
    };
    d.note(agent, |note| {
        note.with_meta(sins::meta::DUTY, payload.value())
    })
    .await
}

#[track_caller]
fn refused<T: std::fmt::Debug>(result: Called<T>) -> u16 {
    result.unwrap_err().status()
}

/// One bound and one default grant with the same terms go through the same
/// tenure, a change of Chair and the old Chair's return.
async fn tenure(backend: Backend, leave: Leave) -> Result<()> {
    let d = backend.open().await?;
    d.prepare().await?;
    leave.setup(&d).await?;
    let (bound, plain) = (grant(), grant());
    d.issue_bound(&bound).await?;
    d.issue(&plain).await?;
    let root = d.dispatch(&bound, 0).await?;
    let child = d.delegate(root.seq).await?;
    let plain_root = d.dispatch(&plain, 0).await?;
    for seq in [root.seq, child.seq, plain_root.seq] {
        assert!(d.live(seq).await?);
    }

    // The same tenure: a repeated appointment and a restart keep everything.
    d.seat_chair("lead").await?;
    let d = backend.restart(d).await?;
    for seq in [root.seq, child.seq, plain_root.seq] {
        assert!(d.live(seq).await?);
    }
    d.issue_bound(&bound).await?;
    assert_eq!(d.dispatch(&bound, 0).await?, root);
    let second = d.dispatch(&bound, 1).await?;
    assert!(d.live(second.seq).await?);
    assert!(d.live(d.delegate(second.seq).await?.seq).await?);

    leave.leave(&d).await?;
    for seq in [root.seq, child.seq, second.seq, plain_root.seq] {
        assert!(!d.live(seq).await?);
    }
    for g in [&bound, &plain] {
        assert_eq!(refused(d.dispatch(g, 2).await), 403);
    }

    leave.back(&d).await?;
    let mut d = d;
    for restarted in [false, true] {
        for seq in [root.seq, child.seq, second.seq, plain_root.seq] {
            assert!(!d.live(seq).await?);
        }
        // The bound grant ended with its tenure: no slot, used or unused.
        for slot in 0..bound.max_requests {
            assert_eq!(refused(d.dispatch(&bound, slot).await), 403);
        }
        assert_eq!(refused(d.delegate(root.seq).await), 403);
        // A retry cannot bind the ID to the new tenure, as either kind.
        assert_eq!(refused(d.issue_bound(&bound).await), 403);
        assert_eq!(refused(d.issue(&bound).await), 400);
        assert_eq!(refused(d.dispatch(&bound, 2).await), 403);
        // 0.4.0: a default grant names the seat holder, so unused slots return.
        assert_eq!(refused(d.dispatch(&plain, 0).await), 403);
        let next = d.dispatch(&plain, if restarted { 2 } else { 1 }).await?;
        assert!(d.live(next.seq).await?);
        // A fresh bound grant belongs to the new tenure.
        let fresh = grant();
        d.issue_bound(&fresh).await?;
        let root = d.dispatch(&fresh, 0).await?;
        assert!(d.live(root.seq).await?);
        d = backend.restart(d).await?;
    }
    d.close().await
}

#[tokio::test]
async fn a_bound_grant_ends_when_another_chair_is_appointed() -> Result<()> {
    Box::pin(tenure(Backend::memory(), Leave::Replaced)).await?;
    Box::pin(tenure(Backend::sqlite(), Leave::Replaced)).await
}

#[tokio::test]
async fn a_bound_grant_ends_when_the_chair_is_unseated() -> Result<()> {
    Box::pin(tenure(Backend::memory(), Leave::Unseated)).await?;
    Box::pin(tenure(Backend::sqlite(), Leave::Unseated)).await
}

#[tokio::test]
async fn a_bound_grant_ends_when_a_duplicate_duty_replaces_the_chair() -> Result<()> {
    Box::pin(tenure(Backend::memory(), Leave::DutyReplaced)).await?;
    Box::pin(tenure(Backend::sqlite(), Leave::DutyReplaced)).await
}

/// Runs `call` beside the test. Its result is read only after the test has
/// released whatever the call waits on.
fn start<T, F>(
    desk: &Desk,
    grant: &SecretaryGrant,
    call: impl FnOnce(Desk, SecretaryGrant) -> F,
) -> tokio::task::JoinHandle<Called<T>>
where
    T: Send + 'static,
    F: Future<Output = Called<T>> + Send + 'static,
{
    tokio::spawn(call(desk.clone(), grant.clone()))
}

/// Gives a started call a turn and checks that it has not finished. This
/// does not show how far the call got. A test that needs a call inside the
/// writer pauses the store there, or reads the writer's own refusal.
async fn waits<T>(call: &tokio::task::JoinHandle<T>) {
    tokio::task::yield_now().await;
    assert!(!call.is_finished());
}

async fn probed() -> Result<(Arc<Probe>, Desk)> {
    let store = Probe::new(Arc::new(MemoryStore::new()));
    let desk = Desk::open(store.clone()).await?;
    desk.prepare().await?;
    Ok((store, desk))
}

/// Lock order: the committee writer, then the personal gate. A bound issue
/// takes the gate inside the writer, and nothing waits for the writer while
/// holding the gate, so a chair change and a revocation queued behind it finish.
#[tokio::test]
async fn a_bound_issue_holds_the_gate_while_a_chair_change_and_a_revocation_wait() -> Result<()> {
    let (store, d) = probed().await?;
    let (bound, plain) = (grant(), grant());
    d.issue(&plain).await?;
    let paused = store.pause(&format!("put personal-id:{}", bound.id));
    let issue = start(&d, &bound, |d, g| async move { d.issue_bound(&g).await });
    // The writer has read the tenure and holds the gate for the first write.
    paused.reached.await?;
    let change = start(
        &d,
        &bound,
        |d, _| async move { d.seat_chair("worker").await },
    );
    let revoke = start(&d, &plain, |d, g| async move { d.revoke(&g).await });
    waits(&change).await;
    waits(&revoke).await;
    waits(&issue).await;
    paused.release.send(()).unwrap();
    // A writer waiting on a held gate would answer 503 after its call timeout.
    issue.await??;
    change.await??;
    revoke.await??;
    // The issue was first, so the change of Chair ended the grant for good.
    assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
    d.seat_chair("lead").await?;
    assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
    assert_eq!(refused(d.issue_bound(&bound).await), 403);
    assert_eq!(refused(d.dispatch(&plain, 0).await), 403);
    d.close().await
}

/// The refusal of the committee writer. The caller's own check of the Chair
/// answers "grant requires the current Chair" instead.
const UNAPPOINTED: &str = "a tenure-bound grant requires its Chair to hold an explicit appointment";

/// The chair event is inside the writer and not yet durable when the bound
/// issue arrives behind it, its caller's checks passed. The writer refuses
/// the issue and reserves nothing.
#[tokio::test]
async fn a_bound_issue_behind_a_chair_change_in_flight_is_refused() -> Result<()> {
    let (store, d) = probed().await?;
    let bound = grant();
    // The caller's access check is a request to the writer. It goes first.
    let mut issue = Box::pin(d.issue_bound(&bound));
    assert!(futures::poll!(&mut issue).is_pending());
    let paused = store.pause("append chair");
    let change = start(
        &d,
        &bound,
        |d, _| async move { d.seat_chair("worker").await },
    );
    // The writer answered the access check and is inside the chair change.
    paused.reached.await?;
    // The caller reads the Chair from the log, still the old one, and sends
    // the issue to the writer, behind the change.
    assert!(futures::poll!(&mut issue).is_pending());
    paused.release.send(()).unwrap();
    change.await??;
    // Only the writer gives this reason, so the issue did reach it.
    let err = issue.await.unwrap_err();
    assert_eq!((err.status(), err.message()), (403, UNAPPOINTED));
    assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
    // The ID is still unused: issued under the returned Chair, it is bound
    // to that tenure and works.
    d.seat_chair("lead").await?;
    d.issue_bound(&bound).await?;
    assert!(d.live(d.dispatch(&bound, 0).await?.seq).await?);
    d.close().await
}

/// A root has passed admission and is being written when the revocation and
/// the chair change arrive. Both wait for it, and each then ends the root.
#[tokio::test]
async fn a_root_in_flight_commits_before_a_revocation_or_a_chair_change() -> Result<()> {
    for by_chair in [false, true] {
        let (store, d) = probed().await?;
        let bound = grant();
        d.issue_bound(&bound).await?;
        let paused = store.pause("append root");
        let write = start(&d, &bound, |d, g| async move { d.dispatch(&g, 0).await });
        paused.reached.await?;
        let end = start(&d, &bound, |d, g| async move {
            if by_chair {
                d.seat_chair("worker").await
            } else {
                d.revoke(&g).await
            }
        });
        waits(&end).await;
        paused.release.send(()).unwrap();
        let root = write.await??;
        end.await??;
        assert!(!d.live(root.seq).await?);
        if by_chair {
            d.seat_chair("lead").await?;
            assert!(!d.live(root.seq).await?);
        }
        assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
        assert_eq!(refused(d.dispatch(&bound, 1).await), 403);
        assert_eq!(refused(d.delegate(root.seq).await), 403);
        d.close().await?;
    }
    Ok(())
}

/// The revocation or the chair change is durable first. A root that arrives
/// behind it is refused and leaves no event.
#[tokio::test]
async fn a_root_behind_a_revocation_or_a_chair_change_is_refused() -> Result<()> {
    for by_chair in [false, true] {
        let (store, d) = probed().await?;
        let bound = grant();
        d.issue_bound(&bound).await?;
        let label = if by_chair {
            "append chair".to_string()
        } else {
            format!("put personal-grants:{}", bound.secretary)
        };
        let paused = store.pause(&label);
        let end = start(&d, &bound, |d, g| async move {
            if by_chair {
                d.seat_chair("worker").await
            } else {
                d.revoke(&g).await
            }
        });
        paused.reached.await?;
        let write = start(&d, &bound, |d, g| async move { d.dispatch(&g, 0).await });
        waits(&write).await;
        paused.release.send(()).unwrap();
        end.await??;
        assert_eq!(refused(write.await?), 403);
        if by_chair {
            d.seat_chair("lead").await?;
        }
        assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
        d.close().await?;
    }
    Ok(())
}

/// The ID is reserved with its tenure and the terms are never stored. The ID
/// stays inert for both kinds of issue, across a new engine on the same log.
#[tokio::test]
async fn an_interrupted_bound_issue_reserves_an_inert_id() -> Result<()> {
    let (store, d) = probed().await?;
    let bound = grant();
    store.fail(
        &format!("put personal-grants:{}", bound.secretary),
        Fault::Before,
    );
    assert_eq!(refused(d.issue_bound(&bound).await), 500);
    let mut d = d;
    for _ in 0..2 {
        assert_eq!(refused(d.issue_bound(&bound).await), 400);
        assert_eq!(refused(d.issue(&bound).await), 400);
        assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
        // As in 0.4.0, revoking a reserved ID without terms changes nothing.
        d.revoke(&bound).await?;
        d.close().await?;
        d = Desk::open(store.clone()).await?;
    }
    let fresh = grant();
    d.issue_bound(&fresh).await?;
    assert!(d.live(d.dispatch(&fresh, 0).await?.seq).await?);
    d.close().await
}

/// The grant is stored and only the reply is lost. A retry in the same tenure
/// confirms it. A retry after the Chair left and returned finds the first
/// tenure and does not bind a new one.
#[tokio::test]
async fn a_retry_after_a_lost_reply_keeps_the_first_tenure() -> Result<()> {
    for returned in [false, true] {
        let (store, d) = probed().await?;
        let bound = grant();
        store.fail(
            &format!("put personal-grants:{}", bound.secretary),
            Fault::After,
        );
        assert_eq!(refused(d.issue_bound(&bound).await), 500);
        if returned {
            d.seat_chair("worker").await?;
            d.seat_chair("lead").await?;
            assert_eq!(refused(d.issue_bound(&bound).await), 403);
            assert_eq!(refused(d.dispatch(&bound, 0).await), 403);
        } else {
            d.issue_bound(&bound).await?;
            assert!(d.live(d.dispatch(&bound, 0).await?.seq).await?);
        }
        d.close().await?;
    }
    Ok(())
}

/// A bound grant needs an explicit appointment. A Chair found by fallback can
/// differ between the writer and the log, and then every path refuses.
#[tokio::test]
async fn a_bound_grant_requires_an_explicitly_appointed_chair() -> Result<()> {
    let store = Probe::new(Arc::new(MemoryStore::new()));
    let d = Desk::open(store.clone()).await?;
    // The first agent's first event is durable, but its writer never sees it.
    store.fail("append other", Fault::After);
    assert_eq!(refused(d.note("lead", |note| note).await), 500);
    d.note("worker", |note| note).await?;
    for agent in AGENTS {
        d.beat(agent, false).await?;
    }
    d.appoint().await?;
    // The log reads `lead`, the first agent. The writer folded only `worker`.
    assert_eq!(
        d.chair().await?,
        (Some(name("lead")), Some(ChairSource::FirstAgent))
    );
    let by_writer = SecretaryGrant {
        chair: name("worker"),
        ..grant()
    };
    for g in [&grant(), &by_writer] {
        assert_eq!(refused(d.issue_bound(g).await), 403);
        assert_eq!(refused(d.dispatch(g, 0).await), 403);
    }
    // A default grant is issued from the log's reading, as in 0.4.0, and the
    // writer still admits nothing for a Chair it does not see.
    let plain = grant();
    d.issue(&plain).await?;
    assert_eq!(refused(d.dispatch(&plain, 0).await), 403);
    assert_eq!(refused(d.issue(&by_writer).await), 403);

    // A new engine agrees with the log. The fallback Chair still cannot
    // carry a bound grant, and an explicit appointment can.
    d.close().await?;
    let d = Desk::open(store.clone()).await?;
    let bound = grant();
    assert_eq!(refused(d.issue_bound(&bound).await), 403);
    assert!(d.live(d.dispatch(&plain, 0).await?.seq).await?);
    d.seat_chair("lead").await?;
    d.issue_bound(&bound).await?;
    assert!(d.live(d.dispatch(&bound, 0).await?.seq).await?);
    d.close().await
}

const LAB: &str = "SINS_TENURE_STORES";
const STORES: [(&str, bool); 2] = [("same", false), ("returned", true)];

fn lab_url(dir: &std::path::Path, store: &str) -> String {
    format!("sqlite:{}", dir.join(format!("{store}.db")).display())
}

/// Two SQLite logs for `verification/tenure/downgrade.sh`, which gives them
/// to 0.4.0: one inside the tenure of its bound grant, one after the Chair
/// left and returned. Each also holds a default grant. Without the variable
/// the logs are temporary and only this version reads them.
#[tokio::test]
async fn stores_for_the_downgrade_lab() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let kept = std::env::var_os(LAB).map(std::path::PathBuf::from);
    let dir = kept.as_deref().unwrap_or(temp.path());
    let mut record = serde_json::Map::new();
    for (store, returned) in STORES {
        let d = Desk::open(sins::storage::connect(&lab_url(dir, store)).await?).await?;
        d.prepare().await?;
        let (bound, plain) = (grant(), grant());
        d.issue_bound(&bound).await?;
        d.issue(&plain).await?;
        let root = d.dispatch(&bound, 0).await?;
        let child = d.delegate(root.seq).await?;
        let plain_root = d.dispatch(&plain, 0).await?;
        if returned {
            d.seat_chair("worker").await?;
            d.seat_chair("lead").await?;
        }
        for seq in [root.seq, child.seq, plain_root.seq] {
            assert_eq!(d.live(seq).await?, !returned);
        }
        d.close().await?;
        let entry = serde_json::json!({
            "bound": bound, "plain": plain,
            "root": root.seq, "child": child.seq, "plain_root": plain_root.seq,
        });
        record.insert(store.into(), entry);
    }
    std::fs::write(dir.join("grants.json"), serde_json::to_vec(&record)?)?;
    Ok(())
}

/// After 0.4.0 has used the logs above, this version reads each bound grant
/// as it left it: usable inside its tenure, ended after the Chair returned.
#[tokio::test]
#[ignore = "run by verification/tenure/downgrade.sh after 0.4.0 has used the stores"]
async fn bound_grants_outlast_a_downgrade_and_an_upgrade() -> Result<()> {
    let dir = std::path::PathBuf::from(std::env::var_os(LAB).ok_or("set SINS_TENURE_STORES")?);
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("grants.json"))?)?;
    for (store, returned) in STORES {
        let d = Desk::open(sins::storage::connect(&lab_url(&dir, store)).await?).await?;
        let entry = &record[store];
        let bound: SecretaryGrant = serde_json::from_value(entry["bound"].clone())?;
        let root: Seq = serde_json::from_value(entry["root"].clone())?;
        let child: Seq = serde_json::from_value(entry["child"].clone())?;
        if returned {
            for seq in [root, child] {
                assert!(!d.live(seq).await?);
            }
            for slot in 0..2 {
                assert_eq!(refused(d.dispatch(&bound, slot).await), 403);
            }
            assert_eq!(refused(d.issue_bound(&bound).await), 403);
        } else {
            for seq in [root, child] {
                assert!(d.live(seq).await?);
            }
            d.issue_bound(&bound).await?;
            assert_eq!(d.dispatch(&bound, 0).await?.seq, root);
            assert!(d.live(d.dispatch(&bound, 1).await?.seq).await?);
            assert!(d.live(d.delegate(root).await?.seq).await?);
        }
        d.revoke(&bound).await?;
        assert_eq!(refused(d.dispatch(&bound, 2).await), 403);
        d.close().await?;
    }
    Ok(())
}

/// The caller of a bound issue goes away while the issue waits in the
/// writer's mailbox. The writer drops it, as a cancelled `issue_grant` does
/// nothing: no listing shows the grant, then or later, and its ID stays unused.
#[tokio::test]
async fn a_bound_issue_whose_caller_left_while_queued_never_lands() -> Result<()> {
    use sins::engine::host::ops::secretary_work::list_grants;

    for reappoint in [false, true] {
        let (store, d) = probed().await?;
        let g = grant();
        // As above: the issue passes its checks and waits behind a paused
        // appointment of the same Chair, which would not end its tenure.
        let mut issue = Box::pin(d.issue_bound(&g));
        assert!(futures::poll!(&mut issue).is_pending());
        let paused = store.pause("append chair");
        let change = start(&d, &g, |d, _| async move { d.seat_chair("lead").await });
        paused.reached.await?;
        assert!(futures::poll!(&mut issue).is_pending());
        drop(issue);
        let ctx = &d.0.requests;
        let absent = async || -> Result<()> {
            assert!(list_grants(ctx, &d.person()).await?.is_empty());
            let err = d.revoke(&g).await.unwrap_err();
            assert_eq!(
                (err.status(), err.message()),
                (400, "unknown personal grant")
            );
            Ok(())
        };
        absent().await?;
        if reappoint {
            let dismissed = SetSecretarySession {
                senator: g.secretary.clone(),
                appointed: false,
            };
            put_session(ctx.clone(), d.person(), Ok("alice".into()), Ok(dismissed)).await?;
            d.appoint().await?;
        }
        paused.release.send(()).unwrap();
        change.await??;
        // This read asks the writer, so the writer has taken the issue.
        d.chair().await?;
        absent().await?;
        assert_eq!(refused(d.dispatch(&g, 0).await), 403);
        // Nothing was reserved: the same ID and terms can still be issued.
        d.issue_bound(&g).await?;
        assert_eq!(
            list_grants(ctx, &d.person()).await?,
            std::slice::from_ref(&g)
        );
        assert!(d.live(d.dispatch(&g, 0).await?.seq).await?);
        d.close().await?;
    }
    Ok(())
}

/// The window that remains: the caller goes away after the writer began to
/// store the grant. The writer finishes under the gate, as `issue_grant`
/// does, and a listing waits for it, so the listing shows the grant.
#[tokio::test]
async fn a_bound_issue_whose_caller_left_during_the_write_is_stored() -> Result<()> {
    use sins::engine::host::ops::secretary_work::list_grants;

    let (store, d) = probed().await?;
    let g = grant();
    let paused = store.pause(&format!("put personal-id:{}", g.id));
    let issue = start(&d, &g, |d, g| async move { d.issue_bound(&g).await });
    // The writer holds the gate and is at its first write.
    paused.reached.await?;
    issue.abort();
    assert!(issue.await.unwrap_err().is_cancelled());
    let (ctx, person) = (&d.0.requests, d.person());
    let mut listing = Box::pin(list_grants(ctx, &person));
    assert!(futures::poll!(&mut listing).is_pending());
    paused.release.send(()).unwrap();
    assert_eq!(listing.await?, std::slice::from_ref(&g));
    assert!(d.live(d.dispatch(&g, 0).await?.seq).await?);
    d.issue_bound(&g).await?;
    d.close().await
}

/// Lose an appointment reply with another caller already waiting in the
/// mailbox. The old writer must not serve the caller using its old fold.
#[tokio::test]
async fn review_queued_read_is_unavailable_then_sees_the_new_chair() -> Result<()> {
    let inner = Probe::new(Arc::new(MemoryStore::new()));
    let outer = Probe::new(inner.clone());
    let d = Desk::open(outer.clone()).await?;
    d.prepare().await?;
    let g = grant();
    d.issue_bound(&g).await?;
    let root = d.dispatch(&g, 0).await?;
    assert!(d.live(root.seq).await?);
    outer.fail("append chair", Fault::After);
    let paused = inner.pause("append chair");
    let change = start(&d, &g, |d, _| async move { d.seat_chair("worker").await });
    paused.reached.await?;
    let mut read = Box::pin(d.live(root.seq));
    assert!(futures::poll!(&mut read).is_pending());
    paused.release.send(()).unwrap();
    assert_eq!(refused(change.await?), 500);
    assert_eq!(refused(read.await), 503);
    assert_eq!(
        d.chair().await?,
        (Some(name("worker")), Some(ChairSource::Set))
    );
    assert!(!d.live(root.seq).await?);
    d.seat_chair("lead").await?;
    assert_eq!(refused(d.dispatch(&g, 1).await), 403);
    d.close().await
}
