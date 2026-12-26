//! What a peer is told about a task that is stored, when the receiver fails
//! before it can say so, and how a host tells a stopped Senate from a log that
//! does not answer.
#![cfg(all(feature = "rpc", feature = "log"))]
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sins::{
    Appended, CommitteeArchive, Kernel, MirrorRef, Name, Principal, RosterConfig, SeatedAgent, Seq,
    api::{Heartbeat, code},
    engine::{ServerConfig, ServiceSpeakerPolicy, TokenConfig},
    prelude::*,
    procedure::PutChair,
    roster::PrincipalKind,
    rpc::{Dispatcher, Route, TASK_EXCHANGE},
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, ReceiptSupport},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};
use tokio::sync::Notify;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Stored<T> = std::result::Result<T, LogError>;

/// A SQLite log at an unlucky moment.
struct Unlucky(Arc<dyn LogStore>, Moment);

enum Moment {
    /// It closes as soon as it has stored a task, as it can when the host
    /// stops the receiver while a request is under way.
    Closing,
    /// The first look for a task comes just before a twin request stores it.
    Early(AtomicBool),
    /// Once this is set, the next answer to where a log ends, or the next read
    /// of one, comes late: it is announced and then waits.
    Late(Arc<(AtomicBool, Notify, Notify)>),
}

impl Unlucky {
    async fn wait_if_late(&self) {
        if let Moment::Late(late) = &self.1
            && late.0.swap(false, SeqCst)
        {
            late.1.notify_one();
            late.2.notified().await;
        }
    }
}

#[async_trait]
impl LogStore for Unlucky {
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let stored = self.0.append_bound(event, bindings).await?;
        if matches!(self.1, Moment::Closing) {
            self.0.close().await?;
        }
        Ok(stored)
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        if let Moment::Early(early) = &self.1
            && key.starts_with("append-receipt:rpc:")
            && early.swap(false, SeqCst)
        {
            return Ok(None);
        }
        self.0.registry_value(key).await
    }
    fn supports_organization_id(&self) -> bool {
        self.0.supports_organization_id()
    }
    fn receipt_support(&self) -> ReceiptSupport {
        self.0.receipt_support()
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.0.append(event).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        self.0.put_registry(key, value).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.0.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.0.bind_registry(entries).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.0.registry(prefix).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.wait_if_late().await;
        self.0.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.0.get(c, seq).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        let head = self.0.head(c).await;
        self.wait_if_late().await;
        head
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.0.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, name: &str) -> Stored<Option<Seq>> {
        self.0.cursor(c, o, name).await
    }
    async fn set_cursor(
        &self,
        c: &CommitteeId,
        o: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Stored<()> {
        self.0.set_cursor(c, o, name, seq).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.0.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.0.thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.0.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.0.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.0.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(
        &self,
        c: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Stored<Vec<MirrorRef>> {
        self.0.mirrors_of_seq(c, seq, platform).await
    }
    async fn mirror_of_message(&self, platform: &str, id: &str) -> Stored<Option<MirrorRef>> {
        self.0.mirror_of_message(platform, id).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.0.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.0.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.0.last_heartbeat(c, agent).await
    }
}

async fn open(file: &Path) -> Result<Arc<dyn LogStore>> {
    Ok(storage::connect(&format!("sqlite:{}", file.display())).await?)
}

/// The service `ci` is Speaker and may send tasks to its agent `lead`, which
/// also works its desk.
async fn start(store: Arc<dyn LogStore>) -> Result<Kernel> {
    let ci = Name::new("ci")?;
    let roster = RosterConfig {
        speaker: Some("senator::ci".parse()?),
        principals: vec![Principal::of_kind(ci.clone(), PrincipalKind::Service)],
        agents: vec![SeatedAgent::new("lead".parse()?, ci.clone())],
        secretaries: [("ci".parse()?, vec!["lead".parse()?])].into(),
        ..Default::default()
    };
    let tokens = vec![TokenConfig::with_token(ci.clone(), "ci-token")];
    let policy = ServiceSpeakerPolicy::new(ci, [("ios".parse()?, "lead".parse()?)]);
    Ok(Kernel::builder(ServerConfig::new(roster, tokens), store)
        .service_speaker(policy)
        .start_embedded()
        .await?)
}

async fn call(kernel: &Kernel, method: &str, params: Value) -> Result<Value> {
    dispatch(
        &Dispatcher::new(kernel.client(), "receiver"),
        method,
        params,
    )
    .await
}

async fn dispatch(rpc: &Dispatcher, method: &str, mut params: Value) -> Result<Value> {
    let route = Route {
        peer: "caller".into(),
        destination: "review".into(),
        committee: "ios".parse()?,
        agent: "lead".parse()?,
    };
    params["profile"] = TASK_EXCHANGE.into();
    params["request_id"] = "a".into();
    let call = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
    let reply = rpc
        .dispatch(
            &Credentials::bearer("ci-token"),
            &route,
            call.to_string().as_bytes(),
        )
        .await
        .ok_or("no reply")?;
    Ok(serde_json::from_slice(&reply)?)
}

/// The receiver cannot confirm the task, so it must not say that it refused
/// it: a sender would drop work that is going to be done.
async fn a_stored_task_is_not_refused(summoned: bool) -> Result {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("exchange.db");
    let store = open(&file).await?;
    if summoned {
        // Then the append itself has more to write after the task.
        let aliases = json!({"office": {"secretary": "lead"}});
        store
            .put_registry("committee-aliases", Some(aliases))
            .await?;
    }
    let epoch = store.epoch().await?;
    let kernel = start(Arc::new(Unlucky(store, Moment::Closing))).await?;
    kernel
        .client()
        .join_as_chair(&Credentials::bearer("ci-token"), "ios", "lead")
        .await?;
    let task = json!({"epoch": epoch, "destination": "review", "text": "Review"});
    let reply = call(&kernel, "task.submit", task).await?;
    assert_eq!(reply["error"]["code"], -32005, "{reply}");
    // Nor can it say now whether it has the task.
    let id = json!({"epoch": epoch});
    let reply = call(&kernel, "task.resolve", id.clone()).await?;
    assert_eq!(reply["error"]["code"], -32005, "{reply}");
    // Its log is closed, so it cannot stop in good order either.
    let _ = kernel.adjourn().await;

    let kernel = start(open(&file).await?).await?;
    let reply = call(&kernel, "task.resolve", id).await?;
    assert_eq!(reply["result"]["status"], "accepted", "{reply}");
    kernel.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn a_stored_task_is_not_refused_when_the_receiver_stops() -> Result {
    a_stored_task_is_not_refused(false).await
}

#[tokio::test]
async fn a_stored_task_is_not_refused_when_the_receiver_stops_before_it_tells_the_chair() -> Result
{
    a_stored_task_is_not_refused(true).await
}

/// Two equal requests race. One is accepted, then the committee is archived,
/// so the other is refused. Both ask about the same task, and it is stored.
#[tokio::test]
async fn a_request_refused_after_its_twin_was_accepted_gets_the_same_ticket() -> Result {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("exchange.db");
    let store = open(&file).await?;
    let task = json!({"epoch": store.epoch().await?, "destination": "review", "text": "Review"});
    let kernel = start(store).await?;
    kernel
        .client()
        .join_as_chair(&Credentials::bearer("ci-token"), "ios", "lead")
        .await?;
    let accepted = call(&kernel, "task.submit", task.clone()).await?;
    assert_eq!(accepted["result"]["status"], "accepted", "{accepted}");
    kernel.adjourn().await?;

    let store = open(&file).await?;
    let archive = CommitteeArchive {
        archived: true,
        by: Name::new("alice")?,
    };
    store
        .append(archive.event("ios".parse()?, EventId::new(), String::new()))
        .await?;
    let store = Unlucky(store, Moment::Early(true.into()));
    let kernel = start(Arc::new(store)).await?;
    assert_eq!(call(&kernel, "task.submit", task).await?, accepted);
    kernel.adjourn().await?;
    Ok(())
}

/// A stopped Senate stays stopped, so its host need not try again. A peer
/// cannot know that: what it sent may be stored, and the next Senate has it.
#[tokio::test]
async fn a_stop_has_its_own_code_and_settles_nothing_for_a_peer() -> Result {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("exchange.db");
    let ci = Credentials::bearer("ci-token");
    let store = open(&file).await?;
    let epoch = store.epoch().await?;
    let kernel = start(store).await?;
    let client = kernel.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let task = json!({"epoch": epoch, "destination": "review", "text": "Review"});
    let accepted = call(&kernel, "task.submit", task.clone()).await?;
    assert_eq!(accepted["result"]["status"], "accepted", "{accepted}");

    let rpc = Dispatcher::new(client.clone(), "receiver");
    kernel.adjourn().await?;

    let read = client.events(&ci, &"ios".parse()?, Default::default());
    let stopped = read.await.unwrap_err();
    assert_eq!((stopped.status(), stopped.code()), (503, code::STOPPED));
    for (method, params) in [
        ("task.submit", task),
        ("task.resolve", json!({"epoch": epoch})),
    ] {
        let reply = dispatch(&rpc, method, params).await?;
        assert_eq!(reply["error"]["code"], -32005, "{method}: {reply}");
    }

    let kernel = start(open(&file).await?).await?;
    let reply = call(&kernel, "task.resolve", json!({"epoch": epoch})).await?;
    assert_eq!(reply["result"], accepted["result"]);
    kernel.adjourn().await?;
    Ok(())
}

/// A call that is under way when the Senate stops learns the same, whether it
/// needs a committee's writer next or the log.
#[tokio::test]
async fn a_call_overtaken_by_the_stop_is_told_that_it_stopped() -> Result {
    let dir = tempfile::tempdir()?;
    for reads in [false, true] {
        let late = Arc::new((AtomicBool::new(false), Notify::new(), Notify::new()));
        let store = open(&dir.path().join("late.db")).await?;
        let kernel = start(Arc::new(Unlucky(store.clone(), Moment::Late(late.clone())))).await?;
        let client = kernel.client();
        let ci = Credentials::bearer("ci-token");
        client.join_as_chair(&ci, "ios", "lead").await?;
        late.0.store(true, SeqCst);
        let ios: CommitteeId = "ios".parse()?;
        let put = PutChair {
            committee: "web".parse()?,
            senator: "lead".parse()?,
            acted_by: None,
        };
        let call = tokio::spawn(async move {
            if reads {
                client.events(&ci, &ios, Default::default()).await.err()
            } else {
                client.invoke(&ci, put).await.err()
            }
        });
        late.1.notified().await;
        kernel.adjourn().await?;
        store.close().await?;
        late.2.notify_one();
        let stopped = call.await?.unwrap();
        let told = (stopped.status(), stopped.code());
        assert_eq!(told, (503, code::STOPPED), "reads={reads}: {stopped}");
    }
    Ok(())
}
