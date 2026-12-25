#![cfg(feature = "assembly")]
//! The work of one call does not grow with committees, agents or finished
//! threads it does not return. Synthetic identities; in-memory stores.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::Arc,
    time::Duration,
};

use serde_json::json;
use sins::{
    Address, Administration, CommitteeId, EventId, Kind, Locator, Name, NewEvent, People,
    Principal, RosterConfig, SeatedAgent, SenatorName, Seq, StatusPayload, StatusState, TaskBoard,
    ThreadSummary,
    api::{ResolveQuery, Resolved, SetCommitteeArchive, SetCommitteeVisibility, ThreadsQuery},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{
            AppendEvent, DocketRole, Procedure, ReadDocket, ReadThreads, ResolveName, SetArchive,
            SetVisibility,
        },
    },
    meta,
    storage::{LogStore, MemoryStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static FREED: Cell<usize> = const { Cell::new(0) };
}

/// Counts what each thread allocates and frees. A test's runtime and its
/// server run on the test's own thread, so other tests do not show.
struct Counting;

#[allow(unsafe_code)]
// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.with(|n| n.set(n.get() + layout.size()));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        FREED.with(|n| n.set(n.get() + layout.size()));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}

fn senator(name: &str) -> Address {
    Address::senator(&name.parse::<SenatorName>().unwrap())
}

fn event(committee: &str, from: &str, kind: Kind) -> NewEvent {
    NewEvent::new(at(committee), kind, senator(from), "build it")
}

async fn note(store: &dyn LogStore, committee: &str) -> Result {
    store.append(event(committee, "lead", Kind::Note)).await?;
    Ok(())
}

async fn request(store: &dyn LogStore, committee: &str) -> Result<Seq> {
    let request = event(committee, "lead", Kind::Request).to(senator("worker"));
    Ok(store.append(request).await?.event.seq)
}

async fn finished(store: &dyn LogStore, committee: &str, threads: usize) -> Result {
    for _ in 0..threads {
        let root = request(store, committee).await?;
        let answer = event(committee, "worker", Kind::Answer).to(senator("lead"));
        store.append(answer.in_thread(root)).await?;
        let archived = json!(StatusPayload::new(StatusState::Archived));
        let status = event(committee, "lead", Kind::Status).in_thread(root);
        store
            .append(status.with_meta(meta::STATUS, archived))
            .await?;
    }
    Ok(())
}

/// A request on `from`, and the Speaker's record that it was delivered as
/// `root` of `to`.
async fn delivered(store: &dyn LogStore, from: &str, to: &str, root: Seq) -> Result<Seq> {
    let sent = request(store, from).await?;
    let outcome = json!({"kind": "delivered", "committee": to, "seq": root});
    let record = NewEvent::new(at(from), Kind::Note, Address::Speaker, "delivered");
    let record = record
        .in_thread(sent)
        .with_meta(meta::DESK_OUTCOME, outcome);
    store.append(record).await?;
    Ok(sent)
}

struct Senate(host::Hosted<(), ()>);

impl Senate {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        Self::with(store, 0).await
    }

    /// With `more` agents that do nothing.
    async fn with(store: Arc<dyn LogStore>, more: usize) -> Result<Self> {
        let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
            agents: ["lead", "worker", "idle"]
                .map(str::to_owned)
                .into_iter()
                .chain((0..more).map(|i| format!("agent-{i}")))
                .map(|agent| SeatedAgent::new(agent.parse().unwrap(), alice.clone()))
                .collect(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(alice.clone(), "alice-token");
        let mut config = ServerConfig::new(roster, vec![token]);
        config.owners = vec![alice.clone()];
        config.watchdog.check_interval_secs = 1;
        let (hosted, _) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(alice.clone()),
            [alice, bob].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self(hosted))
    }

    async fn call_as<P: Procedure>(
        &self,
        who: &str,
        caller: Option<&str>,
        procedure: P,
    ) -> std::result::Result<P::Output, ApiFailure> {
        let context = &self.0.requests;
        let who = self.0.managed[&Name::new(who).unwrap()].identify(context)?;
        let caller = caller.map(at);
        Box::pin(invoke(context, &who, caller.as_ref(), procedure)).await
    }

    async fn call<P: Procedure>(&self, procedure: P) -> std::result::Result<P::Output, ApiFailure> {
        self.call_as("alice", None, procedure).await
    }

    async fn resolve(&self, name: &str, committee: Option<&str>) -> Result<Resolved> {
        let query = ResolveQuery {
            name: name.parse::<Locator>()?,
            committee: committee.map(at),
        };
        Ok(self.call(ResolveName(query)).await?)
    }

    async fn threads(&self, who: &str, caller: Option<&str>) -> Result<Vec<ThreadSummary>> {
        let mut both = Vec::new();
        for discussions in [false, true] {
            let query = json!({"include_discussions": discussions, "include_archived": true});
            let read = ReadThreads(at("ios"), serde_json::from_value(query)?);
            both.extend(self.call_as(who, caller, read).await?.threads);
        }
        Ok(both)
    }

    /// The other committees whose threads show as links, on either listing.
    async fn links(&self, who: &str, caller: Option<&str>) -> Result<Vec<String>> {
        let threads = self.threads(who, caller).await?;
        let (tasks, all) = threads.split_at(threads.len() / 2);
        let of = |threads: &[ThreadSummary]| {
            let links = threads.iter().filter_map(|t| t.linked_downstream.as_ref());
            let mut links: Vec<_> = links.map(|l| l.committee.to_string()).collect();
            links.sort();
            links
        };
        assert_eq!(of(tasks), of(all));
        Ok(of(tasks))
    }

    async fn set_private(&self, committee: &str, members: Option<Vec<&str>>) -> Result {
        let change = SetCommitteeVisibility {
            private: members.is_some(),
            members: members.map(|m| m.into_iter().map(|m| Name::new(m).unwrap()).collect()),
            id: EventId::new(),
        };
        self.call(SetVisibility(at(committee), change)).await?;
        Ok(())
    }

    /// The least that one of a few identical calls allocates here.
    async fn cost<P: Procedure>(&self, procedure: impl Fn() -> P) -> Result<usize> {
        let mut least = usize::MAX;
        for _ in 0..5 {
            let before = ALLOCATED.get();
            self.call(procedure()).await?;
            least = least.min(ALLOCATED.get() - before);
        }
        Ok(least)
    }

    async fn stop(self) -> Result {
        Ok(self.0.runtime.shutdown().await?)
    }
}

/// Fails unless the second of two costs is about the first.
fn assert_level(what: &str, [small, large]: [usize; 2]) {
    assert!(
        large < small + small / 2,
        "{what}: {small} bytes became {large}"
    );
}

#[tokio::test]
async fn naming_or_listing_does_not_ask_every_committee() -> Result {
    let mut costs = Vec::new();
    for others in [2, 400] {
        let store = Arc::new(MemoryStore::new());
        let root = request(&*store, "web").await?;
        delivered(&*store, "ios", "web", root).await?;
        for i in 0..others {
            note(&*store, &format!("other-{i}")).await?;
        }
        let s = Senate::open(store).await?;
        let name = || ResolveQuery {
            name: "web::speaker".parse().unwrap(),
            committee: Some(at("ios")),
        };
        let resolve = s.cost(|| ResolveName(name())).await?;
        let mut threads = Vec::new();
        for discussions in [false, true] {
            let query: ThreadsQuery =
                serde_json::from_value(json!({"include_discussions": discussions}))?;
            threads.push(s.cost(|| ReadThreads(at("ios"), query.clone())).await?);
        }
        assert_eq!(s.links("alice", None).await?, ["web"]);
        costs.push([resolve, threads[0], threads[1]]);
        s.stop().await?;
    }
    for (i, what) in ["resolve", "tasks", "discussions"].into_iter().enumerate() {
        assert_level(what, [costs[0][i], costs[1][i]]);
    }
    Ok(())
}

#[tokio::test]
async fn a_note_does_not_copy_the_agents_of_the_senate() -> Result {
    let mut costs = Vec::new();
    for more in [0, 2000] {
        let s = Senate::with(Arc::new(MemoryStore::new()), more).await?;
        let note = || AppendEvent(event("ios", "lead", Kind::Note));
        costs.push(s.cost(note).await?);
        s.stop().await?;
    }
    assert_level("a note", [costs[0], costs[1]]);
    Ok(())
}

#[tokio::test]
async fn finished_threads_are_not_copied() -> Result {
    let mut costs = Vec::new();
    for threads in [10, 4000] {
        let store = Arc::new(MemoryStore::new());
        finished(&*store, "ios", threads).await?;
        // The watchdog looks again as long as something is not archived.
        let open = request(&*store, "ios").await?;
        let answer = event("ios", "worker", Kind::Answer).in_thread(open);
        store.append(answer).await?;
        let s = Senate::open(store).await?;
        let chair = s.cost(|| ReadDocket(at("ios"), DocketRole::Chair)).await?;
        let desk = s
            .cost(|| ReadDocket(at("ios"), DocketRole::Speaker))
            .await?;
        let inbox: ThreadsQuery = serde_json::from_value(json!({"agent": "idle"}))?;
        let inbox = s.cost(|| ReadThreads(at("ios"), inbox.clone())).await?;
        // Nothing else runs now but a check every second.
        let before = ALLOCATED.get();
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let watchdog = ALLOCATED.get() - before;
        assert!(watchdog > 1_000, "the watchdog did not run");
        // One copy of 4000 threads is over 10 MB.
        assert!(watchdog < 1_000_000, "the watchdog: {watchdog} bytes");
        costs.push([chair, desk, inbox]);
        s.stop().await?;
    }
    let names = ["chair's docket", "desk", "an agent's threads"];
    for (i, what) in names.into_iter().enumerate() {
        assert_level(what, [costs[0][i], costs[1][i]]);
    }
    Ok(())
}

#[tokio::test]
async fn a_finished_thread_takes_little_more_than_its_summary() -> Result {
    const THREADS: usize = 4000;
    let store = MemoryStore::new();
    finished(&store, "ios", THREADS).await?;
    let events = store.read(&at("ios"), Seq(0), THREADS * 3).await?;
    let (allocated, freed) = (ALLOCATED.get(), FREED.get());
    let mut board = TaskBoard::new(People::default());
    for event in &events {
        board.observe(event);
    }
    let live = (ALLOCATED.get() - allocated) - (FREED.get() - freed);
    assert_eq!(board.threads(Some(StatusState::Archived)).len(), THREADS);
    // About 700 bytes of text, obligations and map slots besides. Empty slots
    // for summaries, recipients or addressed people take 400 to 1700 more.
    let (each, most) = (live / THREADS, size_of::<ThreadSummary>() + 900);
    assert!(each < most, "{each} bytes a thread, expected under {most}");
    Ok(())
}

#[tokio::test]
async fn a_name_finds_the_committees_that_take_threads() -> Result {
    let store = Arc::new(MemoryStore::new());
    for committee in ["ios", "web", "closed", "conf-room"] {
        note(&*store, committee).await?;
    }
    let s = Senate::open(store.clone()).await?;
    let archive = |committee, archived| {
        let change = SetCommitteeArchive {
            archived,
            id: EventId::new(),
        };
        s.call(SetArchive(at(committee), change))
    };
    archive("closed", true).await?;

    let here = |found: Resolved, on: &str| match found {
        Resolved::Here { committee, .. } => assert_eq!(committee, at(on)),
        other => panic!("{on}: {other:?}"),
    };
    here(s.resolve("web::speaker", Some("ios")).await?, "web");
    // The writer's own, before its first event, written out or not.
    here(s.resolve("speaker", Some("fresh")).await?, "fresh");
    here(s.resolve("fresh::speaker", Some("fresh")).await?, "fresh");

    let unknown = |found: Resolved| match found {
        Resolved::Unknown { reason } => reason,
        other => panic!("{other:?}"),
    };
    let archived = "the committee closed in /senate is archived and takes no new threads \
                    (its Speaker can unarchive it)";
    // Archived comes first, also for the writer's own committee.
    for (name, from) in [
        ("closed::speaker", "ios"),
        ("closed::speaker", "closed"),
        ("speaker", "closed"),
        ("closed::senator::nobody", "ios"),
    ] {
        assert_eq!(unknown(s.resolve(name, Some(from)).await?), archived);
    }
    // With this Senate named, the answer lists what is close and open.
    let missing = unknown(s.resolve("/senate::wep::speaker", Some("ios")).await?);
    assert_eq!(
        missing,
        "no committee `wep` in /senate; did you mean `web`, `ios`?"
    );
    let missing = unknown(s.resolve("/senate::closet::speaker", Some("ios")).await?);
    assert!(!missing.contains("`closed`"), "{missing}");
    // A conference stream has a log and is no committee.
    for name in ["elsewhere::speaker", "conf-room::speaker"] {
        let found = s.resolve(name, Some("ios")).await?;
        assert!(matches!(found, Resolved::Elsewhere), "{name}: {found:?}");
    }
    archive("closed", false).await?;
    here(s.resolve("closed::speaker", Some("ios")).await?, "closed");
    s.stop().await
}

#[tokio::test]
async fn a_link_shows_only_while_its_reader_may_read_the_other_committee() -> Result {
    let store = Arc::new(MemoryStore::new());
    for to in ["web", "ops", "conf-room"] {
        let root = request(&*store, to).await?;
        delivered(&*store, "ios", to, root).await?;
    }
    // Delivered here, to a thread that is not there, and to nowhere.
    let own = request(&*store, "ios").await?;
    delivered(&*store, "ios", "ios", own).await?;
    delivered(&*store, "ios", "web", Seq(99)).await?;
    delivered(&*store, "ios", "nowhere", Seq(1)).await?;
    let s = Senate::open(store).await?;
    let all = ["ios", "ops", "web"];
    assert_eq!(s.links("alice", Some("ios")).await?, all);
    assert_eq!(s.links("bob", None).await?, all);

    s.set_private("web", Some(vec!["alice"])).await?;
    assert_eq!(s.links("alice", None).await?, all);
    // Not for a session seated elsewhere, nor for who is not a member.
    assert_eq!(s.links("alice", Some("ios")).await?, ["ios", "ops"]);
    assert_eq!(s.links("bob", None).await?, ["ios", "ops"]);

    s.set_private("web", None).await?;
    assert_eq!(s.links("bob", None).await?, all);
    // The link follows the other thread.
    let web = |threads: Vec<ThreadSummary>| {
        let linked = threads.into_iter().filter_map(|t| t.linked_downstream);
        linked
            .filter(|l| l.committee == at("web"))
            .collect::<Vec<_>>()
    };
    let before = web(s.threads("alice", None).await?);
    let answer = event("web", "worker", Kind::Answer).in_thread(Seq(1));
    s.call(AppendEvent(answer)).await?;
    let after = web(s.threads("alice", None).await?);
    assert_eq!((before.len(), after.len()), (2, 2));
    assert_ne!(before[0], after[0]);
    s.stop().await
}
