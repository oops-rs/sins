#![cfg(feature = "log")]

//! One conformance suite, run against every [`LogStore`].

// The suite's case functions are shared by two `#[tokio::test]` wrappers, so
// clippy does not see them as test code.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use sins::api::Heartbeat;
use sins::hub::{matches_terms, search_terms};
use sins::storage::{CursorOwner, LogError, LogStore, MemoryStore, SqliteStore};
use sins::{
    Address, CommitteeId, Event, Kind, Mirror, MirrorRef, NewEvent, Refs, SenatorName, Seq, Source,
};

struct Harness {
    store: Arc<dyn LogStore>,
    /// Keeps the SQLite file alive for the test's length.
    _dir: Option<tempfile::TempDir>,
}

impl Harness {
    fn memory() -> Self {
        Self {
            store: Arc::new(MemoryStore::new()),
            _dir: None,
        }
    }

    async fn sqlite() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(dir.path().join("senate.db"))
            .await
            .unwrap();
        Self {
            store: Arc::new(store),
            _dir: Some(dir),
        }
    }
}

fn committee(name: &str) -> CommitteeId {
    CommitteeId::new(name).unwrap()
}

fn path(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn chat(f: &CommitteeId, body: &str) -> NewEvent {
    NewEvent::new(f.clone(), Kind::Chat, Address::Senator(path("alice")), body)
}

fn seqs(events: &[Event]) -> Vec<u64> {
    events.iter().map(|e| e.seq.0).collect()
}

fn bodies(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.body.as_str()).collect()
}

async fn appends_assign_gapless_seq_per_committee(store: Arc<dyn LogStore>) {
    let a = committee("refund-v2");
    let b = committee("search");
    assert_eq!(store.head(&a).await.unwrap(), Seq::ZERO);
    for n in 1..=3 {
        let new = chat(&a, &format!("a{n}"));
        let appended = store.append(new.clone()).await.unwrap();
        assert!(!appended.duplicate);
        assert_eq!(appended.event.seq, Seq(n));
        assert_eq!(
            appended.event,
            new.into_event(Seq(n), appended.event.ts),
            "the stored event is the new event plus seq and ts"
        );
    }
    for n in 1..=2 {
        let appended = store.append(chat(&b, "b")).await.unwrap();
        assert_eq!(appended.event.seq, Seq(n));
    }
    assert_eq!(store.head(&a).await.unwrap(), Seq(3));
    assert_eq!(store.head(&b).await.unwrap(), Seq(2));
    let events = store.read(&a, Seq::ZERO, 100).await.unwrap();
    assert!(events.windows(2).all(|w| w[0].ts <= w[1].ts));
}

async fn append_is_idempotent_on_committee_and_id(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let first = store.append(chat(&f, "original")).await.unwrap();
    let mut retry = chat(&f, "edited on retry").with_id(first.event.id.clone());
    retry.kind = Kind::Note;
    let again = store.append(retry).await.unwrap();
    assert!(again.duplicate);
    assert_eq!(
        again.event, first.event,
        "a duplicate returns the stored event"
    );

    let next = store.append(chat(&f, "next")).await.unwrap();
    assert_eq!(next.event.seq, Seq(2), "a duplicate never consumes a seq");

    let other = committee("search");
    let elsewhere = store
        .append(chat(&other, "same id, other committee").with_id(first.event.id.clone()))
        .await
        .unwrap();
    assert!(!elsewhere.duplicate, "idempotence is per committee");
    assert_eq!(elsewhere.event.seq, Seq(1));
}

async fn an_event_and_what_it_binds_are_one_write(store: Arc<dyn LogStore>) {
    let f = committee("demo");
    let entry = |key: &str, value: u8| (format!("bound:{key}"), json!(value));
    let bindings = [entry("receipt", 1), entry("slot", 1)];
    let bound = async || store.registry("bound:").await.unwrap();

    // Nothing to bind: as an ordinary append.
    let plain = chat(&f, "plain");
    let first = store.append_bound(plain.clone(), &[]).await.unwrap();
    let again = store.append_bound(plain.clone(), &[]).await.unwrap();
    assert!(!first.unwrap().duplicate && again.unwrap().duplicate);

    // What the log holds without its bindings does not get them afterwards.
    let refused = store.append_bound(plain.clone(), &bindings).await.unwrap();
    assert!(refused.is_none() && bound().await.is_empty());

    // A stop between two writes of an older version left one key.
    let [(key, value), _] = bindings.clone();
    assert!(store.insert_registry(&key, value).await.unwrap());
    let refused = store.append_bound(plain, &bindings).await.unwrap();
    assert!(refused.is_none());
    let task = chat(&f, "task");
    for conflict in [
        [entry("slot", 1), entry("receipt", 2)],
        [entry("slot", 1), entry("slot", 2)],
    ] {
        let refused = store.append_bound(task.clone(), &conflict).await.unwrap();
        assert!(refused.is_none());
        assert!(store.get_by_id(&f, &task.id).await.unwrap().is_none());
        assert_eq!(bound().await, [bindings[0].clone()]);
    }
    let first = store.append_bound(task.clone(), &bindings).await.unwrap();
    let first = first.unwrap();
    assert!(!first.duplicate);
    assert_eq!(
        (first.event.seq, bound().await),
        (Seq(2), bindings.to_vec())
    );

    // Only the very same event is a repeat.
    let again = store.append_bound(task.clone(), &bindings).await.unwrap();
    let again = again.unwrap();
    assert_eq!((again.duplicate, &again.event), (true, &first.event));
    let mut changed = task;
    changed.body.push('!');
    let refused = store
        .append_bound(changed.clone(), &bindings)
        .await
        .unwrap();
    assert!(refused.is_none());
    // An ordinary append goes by the ID alone.
    assert_eq!(store.append(changed).await.unwrap().event, first.event);
}

async fn read_and_get_page_in_order(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    for n in 1..=10 {
        store.append(chat(&f, &format!("m{n}"))).await.unwrap();
    }
    let page = store.read(&f, Seq::ZERO, 3).await.unwrap();
    assert_eq!(
        page.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![Seq(1), Seq(2), Seq(3)]
    );
    let rest = store.read(&f, Seq(3), 100).await.unwrap();
    assert_eq!(rest.len(), 7);
    assert_eq!(rest.first().unwrap().seq, Seq(4));
    assert_eq!(rest.last().unwrap().body, "m10");
    assert!(store.read(&f, Seq(10), 100).await.unwrap().is_empty());
    assert!(
        store
            .read(&f, Seq(u64::MAX / 2), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.read(&f, Seq::ZERO, 0).await.unwrap().is_empty());
    assert!(
        store
            .read(&committee("nope"), Seq::ZERO, 10)
            .await
            .unwrap()
            .is_empty()
    );

    assert_eq!(store.get(&f, Seq(4)).await.unwrap().unwrap().body, "m4");
    assert!(store.get(&f, Seq::ZERO).await.unwrap().is_none());
    assert!(store.get(&f, Seq(11)).await.unwrap().is_none());
    assert!(store.get(&f, Seq(u64::MAX)).await.unwrap().is_none());
    assert!(
        store
            .get(&committee("nope"), Seq(1))
            .await
            .unwrap()
            .is_none()
    );
}

async fn every_envelope_field_round_trips(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let root = store.append(chat(&f, "root")).await.unwrap().event;
    let new = NewEvent::new(
        f.clone(),
        Kind::Other("hologram".into()),
        Address::Speaker,
        "网关的幂等键用哪个 header？",
    )
    .with_to(vec![Address::Senator(path("claude")), Address::Committee])
    .in_thread(root.seq)
    .on_behalf_of(Address::Senator(path("pm")))
    .with_source(Source {
        platform: "chat".into(),
        group_id: "backend".into(),
        group_name: Some("退款 v2 · 后端群".into()),
        simulated: false,
        sender_is_bot: false,
        sender_bot_id: None,
        simulated_by: None,
    })
    .with_refs(Refs {
        commit: Some("a41f9c2".into()),
        path: Some("gateway/src/idem.rs".into()),
        branch: None,
    })
    .with_mirror(Mirror {
        platform: "chat".into(),
        message_ref: "mref_1".into(),
        thread_ref: Some("thr_1".into()),
    })
    .with_meta("addressing", json!("mention"))
    .with_meta(
        "nested",
        json!({"z": [1, 2.5, null, true], "a": {"deep": "值"}, "big": u64::MAX}),
    );
    let appended = store.append(new).await.unwrap().event;
    let read = store.get(&f, appended.seq).await.unwrap().unwrap();
    assert_eq!(read, appended);
    let paged = store.read(&f, root.seq, 10).await.unwrap();
    assert_eq!(paged, vec![appended]);
}

async fn committees_lists_only_committees_with_events_sorted(store: Arc<dyn LogStore>) {
    assert!(store.committees().await.unwrap().is_empty());
    for name in ["b-x", "ab", "a", "a-b"] {
        store.append(chat(&committee(name), "hi")).await.unwrap();
    }
    // Byte order, not locale collation: '-' sorts before letters.
    assert_eq!(
        store.committees().await.unwrap(),
        vec![
            committee("a"),
            committee("a-b"),
            committee("ab"),
            committee("b-x")
        ]
    );
}

async fn concurrent_appends_stay_gapless(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let tasks: Vec<_> = (0..40)
        .map(|n| {
            let store = store.clone();
            let f = f.clone();
            tokio::spawn(async move { store.append(chat(&f, &format!("c{n}"))).await })
        })
        .collect();
    let mut seqs = BTreeSet::new();
    for task in tasks {
        let appended = task.await.unwrap().unwrap();
        assert!(!appended.duplicate);
        assert!(seqs.insert(appended.event.seq), "seq assigned twice");
    }
    assert_eq!(seqs, (1..=40).map(Seq).collect::<BTreeSet<_>>());
    assert_eq!(store.head(&f).await.unwrap(), Seq(40));
    let events = store.read(&f, Seq::ZERO, 100).await.unwrap();
    assert!(
        events
            .iter()
            .enumerate()
            .all(|(i, e)| e.seq == Seq(i as u64 + 1))
    );
}

async fn concurrent_duplicates_store_once(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    store.append(chat(&f, "before")).await.unwrap();
    let new = chat(&f, "raced");
    let tasks: Vec<_> = (0..20)
        .map(|_| {
            let store = store.clone();
            let new = new.clone();
            tokio::spawn(async move { store.append(new).await })
        })
        .collect();
    let mut originals = 0;
    for task in tasks {
        let appended = task.await.unwrap().unwrap();
        assert_eq!(appended.event.seq, Seq(2));
        assert_eq!(appended.event.id, new.id);
        if !appended.duplicate {
            originals += 1;
        }
    }
    assert_eq!(originals, 1, "exactly one append stores the event");
    assert_eq!(store.head(&f).await.unwrap(), Seq(2));
    let after = store.append(chat(&f, "after")).await.unwrap();
    assert_eq!(after.event.seq, Seq(3), "raced duplicates consumed no seq");
}

async fn cursors_overwrite_and_are_scoped(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let g = committee("search");
    let alice = CursorOwner::from(path("copilot"));
    let bob = CursorOwner::from(path("claude"));
    assert_eq!(store.cursor(&f, &alice, "delivered").await.unwrap(), None);
    store
        .set_cursor(&f, &alice, "delivered", Seq(5))
        .await
        .unwrap();
    assert_eq!(
        store.cursor(&f, &alice, "delivered").await.unwrap(),
        Some(Seq(5))
    );
    store
        .set_cursor(&f, &alice, "delivered", Seq(3))
        .await
        .unwrap();
    assert_eq!(
        store.cursor(&f, &alice, "delivered").await.unwrap(),
        Some(Seq(3)),
        "cursors overwrite; a consumer may rewind"
    );
    store
        .set_cursor(&f, &alice, "delivered", Seq::ZERO)
        .await
        .unwrap();
    assert_eq!(
        store.cursor(&f, &alice, "delivered").await.unwrap(),
        Some(Seq::ZERO)
    );
    assert_eq!(store.cursor(&f, &alice, "read").await.unwrap(), None);
    assert_eq!(store.cursor(&f, &bob, "delivered").await.unwrap(), None);
    assert_eq!(store.cursor(&g, &alice, "delivered").await.unwrap(), None);
    store
        .set_cursor(&f, &CursorOwner::Hub, "speaker", Seq(9))
        .await
        .unwrap();
    assert_eq!(
        store
            .cursor(&f, &CursorOwner::Hub, "speaker")
            .await
            .unwrap(),
        Some(Seq(9))
    );
    assert!(
        store.committees().await.unwrap().is_empty(),
        "cursors are not events"
    );
}

async fn two_agents_keep_separate_cursors(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let claude = CursorOwner::from(path("copilot"));
    let codex = CursorOwner::from(path("codex"));
    let person = CursorOwner::from(path("alice"));
    store
        .set_cursor(&f, &claude, "delivered", Seq(7))
        .await
        .unwrap();
    store
        .set_cursor(&f, &codex, "delivered", Seq(2))
        .await
        .unwrap();
    assert_eq!(
        store.cursor(&f, &claude, "delivered").await.unwrap(),
        Some(Seq(7))
    );
    assert_eq!(
        store.cursor(&f, &codex, "delivered").await.unwrap(),
        Some(Seq(2))
    );
    assert_eq!(
        store.cursor(&f, &person, "delivered").await.unwrap(),
        None,
        "the person's own cursor is a third one"
    );
    // A third agent, never set, has none.
    let third = CursorOwner::from(path("reviewer"));
    assert_eq!(store.cursor(&f, &third, "delivered").await.unwrap(), None);
}

async fn unresolved_events_are_refused(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let wildcard: Address = "senator::*".parse().unwrap();
    let to_wildcard = chat(&f, "to any").to(wildcard.clone());
    let from_wildcard = NewEvent::new(f.clone(), Kind::Chat, wildcard.clone(), "from any");
    let behalf = chat(&f, "behalf").on_behalf_of(wildcard);
    for event in [to_wildcard, from_wildcard, behalf] {
        assert!(matches!(
            store.append(event).await,
            Err(LogError::Invalid(_))
        ));
    }
    assert_eq!(store.head(&f).await.unwrap(), Seq::ZERO, "nothing stored");
    assert!(store.committees().await.unwrap().is_empty());
    let concrete = chat(&f, "to one").to("senator::claude".parse().unwrap());
    assert_eq!(store.append(concrete).await.unwrap().event.seq, Seq(1));
}

async fn mirrors_are_first_write_wins_and_indexed_by_message(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let mirror = |seq: u64, platform: &str, message_ref: &str| MirrorRef {
        committee: f.clone(),
        seq: Seq(seq),
        platform: platform.into(),
        target: "backend".into(),
        message_ref: message_ref.into(),
        thread_ref: Some(format!("thr_{seq}")),
    };
    assert!(
        store
            .mirrors_of_seq(&f, Seq(120), "chat")
            .await
            .unwrap()
            .is_empty()
    );
    store
        .put_mirror(mirror(120, "chat", "m-root"))
        .await
        .unwrap();
    store
        .put_mirror(mirror(120, "chat", "m-root"))
        .await
        .unwrap();
    store
        .put_mirror(mirror(120, "chat", "m-other"))
        .await
        .unwrap();
    assert_eq!(
        store.mirrors_of_seq(&f, Seq(120), "chat").await.unwrap(),
        vec![mirror(120, "chat", "m-root")],
        "first write wins"
    );
    assert!(
        store
            .mirrors_of_seq(&f, Seq(120), "other")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.mirror_of_message("chat", "m-other").await.unwrap(),
        None
    );

    // Two log events mirrored onto one platform message: the lower seq wins.
    store
        .put_mirror(mirror(130, "chat", "m-shared"))
        .await
        .unwrap();
    store
        .put_mirror(mirror(125, "chat", "m-shared"))
        .await
        .unwrap();
    assert_eq!(
        store
            .mirror_of_message("chat", "m-shared")
            .await
            .unwrap()
            .map(|m| m.seq),
        Some(Seq(125))
    );
    assert_eq!(
        store.mirror_of_message("chat", "m-root").await.unwrap(),
        Some(mirror(120, "chat", "m-root"))
    );
    assert_eq!(
        store.mirror_of_message("other", "m-root").await.unwrap(),
        None
    );
    let no_thread = MirrorRef {
        thread_ref: None,
        ..mirror(140, "chat", "m-flat")
    };
    store.put_mirror(no_thread.clone()).await.unwrap();
    assert_eq!(
        store.mirrors_of_seq(&f, Seq(140), "chat").await.unwrap(),
        vec![no_thread]
    );
}

async fn one_event_may_have_several_copies(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let copy = |seq: u64, target: &str, message_ref: &str| MirrorRef {
        committee: f.clone(),
        seq: Seq(seq),
        platform: "chat".into(),
        target: target.into(),
        message_ref: message_ref.into(),
        thread_ref: None,
    };
    // Written out of target order; read back in byte order of target.
    store
        .put_mirror(copy(120, "refund-backend", "m-question"))
        .await
        .unwrap();
    store
        .put_mirror(copy(120, "pm-group", "m-human"))
        .await
        .unwrap();
    store
        .put_mirror(copy(120, "refund-backend#ack", "m-ack"))
        .await
        .unwrap();
    // First write wins per target, not per event.
    store
        .put_mirror(copy(120, "pm-group", "m-retry"))
        .await
        .unwrap();
    assert_eq!(
        store.mirrors_of_seq(&f, Seq(120), "chat").await.unwrap(),
        vec![
            copy(120, "pm-group", "m-human"),
            copy(120, "refund-backend", "m-question"),
            copy(120, "refund-backend#ack", "m-ack"),
        ]
    );
    assert!(
        store
            .mirrors_of_seq(&f, Seq(121), "chat")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .mirrors_of_seq(&committee("search"), Seq(120), "chat")
            .await
            .unwrap()
            .is_empty()
    );
    for (message_ref, target) in [
        ("m-human", "pm-group"),
        ("m-question", "refund-backend"),
        ("m-ack", "refund-backend#ack"),
    ] {
        assert_eq!(
            store
                .mirror_of_message("chat", message_ref)
                .await
                .unwrap()
                .map(|m| m.target),
            Some(target.to_string())
        );
    }
    assert_eq!(
        store.mirror_of_message("chat", "m-retry").await.unwrap(),
        None
    );

    // Several copies claim one message: lowest seq, then lowest target.
    store.put_mirror(copy(131, "0", "m-shared")).await.unwrap();
    store.put_mirror(copy(130, "b", "m-shared")).await.unwrap();
    store.put_mirror(copy(130, "a", "m-shared")).await.unwrap();
    assert_eq!(
        store.mirror_of_message("chat", "m-shared").await.unwrap(),
        Some(copy(130, "a", "m-shared"))
    );
}

async fn epoch_is_stable(store: Arc<dyn LogStore>) {
    let epoch = store.epoch().await.unwrap();
    assert_eq!(epoch.len(), 26, "a ULID: {epoch:?}");
    assert!(epoch.bytes().all(|b| b.is_ascii_alphanumeric()));
    store
        .append(chat(&committee("refund-v2"), "x"))
        .await
        .unwrap();
    assert_eq!(
        store.epoch().await.unwrap(),
        epoch,
        "appends keep the epoch"
    );
}

async fn thread_returns_the_root_then_its_replies(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let g = committee("search");
    let reply = |root: Seq, body: &str| chat(&f, body).in_thread(root);
    let root = store.append(chat(&f, "root")).await.unwrap().event;
    let other = store.append(chat(&f, "other root")).await.unwrap().event;
    store.append(reply(root.seq, "r1")).await.unwrap();
    store.append(reply(other.seq, "elsewhere")).await.unwrap();
    store.append(reply(root.seq, "r2")).await.unwrap();
    store.append(chat(&f, "unthreaded")).await.unwrap();
    store.append(reply(root.seq, "r3")).await.unwrap();
    // The same root seq in another committee.
    store
        .append(chat(&g, "g1").in_thread(root.seq))
        .await
        .unwrap();

    let thread = store.thread(&f, root.seq).await.unwrap();
    assert_eq!(bodies(&thread), vec!["root", "r1", "r2", "r3"]);
    assert_eq!(thread[0], root);
    assert_eq!(seqs(&thread), vec![1, 3, 5, 7]);
    assert_eq!(
        bodies(&store.thread(&f, other.seq).await.unwrap()),
        vec!["other root", "elsewhere"]
    );
    assert_eq!(
        seqs(&store.thread(&f, Seq(6)).await.unwrap()),
        vec![6],
        "a leaf is a thread of one"
    );

    // An event naming a root at or after its own seq is not a reply: the
    // thread is the root first, then what follows it.
    let early = store.append(reply(Seq(10), "names seq 10")).await.unwrap();
    assert_eq!(early.event.seq, Seq(8));
    assert!(store.thread(&f, Seq(10)).await.unwrap().is_empty());
    store.append(chat(&f, "9")).await.unwrap();
    let root_10 = store.append(reply(Seq(10), "is seq 10")).await.unwrap();
    assert_eq!(root_10.event.seq, Seq(10));
    store.append(reply(Seq(10), "r 10")).await.unwrap();
    assert_eq!(
        seqs(&store.thread(&f, Seq(10)).await.unwrap()),
        vec![10, 11]
    );

    // Replies to a root that is not stored still come back.
    let orphan = store.append(reply(Seq::ZERO, "orphan")).await.unwrap();
    assert_eq!(
        seqs(&store.thread(&f, Seq::ZERO).await.unwrap()),
        vec![orphan.event.seq.0]
    );

    assert!(store.thread(&f, Seq(500)).await.unwrap().is_empty());
    assert!(
        store
            .thread(&committee("nope"), root.seq)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.thread(&f, Seq(u64::MAX)).await.unwrap().is_empty());
}

async fn bindings_list_every_committees_binding_events(store: Arc<dyn LogStore>) {
    assert!(store.bindings().await.unwrap().is_empty());
    let binding = |f: &CommitteeId, body: &str| {
        NewEvent::new(f.clone(), Kind::Binding, Address::Speaker, body)
    };
    let a = committee("a-b");
    let ab = committee("ab");
    let b = committee("b-x");
    store.append(chat(&b, "chat")).await.unwrap();
    store.append(binding(&b, "b bind")).await.unwrap();
    store.append(binding(&ab, "ab bind")).await.unwrap();
    store.append(binding(&a, "a bind")).await.unwrap();
    store.append(chat(&a, "chat")).await.unwrap();
    store.append(binding(&a, "a unbind")).await.unwrap();
    store.append(binding(&b, "b unbind")).await.unwrap();
    store
        .append(NewEvent::new(
            b.clone(),
            Kind::Other("binding-ish".into()),
            Address::Speaker,
            "not a binding",
        ))
        .await
        .unwrap();
    let bindings = store.bindings().await.unwrap();
    assert!(bindings.iter().all(|e| e.kind == Kind::Binding));
    assert_eq!(
        bindings
            .iter()
            .map(|e| (e.committee.as_str(), e.seq.0, e.body.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("a-b", 1, "a bind"),
            ("a-b", 3, "a unbind"),
            ("ab", 1, "ab bind"),
            ("b-x", 2, "b bind"),
            ("b-x", 3, "b unbind"),
        ],
        "committees in byte order, then seq"
    );
}

/// `store.search`, checked against the contract: the first hits are exactly
/// `exact` (every term matches, newest first); anything after them is a near
/// match, which only a store with a text index returns, and which never
/// matches every term. Every hit is of `f`, and there are at most `limit`.
async fn assert_search(
    store: &Arc<dyn LogStore>,
    f: &CommitteeId,
    query: &str,
    limit: usize,
    exact: &[u64],
) -> Vec<Event> {
    let hits = store.search(f, query, limit).await.unwrap();
    let terms = search_terms(query);
    let split = exact.len().min(hits.len());
    assert_eq!(seqs(&hits[..split]), exact, "exact matches of {query:?}");
    assert!(
        hits[split..]
            .iter()
            .all(|e| !matches_terms(&e.body, &terms)),
        "near matches of {query:?} follow the exact ones: {:?}",
        bodies(&hits)
    );
    assert!(hits.len() <= limit, "{query:?} is limited to {limit}");
    assert!(hits.iter().all(|e| e.committee == *f), "only {f}'s events");
    hits
}

async fn search_matches_every_term_newest_first(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    for body in [
        "Refund limit is 30 days",
        "the REFUND window",
        "unrelated",
        "100% refunded",
        "refund_policy.md updated",
        "退款上限是 30 天",
        "path C:\\refund\\x",
        "退款 Limit 改为 14 天",
    ] {
        store.append(chat(&f, body)).await.unwrap();
    }
    let other = committee("search");
    store
        .append(chat(&other, "refund limit elsewhere"))
        .await
        .unwrap();
    let store = &store;

    assert_search(store, &f, "refund", 100, &[7, 5, 4, 2, 1]).await;
    let limited = assert_search(store, &f, "ReFuNd", 2, &[7, 5]).await;
    assert_eq!(seqs(&limited), [7, 5], "newest first, limited");
    assert_search(store, &f, "refund", 0, &[]).await;
    assert_search(store, &f, "%", 100, &[4]).await;
    assert_search(store, &f, "d_p", 100, &[5]).await;
    assert_search(store, &f, "0_d", 100, &[]).await;
    assert_search(store, &f, "1%r", 100, &[]).await;
    assert_search(store, &f, "\\refund\\", 100, &[7]).await;

    // Every term must match, in any order, case-insensitively.
    assert_search(store, &f, "limit refund", 100, &[1]).await;
    assert_search(store, &f, "  LIMIT\t30 ", 100, &[1]).await;
    assert_search(store, &f, "refund nothing", 100, &[]).await;

    // Chinese needs no tokenizer: a substring is a term.
    assert_search(store, &f, "上限", 100, &[6]).await;
    assert_search(store, &f, "退款 天", 100, &[8, 6]).await;
    assert_search(store, &f, "退款 limit", 100, &[8]).await;

    // No terms match nothing.
    for blank in ["", "   ", "\t\n"] {
        assert!(store.search(&f, blank, 10).await.unwrap().is_empty());
    }

    // Another committee's events never show up, and are found in their own.
    let elsewhere = assert_search(store, &other, "refund limit", 10, &[1]).await;
    assert_eq!(seqs(&elsewhere), [1]);
    assert!(
        store
            .search(&committee("nope"), "refund", 10)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn heartbeats_keep_the_latest_per_agent(store: Arc<dyn LogStore>) {
    let f = committee("refund-v2");
    let claude = path("copilot");
    let codex = path("codex");
    assert!(store.last_heartbeat(&f, &claude).await.unwrap().is_none());
    let first = sins::storage::now();
    store
        .record_heartbeat(
            &f,
            Heartbeat {
                dir: None,
                branch: None,
                hosted: None,
                paused: false,
                agent: claude.clone(),
                sessions: 1,
                cursor: Seq(4),
                left: false,
            },
            first,
        )
        .await
        .unwrap();
    let second = sins::storage::now();
    let beat = Heartbeat {
        dir: None,
        branch: None,
        hosted: None,
        paused: false,
        agent: claude.clone(),
        sessions: 2,
        cursor: Seq(9),
        left: false,
    };
    store
        .record_heartbeat(&f, beat.clone(), second)
        .await
        .unwrap();
    let record = store.last_heartbeat(&f, &claude).await.unwrap().unwrap();
    assert_eq!(record.heartbeat, beat);
    assert_eq!(record.at, second);
    assert_eq!(record.committee, f);
    assert_eq!(record.agent, claude);

    // Another agent of the same person has its own, and the person has none.
    assert!(store.last_heartbeat(&f, &codex).await.unwrap().is_none());
    assert!(
        store
            .last_heartbeat(&f, &path("alice"))
            .await
            .unwrap()
            .is_none()
    );
    let other = Heartbeat {
        dir: None,
        branch: None,
        hosted: None,
        paused: false,
        agent: codex.clone(),
        sessions: 1,
        cursor: Seq(1),
        left: false,
    };
    store
        .record_heartbeat(&f, other.clone(), second)
        .await
        .unwrap();
    assert_eq!(
        store
            .last_heartbeat(&f, &codex)
            .await
            .unwrap()
            .unwrap()
            .heartbeat,
        other
    );
    assert_eq!(
        store
            .last_heartbeat(&f, &claude)
            .await
            .unwrap()
            .unwrap()
            .heartbeat,
        beat,
        "one agent's beat does not touch the other's"
    );
    assert!(
        store
            .last_heartbeat(&committee("search"), &claude)
            .await
            .unwrap()
            .is_none()
    );

    // All of a committee's, by agent path.
    let all = store.heartbeats(&f).await.unwrap();
    assert_eq!(
        all.iter().map(|r| r.agent.to_string()).collect::<Vec<_>>(),
        ["codex", "copilot"]
    );
    assert_eq!(all[1].heartbeat, beat);
    assert!(
        store
            .heartbeats(&committee("search"))
            .await
            .unwrap()
            .is_empty()
    );
}

async fn registry_slots_match_exact_reads(store: Arc<dyn LogStore>) {
    let prefix = "项目:%_:";
    assert!(store.registry_slots(prefix, 255).await.unwrap().is_empty());
    let mut entries: Vec<_> = [
        "", "00", "01", "+3", "-1", "2 ", "1:2", "４", "255", "256", "10", "2", "254", "0",
    ]
    .map(|suffix| (format!("{prefix}{suffix}"), json!(null)))
    .into();
    entries.push(("项目:aa:5".into(), json!(true)));
    assert!(store.bind_registry(&entries).await.unwrap());
    for limit in [0, 1, 8, 254, 255] {
        let mut expected = Vec::new();
        for slot in 0..limit {
            if store
                .registry_value(&format!("{prefix}{slot}"))
                .await
                .unwrap()
                .is_some()
            {
                expected.push(slot);
            }
        }
        assert_eq!(store.registry_slots(prefix, limit).await.unwrap(), expected);
    }

    let dense: Vec<_> = (0..255).map(|i| (format!("other:{i}"), json!(i))).collect();
    assert!(store.bind_registry(&dense).await.unwrap());
    assert_eq!(
        store.registry_slots("other:", 255).await.unwrap(),
        (0..255).collect::<Vec<u8>>()
    );
}

async fn registry_reads_one_exact_key(store: Arc<dyn LogStore>) {
    let key = "gateway:test:%_";
    let other = format!("{key}:pending");
    store
        .put_registry(&other, Some(json!("other")))
        .await
        .unwrap();
    assert_eq!(store.registry_value(key).await.unwrap(), None);
    let (first, second) = tokio::join!(
        store.insert_registry(key, json!(1)),
        store.insert_registry(key, json!(2))
    );
    let first = first.unwrap();
    assert_ne!(first, second.unwrap());
    assert_eq!(
        store.registry_value(key).await.unwrap(),
        Some(if first { json!(1) } else { json!(2) })
    );
    store
        .put_registry(key, Some(json!({"state": "done"})))
        .await
        .unwrap();
    assert_eq!(
        store.registry_value(key).await.unwrap(),
        Some(json!({"state": "done"}))
    );
    store.put_registry(key, None).await.unwrap();
    assert_eq!(store.registry_value(key).await.unwrap(), None);
    assert_eq!(
        store.registry_value(&other).await.unwrap(),
        Some(json!("other"))
    );
}

/// Start `call`, then give up on it before it has answered.
async fn abandon<T>(call: impl Future<Output = T>) {
    let mut call = std::pin::pin!(call);
    std::future::poll_fn(|cx| {
        let _ = call.as_mut().poll(cx);
        std::task::Poll::Ready(())
    })
    .await;
}

/// All that `caller` wrote in the test below, one line for each kind of write.
async fn written(store: &dyn LogStore, f: &CommitteeId, caller: &str) -> Vec<String> {
    let owner = CursorOwner::Hub;
    let saved = store.registry_value(&format!("saved:{caller}")).await;
    let removed = store.registry_value(&format!("removed:{caller}")).await;
    let claimed = store.registry_value(&format!("claimed:{caller}")).await;
    let bound = store.registry_value(&format!("bound:{caller}")).await;
    let cursor = store.cursor(f, &owner, "reader").await;
    let heartbeat = store.last_heartbeat(f, &path("scout")).await;
    let mirrors = store.mirrors_of_seq(f, Seq(1), "chat").await;
    let events = store.read(f, Seq::ZERO, 1000).await.unwrap();
    vec![
        format!("saved {:?}", saved.unwrap()),
        format!("removed {:?}", removed.unwrap()),
        format!("claimed {:?}", claimed.unwrap()),
        format!("bound {:?}", bound.unwrap()),
        format!("cursor {:?}", cursor.unwrap()),
        format!(
            "heartbeat {:?}",
            heartbeat.unwrap().map(|h| h.heartbeat.cursor)
        ),
        format!("mirrors {:?}", mirrors.unwrap()),
        format!("events {:?}", bodies(&events)),
    ]
}

/// Every caller starts a write, gives up on it, makes a later write of the
/// same thing and waits for that one. From then on nothing may change: the
/// abandoned write was stored before the later one, or it never is.
///
/// The same must hold for a write that failed. No store can be made to fail
/// from here, so a store whose writes can time out needs a test of its own.
///
/// A store that breaks this rule does so by chance, so many callers try many
/// times. A store that keeps it always passes.
async fn an_abandoned_write_never_lands_after_a_later_one(store: Arc<dyn LogStore>) {
    let callers: Vec<_> = (0..32)
        .map(|caller| {
            let store = store.clone();
            tokio::spawn(async move {
                let mut confirmed = Vec::new();
                for round in 0..8 {
                    let name = format!("c{caller}-{round}");
                    let f = committee(&name);
                    let owner = CursorOwner::Hub;
                    let key = |kind: &str| format!("{kind}:{name}");
                    let heartbeat = |cursor| Heartbeat {
                        dir: None,
                        branch: None,
                        hosted: None,
                        paused: false,
                        agent: path("scout"),
                        sessions: 1,
                        cursor: Seq(cursor),
                        left: false,
                    };
                    let mirror = |message: &str| MirrorRef {
                        committee: f.clone(),
                        seq: Seq(1),
                        platform: "chat".into(),
                        target: "room".into(),
                        message_ref: message.into(),
                        thread_ref: None,
                    };
                    let at = sins::storage::now();

                    abandon(store.put_registry(&key("saved"), Some(json!("older")))).await;
                    let newer = Some(json!("newer"));
                    store.put_registry(&key("saved"), newer).await.unwrap();

                    abandon(store.put_registry(&key("removed"), Some(json!("older")))).await;
                    store.put_registry(&key("removed"), None).await.unwrap();

                    abandon(store.insert_registry(&key("claimed"), json!("older"))).await;
                    let newer = json!("newer");
                    store.insert_registry(&key("claimed"), newer).await.unwrap();

                    let bind = |value: &str| [(key("bound"), json!(value))];
                    abandon(store.bind_registry(&bind("older"))).await;
                    store.bind_registry(&bind("newer")).await.unwrap();

                    abandon(store.set_cursor(&f, &owner, "reader", Seq(1))).await;
                    let newer = store.set_cursor(&f, &owner, "reader", Seq(2));
                    newer.await.unwrap();

                    abandon(store.record_heartbeat(&f, heartbeat(1), at)).await;
                    let newer = store.record_heartbeat(&f, heartbeat(2), at);
                    newer.await.unwrap();

                    abandon(store.put_mirror(mirror("older"))).await;
                    store.put_mirror(mirror("newer")).await.unwrap();

                    abandon(store.append(chat(&f, "older"))).await;
                    store.append(chat(&f, "newer")).await.unwrap();

                    // Each binds a key of its own, so that a conflict cannot
                    // hide a late one. A store may do without this method.
                    let reserve = |value: &str| [(key(value), json!(value))];
                    let (older, newer) = (reserve("bound older"), reserve("bound newer"));
                    abandon(store.append_bound(chat(&f, "bound older"), &older)).await;
                    match store.append_bound(chat(&f, "bound newer"), &newer).await {
                        Ok(stored) => assert!(stored.is_some()),
                        Err(LogError::Invalid(_)) => {}
                        Err(error) => panic!("{error}"),
                    }

                    let now = written(&*store, &f, &name).await;
                    for newer in [
                        "saved Some(String(\"newer\"))",
                        "removed None",
                        "cursor Some(Seq(2))",
                        "heartbeat Some(Seq(2))",
                    ] {
                        assert!(now.iter().any(|line| line == newer), "{newer}: {now:?}");
                    }
                    confirmed.push((f, name, now));
                }
                confirmed
            })
        })
        .collect();
    let mut confirmed = Vec::new();
    for caller in callers {
        confirmed.extend(caller.await.unwrap());
    }
    // Leave a store that breaks the rule the time to do so.
    let pause = || std::thread::sleep(Duration::from_millis(300));
    tokio::task::spawn_blocking(pause).await.unwrap();
    for (f, name, before) in confirmed {
        assert_eq!(written(&*store, &f, &name).await, before, "{name}");
    }
}

/// Long searches, checked against a plain scan of the same generated log.
async fn long_searches_match_a_scan(store: Arc<dyn LogStore>) {
    const WORDS: [&str; 6] = ["Refund", "limit", "退款", "%", "day_s", "window"];
    let f = committee("refund-v2");
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    for n in 0..2_600 {
        // One word only at the far end, and otherwise a random few.
        let mut body = String::from(if n == 0 { "oldest" } else { "" });
        for _ in 0..random(4) {
            body.push_str(WORDS[random(6) as usize]);
            body.push_str(["", " ", "\n"][random(3) as usize]);
        }
        store.append(chat(&f, &body)).await.unwrap();
        if random(3) == 0 {
            let other = committee("search");
            store.append(chat(&other, "refund limit")).await.unwrap();
        }
    }
    let mut events = store.read(&f, Seq::ZERO, 5_000).await.unwrap();
    events.reverse();
    assert_eq!(events.len(), 2_600);
    for query in [
        "refund",
        "LIMIT refund",
        "退款 %",
        "y_s",
        "oldest",
        "absent",
    ] {
        let terms = search_terms(query);
        let exact: Vec<_> = events
            .iter()
            .filter(|e| matches_terms(&e.body, &terms))
            .cloned()
            .collect();
        for limit in [1, 2, 500, 999, 1_000, 1_001, 5_000, usize::MAX] {
            let expected = &exact[..exact.len().min(limit)];
            let hits = store.search(&f, query, limit).await.unwrap();
            assert!(hits == expected, "{query:?} limited to {limit}");
        }
    }
}

macro_rules! conformance {
    ($($case:ident),* $(,)?) => {
        mod memory {
            $(
                #[tokio::test]
                async fn $case() {
                    let harness = super::Harness::memory();
                    super::$case(harness.store.clone()).await;
                }
            )*
        }

        mod sqlite {
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $case() {
                    let harness = super::Harness::sqlite().await;
                    super::$case(harness.store.clone()).await;
                }
            )*
        }

    };
}

conformance!(
    registry_reads_one_exact_key,
    registry_slots_match_exact_reads,
    appends_assign_gapless_seq_per_committee,
    append_is_idempotent_on_committee_and_id,
    an_event_and_what_it_binds_are_one_write,
    read_and_get_page_in_order,
    every_envelope_field_round_trips,
    committees_lists_only_committees_with_events_sorted,
    concurrent_appends_stay_gapless,
    concurrent_duplicates_store_once,
    cursors_overwrite_and_are_scoped,
    two_agents_keep_separate_cursors,
    unresolved_events_are_refused,
    mirrors_are_first_write_wins_and_indexed_by_message,
    one_event_may_have_several_copies,
    epoch_is_stable,
    thread_returns_the_root_then_its_replies,
    bindings_list_every_committees_binding_events,
    search_matches_every_term_newest_first,
    long_searches_match_a_scan,
    an_abandoned_write_never_lands_after_a_later_one,
    heartbeats_keep_the_latest_per_agent,
);

#[tokio::test]
async fn every_memory_store_is_a_new_epoch() {
    let a = MemoryStore::new().epoch().await.unwrap();
    let b = MemoryStore::new().epoch().await.unwrap();
    assert_ne!(a, b);
}

#[tokio::test]
async fn connect_selects_the_store_by_url() {
    let store = sins::storage::connect(sins::storage::MEMORY_URL)
        .await
        .unwrap();
    assert!(store.committees().await.unwrap().is_empty());
    for url in [
        "sqlite:",
        "sqlite:  \t",
        "mysql://nope",
        "postgres://senate:senate@127.0.0.1:5432/senate",
    ] {
        assert!(matches!(
            sins::storage::connect(url).await,
            Err(LogError::Invalid(_))
        ));
        assert!(matches!(
            sins::storage::inspect(url).await,
            Err(LogError::Invalid(_))
        ));
    }

    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let store = sins::storage::connect(&url).await.unwrap();
    let f = committee("refund-v2");
    store.append(chat(&f, "kept")).await.unwrap();
    let epoch = store.epoch().await.unwrap();
    drop(store);

    // Reopening the file finds the same log and the same epoch.
    let reopened = sins::storage::connect(&url).await.unwrap();
    assert_eq!(reopened.epoch().await.unwrap(), epoch);
    assert_eq!(reopened.head(&f).await.unwrap(), Seq(1));
    assert_eq!(
        reopened.read(&f, Seq::ZERO, 10).await.unwrap()[0].body,
        "kept"
    );
}

#[tokio::test]
async fn every_sqlite_file_is_a_new_epoch() {
    let a = Harness::sqlite().await;
    let b = Harness::sqlite().await;
    assert_ne!(
        a.store.epoch().await.unwrap(),
        b.store.epoch().await.unwrap()
    );
}
