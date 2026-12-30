//! A write whose reply is lost, or whose caller goes away, and what the server
//! does about it while it runs and when it starts.
use std::pin::Pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use host::ops::{committee_seat, common, orders, roles, secretary_work};
use sins::{
    api::{ProposalAction, ResolveProposalRequest},
    engine::{host::ops::Frame, procedure::Subscribe},
    procedure::ResolveProposal,
    secretary_work::{SecretaryWorkOp, SecretaryWorkRequest, SetSecretarySession},
};

use super::*;

type Frames = Pin<Box<dyn Stream<Item = Frame> + Send>>;

/// An in-memory store and a SQLite one.
async fn stores(dir: &tempfile::TempDir) -> Result<[Arc<dyn LogStore>; 2]> {
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    Ok([memory(), storage::connect(&url).await?])
}

fn note(committee: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), Kind::Note, senator("worker"), body)
}

fn close(root: &Event) -> NewEvent {
    let status = StatusPayload::new(StatusState::Archived);
    NewEvent::new(
        root.committee.clone(),
        Kind::Status,
        senator("alice"),
        "stop",
    )
    .in_thread(root.seq)
    .with_meta(meta::STATUS, serde_json::json!(status))
}

/// What `who` reads on `committee` from now on, over one connection. It has
/// caught up: all that follows comes from the committee's writer.
async fn connected(s: &Senate, committee: &str, who: &str) -> Result<Frames> {
    let after = s.events(committee).await?.last().map(|e| e.seq);
    let query = serde_json::from_value(serde_json::json!({"senator": who, "after": after}))?;
    let open = Subscribe(at(committee), query, false);
    let frames = Box::pin(invoke(&s.0.requests, &s.remote("alice"), None, open)).await?;
    let mut frames: Frames = Box::pin(frames);
    assert!(matches!(frames.next().await, Some(Frame::Office(Some(_)))));
    let more = tokio::time::timeout(Duration::from_millis(20), frames.next()).await;
    assert!(more.is_err(), "{more:?}");
    Ok(frames)
}

/// The events `frames` brings, up to `last`. It fails if the stream ends.
async fn up_to(frames: &mut Frames, last: Seq) -> Result<Vec<Event>> {
    let mut events: Vec<Event> = Vec::new();
    while events.last().is_none_or(|e| e.seq < last) {
        match tokio::time::timeout(Duration::from_secs(5), frames.next()).await? {
            Some(Frame::Event(event)) => events.push((*event).clone()),
            Some(_) => {}
            None => return Err("the stream ended".into()),
        }
    }
    Ok(events)
}

/// `call`, started and waiting for what the store holds up.
async fn behind<F: Future>(call: F) -> Pin<Box<F>> {
    let mut call = Box::pin(call);
    let early = tokio::time::timeout(Duration::from_millis(50), &mut call).await;
    assert!(early.is_err(), "it did not wait");
    call
}

/// Each connection brought exactly what the log holds after `before`.
async fn missed_nothing(
    s: &Senate,
    committee: &str,
    before: usize,
    streams: &mut [Frames],
) -> Result {
    let log = s.events(committee).await?.split_off(before);
    let last = log.last().expect("something was written").seq;
    for frames in streams {
        assert_eq!(up_to(frames, last).await?, log);
    }
    Ok(())
}

/// The copy is in the receiving log, its reply is lost, and something else is
/// written there before the sender repeats the request.
#[tokio::test]
async fn a_request_delivered_with_a_lost_reply_can_be_accepted() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::staffed(store.clone()).await?;
        let ask = across("ios", "ios-lead", "web");
        store.next(
            1,
            Act::LoseReply,
            |w| matches!(w, Write::Append(e) if e.committee == at("web") && e.meta.contains_key(meta::ORIGIN)),
        );
        assert!(s.send(ask.clone()).await.is_err());
        assert!(store.spent());
        s.send(note("web", "something else")).await?;
        let sent = s.send(ask).await?;
        let copy = s.delivered("web", &sent).await?.expect("delivered");
        assert!(s.state(&sent).await?.delivered);
        s.accept(&copy, "web-lead").await?;
        assert!(s.permit(&copy).await?.is_some());
        s.stop().await?;
    }
    Ok(())
}

/// The end of accepted work is stored and its reply lost. Everybody who was
/// connected all the while reads the whole log, in order.
#[tokio::test]
async fn work_closed_with_a_lost_reply_gives_no_permit() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::staffed(store.clone()).await?;
        let root = s.send(request("ios", "clerk", "ios-lead")).await?;
        s.accept(&root, "ios-lead").await?;
        assert!(s.permit(&root).await?.is_some());
        let before = s.events("ios").await?.len();
        let mut streams = [
            connected(&s, "ios", "worker").await?,
            connected(&s, "ios", "alice").await?,
        ];

        let stop = close(&root);
        store.next(
            1,
            Act::LoseReply,
            |w| matches!(w, Write::Append(e) if e.kind == Kind::Status),
        );
        assert!(s.send(stop.clone()).await.is_err());
        assert!(store.spent());
        assert!(s.permit(&root).await?.is_none(), "before anything else");
        s.send(note("ios", "something else")).await?;
        let stored = s.send(stop.clone()).await?;
        assert_eq!(s.send(stop).await?, stored, "a retry stays a duplicate");
        assert!(s.permit(&root).await?.is_none());
        assert_eq!(s.events("ios").await?.len(), before + 2);
        missed_nothing(&s, "ios", before, &mut streams).await?;
        s.stop().await?;
    }
    Ok(())
}

/// Another chair is stored and the reply to it is lost, while somebody already
/// waits to hear whether the work of the former one may start.
#[tokio::test]
async fn a_chair_replaced_with_a_lost_reply_starts_no_more_work() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let inner = Faulty::over(inner);
        let store = Faulty::over(inner.clone());
        let s = Senate::staffed(store.clone()).await?;
        let work = s.send(request("ios", "ios-lead", "worker")).await?;
        assert!(s.permit(&work).await?.is_some());
        let chair =
            |w: &Write<'_>| matches!(w, Write::Append(e) if e.meta.contains_key(meta::CHAIR));
        store.next(1, Act::LoseReply, chair);
        inner.next(1, Act::Hold, chair);
        let (replaced, permit) = tokio::join!(s.appoint("ios", "next"), async {
            inner.held.notified().await;
            let permit = behind(s.permit(&work)).await;
            inner.go_on.notify_one();
            permit.await
        });
        assert!(replaced.is_err() && store.spent());
        assert!(permit?.is_none());
        assert!(s.permit(&work).await?.is_none());
        assert_eq!(s.info("ios").await?.chair, Some(seat("next")));
        s.stop().await?;
    }
    Ok(())
}

/// Each failed append costs its caller an error. It ends no connection.
#[tokio::test]
async fn a_store_that_keeps_failing_ends_no_connection() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let before = s.events("ios").await?.len();
    let mut streams = [
        connected(&s, "ios", "worker").await?,
        connected(&s, "ios", "alice").await?,
    ];
    let ios = |w: &Write<'_>| matches!(w, Write::Append(e) if e.committee == at("ios"));
    let mut sent = Vec::new();
    for (act, stored) in [(Act::Fail, 0), (Act::LoseReply, 4), (Act::Fail, 4)] {
        store.next(4, act, ios);
        for n in 0..4 {
            let event = note("ios", &format!("{n}"));
            assert!(s.send(event.clone()).await.is_err());
            sent.push(event);
        }
        // A change of who chairs fails like any other write.
        store.next(1, Act::Fail, ios);
        assert!(s.appoint("ios", "next").await.is_err());
        assert!(store.spent());
        assert_eq!(s.events("ios").await?.len(), before + stored);
    }
    for event in &sent {
        s.send(event.clone()).await?;
    }
    s.appoint("ios", "next").await?;
    let log = s.events("ios").await?;
    assert_eq!(log.len(), before + sent.len() + 1);
    missed_nothing(&s, "ios", before, &mut streams).await?;
    s.stop().await
}

/// While the log cannot be read, nobody is answered from what the writer knew
/// before. Afterwards it goes on where it stopped.
#[tokio::test]
async fn nothing_is_answered_while_a_lost_event_cannot_be_read() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let root = s.send(request("ios", "clerk", "ios-lead")).await?;
    s.accept(&root, "ios-lead").await?;
    let before = s.events("ios").await?.len();
    let mut streams = [connected(&s, "ios", "worker").await?];

    store.unreadable.store(true, Relaxed);
    store.next(1, Act::LoseReply, |w| matches!(w, Write::Append(_)));
    assert!(s.send(close(&root)).await.is_err());
    for _ in 0..3 {
        assert_eq!(s.permit(&root).await.unwrap_err().status(), 503);
    }
    store.unreadable.store(false, Relaxed);
    assert!(s.permit(&root).await?.is_none());
    s.send(note("ios", "something else")).await?;
    missed_nothing(&s, "ios", before, &mut streams).await?;
    s.stop().await
}

/// A session's end is recorded once, also when the reply to it is lost.
#[tokio::test]
async fn a_presence_stored_with_a_lost_reply_is_not_written_again() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let before = s.events("ios").await?.len();
    store.next(
        1,
        Act::LoseReply,
        |w| matches!(w, Write::Append(e) if e.kind == Kind::Presence),
    );
    for _ in 0..3 {
        s.heartbeat("ios", "worker", "alice", true).await?;
        // Another one would carry a later time, and so another ID.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(store.spent());
    let log = s.events("ios").await?.split_off(before);
    assert_eq!(log.len(), 1, "{log:?}");
    s.stop().await
}

/// `older` is given up while the store still writes to `key`, which it finishes
/// only once `newer` had time to be confirmed.
async fn overtaken<T>(
    store: &Faulty,
    key: &'static str,
    older: impl Future<Output = Reply<T>>,
    newer: impl Future<Output = Reply<T>>,
) -> Result<T> {
    let empty = serde_json::json!([]);
    store.next(1, Act::Late, move |w| match w {
        Write::Put(k, Some(value)) => k.starts_with(key) && **value != empty,
        _ => false,
    });
    {
        let mut older = Box::pin(older);
        tokio::select! {
            done = &mut older => return Err(format!("not held: {:?}", done.err()).into()),
            () = store.held.notified() => {}
        }
    }
    let mut newer = Box::pin(newer);
    let early = tokio::time::timeout(Duration::from_millis(200), &mut newer).await;
    store.late.release.notify_one();
    store.late.stored.notified().await;
    Ok(match early {
        Ok(done) => done?,
        Err(_) => newer.await?,
    })
}

#[tokio::test]
async fn a_switch_given_up_midway_does_not_undo_a_later_one() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::staffed(store.clone()).await?;
        let handed = async |s: &Senate| -> Result<bool> {
            let sent = s.send(request("ios", "clerk", "ios-lead")).await?;
            Ok(Handoff::of(&sent).is_some())
        };
        s.1.set_appointed_authority(false).await?;
        let set = async |on| Ok(s.1.set_appointed_authority(on).await?);
        overtaken(&store, "appointed-authority", set(true), set(false)).await?;
        assert!(!handed(&s).await?);
        s.stop().await?;

        let s = Senate::open(inner, "alice").await?;
        s.beat("ios", "clerk", "alice").await?;
        s.beat("ios", "ios-lead", "alice").await?;
        assert!(!handed(&s).await?, "after a restart");
        s.stop().await?;
    }
    Ok(())
}

/// Not in the releases that `verification/compat/order_runs.sh` builds this with.
#[cfg(feature = "fixture")]
#[tokio::test]
async fn a_command_chain_given_up_midway_does_not_undo_a_later_choice() -> Result {
    use sins::engine::procedure::WhoAmI;
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::staffed(store.clone()).await?;
        let chain = async |s: &Senate| -> Result<bool> {
            let alice = s.remote("alice");
            let me = invoke(&s.0.requests, &alice, None, WhoAmI);
            Ok(Box::pin(me).await?.command_chain)
        };
        let set = async |on| Ok(s.1.set_command_chain(on).await?);
        overtaken(&store, "command-chain", set(true), set(false)).await?;
        assert!(!chain(&s).await?);
        s.stop().await?;
        let s = Senate::open(inner, "alice").await?;
        assert!(!chain(&s).await?, "after a restart");
        s.stop().await?;
    }
    Ok(())
}

/// Once the switch is off, nothing is assigned under it: an assignment that is
/// being stored comes first. Once it is on, that is stored before any is made.
#[tokio::test]
async fn the_switch_and_an_assignment_wait_for_each_other() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::staffed(store.clone()).await?;
        let assign = || s.send(request("ios", "ios-lead", "worker"));
        let stamped = |event: &Event| event.meta.contains_key(meta::EXECUTION_AUTH);

        store.next(
            1,
            Act::Hold,
            |w| matches!(w, Write::Append(e) if e.kind == Kind::Request),
        );
        let (work, off) = tokio::join!(assign(), async {
            store.held.notified().await;
            let off = behind(s.1.set_appointed_authority(false)).await;
            store.go_on.notify_one();
            off.await
        });
        let (work, ()) = (work?, off?);
        assert!(stamped(&work));
        assert!(s.permit(&work).await?.is_none());
        assert!(!stamped(&assign().await?));

        store.next(
            1,
            Act::Late,
            |w| matches!(w, Write::Put(key, _) if key.starts_with("appointed-authority")),
        );
        let (on, later) = tokio::join!(s.1.set_appointed_authority(true), async {
            store.held.notified().await;
            let later = behind(assign()).await;
            store.late.release.notify_one();
            later.await
        });
        on?;
        assert!(stamped(&later?));
        assert!(s.permit(&work).await?.is_some());
        s.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_alias_given_up_midway_does_not_undo_a_later_one() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let session = Address::senator(&seat("claude-1"));
        s.send(NewEvent::new(at("ios"), Kind::Note, session, "ready"))
            .await?;
        let name = async |alias: &str| {
            let body = serde_json::json!({"alias": alias, "committee": "ios"});
            let body = Ok(serde_json::from_value(body).unwrap());
            let ctx = s.0.requests.clone();
            common::set_alias(ctx, s.remote("alice"), seat("claude-1"), body).await
        };
        let aliases = async |s: &Senate| {
            let ctx = s.0.requests.clone();
            common::committee_aliases(ctx, s.remote("alice"), None).await
        };
        overtaken(&store, "committee-aliases", name("older"), name("newer")).await?;
        let known = aliases(&s).await?;
        assert_eq!(
            known.alias_of(&at("ios"), &seat("claude-1")),
            Some(&seat("newer"))
        );
        s.stop().await?;

        let s = Senate::open(inner, "alice").await?;
        assert_eq!(aliases(&s).await?, known, "after a restart");
        s.stop().await?;
    }
    Ok(())
}

/// Who may speak for a person, withdrawn. What an earlier version let one of
/// them approve goes with it, or that version would find it again.
#[tokio::test]
async fn a_desk_given_up_midway_does_not_come_back() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let proxy = serde_json::json!([{"secretary": "next"}]);
        for (key, held) in [
            ("secretaries:alice", serde_json::json!(["next"])),
            ("execution-proxies:alice", proxy.clone()),
        ] {
            inner.put_registry(key, Some(held)).await?;
        }
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let set = async |secretaries: &[&str]| {
            let body = serde_json::json!({"secretaries": secretaries, "execution_proxies": proxy});
            let body = Ok(serde_json::from_value(body).unwrap());
            let ctx = s.0.requests.clone();
            let who = Ok("alice".to_owned());
            roles::put_secretaries(false, ctx, s.remote("alice"), who, body).await
        };
        let left = overtaken(&store, "secretaries:", set(&["next"]), set(&[])).await?;
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(inner.registry_value("execution-proxies:alice").await?, None);
        s.stop().await?;

        let s = Senate::open(inner.clone(), "alice").await?;
        let left = roles::secretaries(s.0.requests.clone(), s.remote("alice")).await?;
        assert!(left.is_empty(), "after a restart: {left:?}");
        s.stop().await?;
    }
    Ok(())
}

/// A change that fails halfway has already taken what an earlier version would
/// find again: what it let the desk approve, and what it granted a session.
#[tokio::test]
async fn what_an_earlier_version_granted_goes_first() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let session = Address::senator(&seat("claude-1"));
        s.send(NewEvent::new(at("ios"), Kind::Note, session, "ready"))
            .await?;
        let who = || Ok("alice".to_owned());
        let desk = async || {
            let body = Ok(serde_json::from_value(serde_json::json!({"secretaries": []})).unwrap());
            let ctx = s.0.requests.clone();
            (roles::put_secretaries(false, ctx, s.remote("alice"), who(), body).await).map(drop)
        };
        let member = async |appointed: bool| {
            let senator = seat("claude-1");
            let body = Ok(SetSecretarySession { senator, appointed });
            let ctx = s.0.requests.clone();
            let set = secretary_work::put_session(ctx, s.remote("alice"), who(), body);
            Box::pin(set).await.map(drop)
        };
        member(true).await?;
        for key in ["execution-proxies:alice", "personal-grants:claude-1"] {
            let held = Some(serde_json::json!([]));
            inner.put_registry(key, held).await?;
        }

        store.next(
            2,
            Act::Fail,
            |w| matches!(w, Write::Put(key, _) if key.starts_with("secretar")),
        );
        assert!(desk().await.is_err() && member(false).await.is_err());
        assert!(store.spent());
        for key in ["execution-proxies:alice", "personal-grants:claude-1"] {
            assert_eq!(inner.registry_value(key).await?, None, "{key}");
        }
        let team = inner.registry_value("secretary-team:alice").await?;
        assert_eq!(team, Some(serde_json::json!(["claude-1"])));
        desk().await?;
        member(false).await?;
        s.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_task_grant_given_up_midway_does_not_come_back() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        // As an earlier version stored it. No call issues one.
        let key = "intelligent-grant:clerk";
        let grant = |kinds: &[&str]| serde_json::json!({"kinds": kinds, "committees": ["ios"]});
        let wide = grant(&["route_selection", "brief_top"]);
        inner.put_registry(key, Some(wide)).await?;
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let set = async |grant: Option<serde_json::Value>| {
            let request = SecretaryWorkRequest {
                actor: seat("alice"),
                principal: None,
                operation: SecretaryWorkOp::SetIntelligentGrant {
                    worker: seat("clerk"),
                    grant: grant.map(|g| serde_json::from_value(g).unwrap()),
                },
            };
            let ctx = s.0.requests.clone();
            Box::pin(secretary_work::work(ctx, s.remote("alice"), Ok(request))).await
        };
        let narrower = Some(grant(&["route_selection"]));
        overtaken(&store, "intelligent-grant:", set(narrower), set(None)).await?;
        assert_eq!(inner.registry_value(key).await?, None);
        s.stop().await?;
    }
    Ok(())
}

/// The run last confirmed is the one that the order is in.
#[tokio::test]
async fn an_order_run_given_up_midway_does_not_replace_a_later_one() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::staffed(store.clone()).await?;
        let (ios, sweep, alice) = (at("ios"), Name::new("sweep")?, Name::new("alice")?);
        let effect = serde_json::json!({"kind": "standing_order", "spec": {
            "name": "sweep", "title": "t", "prompt": "look",
            "scope": {"kind": "advisory"}, "schedule": {"cron": "0 0 1 1 *"},
        }});
        let payload = serde_json::json!({
            "v": 1, "title": "t", "resolution": "r", "effect": effect,
        });
        let asked = NewEvent::new(ios.clone(), Kind::Note, senator("ios-lead"), "please");
        let asked = s.send(asked.with_meta(meta::PROPOSAL, payload)).await?;
        let approve = ResolveProposalRequest {
            action: ProposalAction::Approve,
            expected_revision: asked.id.clone(),
        };
        let approve = ResolveProposal(ios.clone(), asked.seq, approve);
        Box::pin(invoke(&s.0.requests, &s.remote("alice"), None, approve)).await?;
        // Senate itself first stores when the order is due.
        while inner.registry("order-state:").await?.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let run = async || {
            Ok(s.1
                .run_order(&alice, &ios, &sweep, Default::default())
                .await?)
        };
        let complete = async |s: &Senate, run: &EventId| {
            let path = ("ios".into(), "sweep".into(), run.to_string());
            let done = serde_json::json!({"outcome": "finding", "summary": "done"});
            let done = Ok(serde_json::from_value(done).unwrap());
            let ctx = s.0.requests.clone();
            Box::pin(orders::complete(ctx, s.local(), None, Ok(path), done)).await
        };
        let first = run().await?.run_id;
        let done = async { complete(&s, &first).await.map(|_| None) };
        let next = async {
            // Nothing is left to do if the first call got that far.
            let _ = complete(&s, &first).await;
            run().await.map(Some)
        };
        let next = overtaken(&store, "order-state:", done, next).await?;
        s.stop().await?;

        let s = Senate::open(inner, "alice").await?;
        complete(&s, &next.expect("a run").run_id).await?;
        s.stop().await?;
    }
    Ok(())
}

/// A question that alice forwards from `ios` to `web`: as asked, and there.
async fn forwarded(s: &Senate) -> Result<(Event, Event)> {
    let ask = |on, from| NewEvent::new(at(on), Kind::Question, from, "which port?");
    let asked = ask("ios", senator("ios-lead")).to(Address::Speaker);
    let asked = s.send(asked).await?;
    let origin = Origin {
        locator: "ios::senator::ios-lead".parse()?,
        thread: asked.seq,
    };
    let there = ask("web", Address::Speaker)
        .to(senator("worker"))
        .with_meta(meta::ACTED_BY, "alice".into())
        .with_meta(meta::ORIGIN, serde_json::json!(origin));
    let there = s.send(there).await?;
    Ok((asked, there))
}

fn answer(root: &Event, from: &str, body: &str) -> NewEvent {
    NewEvent::new(root.committee.clone(), Kind::Answer, senator(from), body).in_thread(root.seq)
}

/// Every answer in the asker's thread.
async fn told(s: &Senate, asked: &Event) -> Result<Vec<String>> {
    let events = s.events("ios").await?.into_iter();
    let answers = events.filter(|e| e.thread == Some(asked.seq) && e.kind == Kind::Answer);
    Ok(answers.map(|e| e.body).collect())
}

fn relays(w: &Write<'_>) -> bool {
    matches!(w, Write::Append(e) if e.meta.contains_key(meta::ANSWERED_BY))
}

#[tokio::test]
async fn a_repeated_answer_is_relayed_if_the_first_was_not() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::ready(store.clone()).await?;
        for act in [Act::Fail, Act::LoseReply] {
            let (asked, there) = forwarded(&s).await?;
            let first = answer(&there, "worker", "8080");
            store.next(2, act, relays);
            let sent = s.send(first.clone()).await?;
            if !store.spent() {
                assert_eq!(s.send(first.clone()).await?, sent);
            }
            for _ in 0..2 {
                assert_eq!(s.send(first.clone()).await?, sent, "a duplicate");
                assert_eq!(told(&s, &asked).await?, ["8080"]);
            }
        }
        // Earlier versions derived the same ID, so theirs count too.
        let log = s.events("web").await?;
        let given = log.iter().rfind(|e| e.kind == Kind::Answer).unwrap();
        let ms = u64::try_from(given.ts.timestamp_millis())?;
        let id = EventId::derived(ms, &format!("relay:{}", given.id));
        assert!(s.events("ios").await?.iter().any(|e| e.id == id));

        // The next answer takes along the one before it.
        let (asked, there) = forwarded(&s).await?;
        store.next(1, Act::Fail, relays);
        s.send(answer(&there, "worker", "8080")).await?;
        assert!(store.spent());
        s.send(answer(&there, "worker", "no, 9090")).await?;
        assert_eq!(told(&s, &asked).await?, ["8080", "no, 9090"]);
        s.stop().await?;
    }
    Ok(())
}

/// Nobody repeats the answers. One that cannot be relayed holds up neither the
/// start nor the others, and what was relayed is not relayed again.
#[tokio::test]
async fn a_start_relays_the_answers_that_were_not() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let mut asked = Vec::new();
        for lost in [false, true, true] {
            let (question, there) = forwarded(&s).await?;
            store.next(usize::from(lost), Act::Fail, relays);
            s.send(answer(&there, "worker", "8080")).await?;
            assert!(store.spent());
            assert_eq!(told(&s, &question).await?.is_empty(), lost);
            asked.push(question);
        }
        s.stop().await?;

        // One relay fails at this start.
        let store = Faulty::over(inner.clone());
        store.next(1, Act::Fail, relays);
        let s = Senate::open(store.clone(), "alice").await?;
        assert!(store.spent());
        assert!(told(&s, &asked[1]).await?.is_empty());
        assert_eq!(told(&s, &asked[2]).await?, ["8080"]);
        s.stop().await?;

        for _ in 0..2 {
            let s = Senate::open(inner.clone(), "alice").await?;
            for question in &asked {
                assert_eq!(told(&s, question).await?, ["8080"]);
            }
            s.stop().await?;
        }
    }
    Ok(())
}

/// What happened since the answer decides whether it may still be relayed, by
/// a repeat or by a start.
#[tokio::test]
async fn an_answer_that_came_too_late_is_not_relayed() -> Result {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Since {
        Archived,
        Answered,
        Private(&'static str),
        Provisional,
        Nothing,
    }
    for since in [
        Since::Archived,
        Since::Answered,
        Since::Private("ios"),
        Since::Private("web"),
        Since::Provisional,
        Since::Nothing,
    ] {
        let inner = memory();
        let store = Faulty::over(inner.clone());
        let s = Senate::ready(store.clone()).await?;
        let (asked, there) = forwarded(&s).await?;
        let mut late = answer(&there, "worker", "8080");
        if since == Since::Provisional {
            late.from = Address::Speaker;
            late = late
                .with_meta(meta::ACTED_BY, "alice".into())
                .with_meta(meta::PROVISIONAL, true.into());
        } else {
            store.next(1, Act::Fail, relays);
        }
        s.send(late.clone()).await?;
        assert!(store.spent());
        let expected: &[&str] = match since {
            Since::Archived => {
                s.send(close(&asked)).await?;
                &[]
            }
            Since::Answered => {
                s.send(answer(&asked, "clerk", "9090")).await?;
                &["9090"]
            }
            // Also once everybody may read it again.
            Since::Private(committee) => {
                for private in [true, false] {
                    let body = serde_json::json!({"private": private, "id": EventId::new()});
                    let body = Ok(serde_json::from_value(body)?);
                    let (ctx, on) = (s.0.requests.clone(), Ok(committee.to_owned()));
                    committee_seat::put_visibility(ctx, s.local(), None, on, body).await?;
                }
                &[]
            }
            Since::Provisional => &[],
            Since::Nothing => &["8080"],
        };
        s.send(late).await?;
        assert_eq!(told(&s, &asked).await?, expected, "{since:?}");
        s.stop().await?;
        let s = Senate::open(inner, "alice").await?;
        assert_eq!(told(&s, &asked).await?, expected, "{since:?}");
        s.stop().await?;
    }
    Ok(())
}

/// Nobody reads an archived committee. The answer is there once it is open.
#[tokio::test]
async fn an_answer_waits_while_the_committee_that_asked_is_archived() -> Result {
    let inner = memory();
    let store = Faulty::over(inner.clone());
    let s = Senate::ready(store.clone()).await?;
    let (asked, there) = forwarded(&s).await?;
    store.next(2, Act::Fail, relays);
    s.send(answer(&there, "worker", "8080")).await?;
    s.stop().await?;
    for archived in [true, false] {
        let s = Senate::open(store.clone(), "alice").await?;
        assert!(told(&s, &asked).await?.is_empty());
        let body = serde_json::json!({"archived": archived, "id": EventId::new()});
        let body = Ok(serde_json::from_value(body)?);
        let (ctx, on) = (s.0.requests.clone(), Ok("ios".to_owned()));
        committee_seat::put_archive(ctx, s.local(), on, body).await?;
        s.stop().await?;
    }
    assert!(store.spent());
    let s = Senate::open(inner, "alice").await?;
    assert_eq!(told(&s, &asked).await?, ["8080"]);
    s.stop().await
}
