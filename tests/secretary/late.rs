//! A committee whose writer answers later than its caller waits. The Speaker
//! decides again in the meantime, and the last decision has to stand. See
//! `docs/design/late-appointments.md`.
//!
//! Every case runs on an in-memory store and on a SQLite one, and on the
//! second also when the first fails. The clock is paused, so it jumps the 30 s
//! the server waits for a writer once nothing else is left to do.
use futures::FutureExt as _;
use std::{panic::AssertUnwindSafe, time::Duration};

use super::*;

#[derive(Clone, Copy, Debug)]
enum Backing {
    Memory,
    Sqlite,
}

impl Backing {
    async fn open(self, dir: &tempfile::TempDir) -> Result<Arc<dyn LogStore>> {
        Ok(match self {
            Self::Memory => memory(),
            Self::Sqlite => {
                let url = format!("sqlite:{}", dir.path().join("log.db").display());
                storage::connect(&url).await?
            }
        })
    }
}

/// Run `case` on new logs of both kinds, once for each way in `ways`.
async fn on_each<W: Copy + std::fmt::Debug>(
    ways: impl IntoIterator<Item = W>,
    case: impl AsyncFn(Arc<Faulty>, W) -> Result,
) {
    let mut failed = Vec::new();
    for way in ways {
        for backing in [Backing::Memory, Backing::Sqlite] {
            let run = async {
                let dir = tempfile::tempdir()?;
                case(Faulty::over(backing.open(&dir).await?), way).await
            };
            match AssertUnwindSafe(Box::pin(run)).catch_unwind().await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failed.push(format!("{backing:?}, {way:?}: {error}")),
                Err(_) => failed.push(format!("{backing:?}, {way:?}: panicked, see above")),
            }
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

fn appointment(write: &Write<'_>, on: &str) -> bool {
    matches!(write, Write::Append(event)
        if event.committee.as_str() == on && event.meta.contains_key(meta::SECRETARY_APPOINTMENT))
}

/// How a request is left with the writer of `ios`.
#[derive(Clone, Copy, Debug)]
enum Left {
    /// The store is still writing it.
    InFlight,
    /// The writer is busy with something else and has not looked at it.
    Queued,
}

const BOTH: [Left; 2] = [Left::InFlight, Left::Queued];

/// Make the writer of `ios` stop answering, just before the change at
/// [`At::Scope`] is stored: its caller was let in by then. Then go on.
async fn stop_answering(s: &Senate, store: &Faulty, how: Left) {
    match how {
        Left::InFlight => store.next(1, Act::Hold, |w| appointment(w, "ios")),
        Left::Queued => {
            let slow = |w: &Write<'_>| matches!(w, Write::Append(e) if e.body == "slow");
            store.next(1, Act::Hold, slow);
            let note = NewEvent::new(at("ios"), Kind::Note, senator("worker"), "slow");
            tokio::select! {
                _ = s.send(note) => panic!("answered"),
                () = store.held.notified() => {}
            }
        }
    }
    store.go_on.notify_one();
}

/// What `call` answers when the writer of `ios` does not answer its part.
async fn left<T>(s: &Senate, store: &Faulty, how: Left, call: impl Future<Output = T>) -> T {
    *store.hold.lock().unwrap() = Some(At::Scope);
    let (done, ()) = tokio::join!(call, async {
        store.held.notified().await;
        stop_answering(s, store, how).await;
    });
    assert!(store.spent(), "nothing was held");
    done
}

/// Let the write go on, and wait until the writer has handled what it was sent.
async fn release(s: &Senate, store: &Faulty) -> Result {
    store.go_on.notify_one();
    s.beat("ios", "worker", "alice").await
}

/// Stop the server and only then let the write go on. The writer finishes the
/// write it is at and handles nothing after it.
async fn stop_and_release(s: Senate, store: &Faulty) -> Result {
    let (stopped, ()) = tokio::join!(s.stop(), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        store.go_on.notify_one();
    });
    stopped
}

async fn listed(s: &Senate) -> Result<SecretaryScope> {
    let listed = list_secretary_scopes(&s.0.requests, &s.local(), None).await?;
    let mut listed = listed.into_iter();
    Ok(listed
        .find(|l| l.secretary == seat("clerk"))
        .ok_or("none")?)
}

/// Whether `clerk` holds an appointment on `committee`, by its log.
async fn holds(s: &Senate, committee: &str) -> Result<bool> {
    Ok(s.info(committee).await?.secretary(&seat("clerk")).is_some())
}

/// `clerk` is where the last change says, and the listing agrees: at once, after
/// a retry with the same ID, and after a restart. At once an addition may still
/// be pending, if the listing says so. An appointment too many never is.
async fn stands(mut s: Senate, store: &Arc<Faulty>, id: &EventId, last: &[&str]) -> Result {
    let mut wrong = Vec::new();
    for when in ["at once", "after a restart"] {
        let scope = listed(&s).await?;
        let waiting = pending(&scope);
        for committee in ["ios", "web", "ops"] {
            let (now, wanted) = (holds(&s, committee).await?, last.contains(&committee));
            if now != wanted && !(wanted && waiting.contains(&(committee, false))) {
                let what = if now { "still holds" } else { "lost" };
                wrong.push(format!("{when}: {what} {committee}, pending {waiting:?}"));
            }
        }
        let scope = s.set(id, "clerk", last).await?;
        let now = (covered(&scope), pending(&scope));
        if now != (last.to_vec(), vec![]) {
            wrong.push(format!("{when}, repeated: covers and pending {now:?}"));
        }
        if when == "at once" {
            s.stop().await?;
            s = Senate::open(store.clone(), "alice").await?;
        }
    }
    s.stop().await?;
    match wrong.is_empty() {
        true => Ok(()),
        false => Err(format!("{wrong:#?}").into()),
    }
}

/// The appointment is not answered, and the Speaker takes it back.
#[tokio::test(start_paused = true)]
async fn an_appointment_that_lands_late_does_not_outlive_its_withdrawal() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        let scope = left(&s, &store, how, s.cover(&["ios"])).await?;
        assert_eq!(pending(&scope), [("ios", false)]);
        let last = EventId::new();
        s.set(&last, "clerk", &[]).await?;
        release(&s, &store).await?;
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// The same when the Speaker puts it elsewhere instead. No addition is written
/// while a removal is open, so it is not on both committees meanwhile.
#[tokio::test(start_paused = true)]
async fn an_appointment_that_lands_late_does_not_outlive_a_move() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, how, s.cover(&["ios"])).await?;
        let last = EventId::new();
        s.set(&last, "clerk", &["web"]).await?;
        release(&s, &store).await?;
        let both = holds(&s, "ios").await? && holds(&s, "web").await?;
        let stood = stands(s, &store, &last, &["web"]).await;
        assert!(!both, "it held ios and web at once: {stood:?}");
        stood
    })
    .await;
}

/// `clerk` covers ios and web. The end on ios, asked for by `first`, is not
/// answered, and `last` appoints the secretary there again. `last` was let in
/// before the writer fell silent, and is decided on no particular state. Its
/// caller waits `patience` for it once `first` goes on.
async fn appointed_over_a_late_end(
    s: &Senate,
    store: &Faulty,
    how: Left,
    [first, last]: [&EventId; 2],
    patience: Duration,
) -> Result<Option<Reply<SecretaryScope>>> {
    s.cover(&["ios", "web"]).await?;
    *store.hold.lock().unwrap() = Some(At::Scope);
    let (first, second) = tokio::join!(s.set(first, "clerk", &["web"]), async {
        store.held.notified().await;
        let second = s.set(last, "clerk", &["ios", "web"]);
        let mut second = std::pin::pin!(second);
        let waits = tokio::time::timeout(Duration::from_secs(1), &mut second).await;
        assert!(waits.is_err(), "it waits for the first");
        stop_answering(s, store, how).await;
        tokio::time::timeout(patience, second).await.ok()
    });
    assert_eq!(pending(&first?), [("ios", true)]);
    Ok(second)
}

/// `last` was refused as if it had come later, so `first` stands and nothing
/// of `last` is left behind.
async fn refused(s: &Senate, first: &EventId, answer: Option<Reply<SecretaryScope>>) -> Result {
    let refused = answer.ok_or("not answered")?.unwrap_err();
    assert_eq!(refused.status(), 503, "{refused:?}");
    assert_eq!(&listed(s).await?.change, first);
    Ok(())
}

const LONG: Duration = Duration::from_secs(600);

/// A change that names a committee whose writer does not answer is not let in:
/// 503, and the change before it is still the latest.
#[tokio::test(start_paused = true)]
async fn a_change_that_names_a_silent_committee_is_refused_and_not_stored() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        s.cover(&["ios", "web"]).await?;
        let first = EventId::new();
        left(&s, &store, how, s.set(&first, "clerk", &["web"])).await?;
        let refused = s.cover(&["ios", "ops"]).await.unwrap_err();
        assert_eq!(refused.status(), 503, "{refused:?}");
        assert_eq!(listed(&s).await?.change, first);
        assert!(!holds(&s, "ops").await?);
        release(&s, &store).await?;
        stands(s, &store, &first, &["web"]).await
    })
    .await;
}

/// The end lands and the change that asked for it stands, until a repeat of
/// the later one makes a new appointment. The late end does not touch that one.
#[tokio::test(start_paused = true)]
async fn a_removal_that_lands_late_does_not_undo_a_new_appointment() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        let [first, last] = [(); 2].map(|()| EventId::new());
        let answer = appointed_over_a_late_end(&s, &store, how, [&first, &last], LONG).await?;
        refused(&s, &first, answer).await?;
        release(&s, &store).await?;
        assert!(!holds(&s, "ios").await? && holds(&s, "web").await?);
        s.set(&last, "clerk", &["ios", "web"]).await?;
        stands(s, &store, &last, &["ios", "web"]).await
    })
    .await;
}

/// The same, and the server stops: the end that the store began is written,
/// and one in the queue is gone. The next server asks for that one again.
#[tokio::test(start_paused = true)]
async fn a_new_appointment_after_a_late_removal_survives_a_stop() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        let [first, last] = [(); 2].map(|()| EventId::new());
        let answer = appointed_over_a_late_end(&s, &store, how, [&first, &last], LONG).await?;
        refused(&s, &first, answer).await?;
        stop_and_release(s, &store).await?;
        let s = Senate::open(store.clone(), "alice").await?;
        let scope = listed(&s).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec!["web"], vec![]));
        s.set(&last, "clerk", &["ios", "web"]).await?;
        stands(s, &store, &last, &["ios", "web"]).await
    })
    .await;
}

/// The caller goes away while its change waits for the writer. The change was
/// not stored, so it is not made, and the one before it stands.
#[tokio::test(start_paused = true)]
async fn a_change_whose_caller_left_before_the_answer_is_not_made() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        let [first, last] = [(); 2].map(|()| EventId::new());
        // `first` takes 30 s, and then `last` waits up to 30 s more.
        let patience = Duration::from_secs(45);
        let answer = appointed_over_a_late_end(&s, &store, how, [&first, &last], patience).await?;
        assert!(answer.is_none(), "{answer:?}");
        let scope = listed(&s).await?;
        assert_eq!(
            (&scope.change, pending(&scope)),
            (&first, vec![("ios", true)])
        );
        release(&s, &store).await?;
        stands(s, &store, &first, &["web"]).await
    })
    .await;
}

/// The caller of the first change has gone away by the time the Speaker
/// decides again.
#[tokio::test(start_paused = true)]
async fn an_appointment_whose_caller_left_does_not_outlive_its_withdrawal() {
    on_each(["left"], async |store, _| {
        let s = Senate::ready(store.clone()).await?;
        store.next(1, Act::Hold, |w| appointment(w, "ios"));
        tokio::select! {
            _ = s.cover(&["ios"]) => panic!("answered"),
            () = store.held.notified() => {}
        }
        let last = EventId::new();
        s.set(&last, "clerk", &[]).await?;
        release(&s, &store).await?;
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// The server resumes the appointment when it starts, and the writer does not
/// answer then either.
#[tokio::test(start_paused = true)]
async fn an_appointment_resumed_at_start_does_not_outlive_its_withdrawal() {
    on_each(["resumed"], async |store, _| {
        let s = Senate::ready(store.clone()).await?;
        store.fail(&["ios"]);
        let scope = s.cover(&["ios"]).await?;
        assert_eq!(pending(&scope), [("ios", false)]);
        s.stop().await?;
        store.fail(&[]);
        store.next(1, Act::Hold, |w| appointment(w, "ios"));
        let s = Senate::open(store.clone(), "alice").await?;
        store.held.notified().await;
        let last = EventId::new();
        s.set(&last, "clerk", &[]).await?;
        release(&s, &store).await?;
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// The Speaker's second change is stored and its server stops before the first
/// one's appointment is released: what was in the queue is gone, what the
/// store began is written. The next server ends it.
#[tokio::test(start_paused = true)]
async fn a_stop_between_two_changes_leaves_the_last_one() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, how, s.cover(&["ios"])).await?;
        let last = EventId::new();
        s.set(&last, "clerk", &[]).await?;
        stop_and_release(s, &store).await?;
        let s = Senate::open(store.clone(), "alice").await?;
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// A change with a part that is not known yet says so, and is complete once
/// the writer has answered a repeat.
#[tokio::test(start_paused = true)]
async fn a_withdrawal_is_pending_until_the_writer_answered() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, how, s.cover(&["ios"])).await?;
        let last = EventId::new();
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!(pending(&scope), [("ios", true)]);
        assert!(scope.pending[0].reason.is_some(), "{scope:?}");
        assert_eq!(pending(&listed(&s).await?), [("ios", true)]);
        release(&s, &store).await?;
        assert!(!holds(&s, "ios").await?);
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
        assert_eq!(listed(&s).await?, scope);
        s.stop().await
    })
    .await;
}

/// The late appointment lands while the withdrawal waits for the writer, and
/// then the end cannot be written. The withdrawal is not complete.
#[tokio::test(start_paused = true)]
async fn an_end_that_fails_behind_a_late_appointment_stays_pending() {
    on_each([Left::InFlight], async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, how, s.cover(&["ios"])).await?;
        store.next(1, Act::Fail, |w| appointment(w, "ios"));
        let last = EventId::new();
        let (scope, ()) = tokio::join!(s.set(&last, "clerk", &[]), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            store.go_on.notify_one();
        });
        let scope = scope?;
        assert_eq!(
            (covered(&scope), pending(&scope)),
            (vec!["ios"], vec![("ios", true)])
        );
        assert_eq!(pending(&listed(&s).await?), [("ios", true)]);
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// Chairs do not share the fault. A change of a chair always asks the writer,
/// also before it is let in. So nothing is decided without knowing what became
/// of the one before, and a change that is not answered stored nothing else.
#[tokio::test(start_paused = true)]
async fn a_chair_appointed_late_does_not_replace_a_later_one() {
    on_each(["chair"], async |store, _| {
        let s = Senate::ready(store.clone()).await?;
        let (ctx, alice) = (&s.0.requests, s.local());
        let shown = s.info("ios").await?.state();
        store.next(
            1,
            Act::Hold,
            |w| matches!(w, Write::Append(e) if e.meta.contains_key(meta::CHAIR)),
        );
        let [first, second] = ["ios-lead", "next"].map(|to| appointing(None, "ios", to));
        for change in [&first, &second] {
            let answer = appoint_chair(ctx, &alice, change.clone()).await;
            assert!(answer.is_err(), "the writer is held");
        }
        release(&s, &store).await?;
        let now = s.info("ios").await?;
        assert_eq!(now.appointment().map(|a| &a.id), Some(&first.id));

        // The second was decided on what the log said before the first landed.
        let mut stale = second.clone();
        stale.expected = Some(shown);
        changed(appoint_chair(ctx, &alice, stale).await);
        // Decided on no particular state, a repeat makes it now. The first
        // does not come back.
        appoint_chair(ctx, &alice, second.clone()).await?;
        let late = appoint_chair(ctx, &alice, first).await?;
        assert!(late.appointment.ended.is_some());
        let now = late.chair.appointment().map(|a| &a.id);
        assert_eq!(now, Some(&second.id));
        s.stop().await
    })
    .await;
}

/// A chair the secretary appointed late, while the Speaker removed the
/// secretary, was appointed before the end and is listed for review.
#[tokio::test(start_paused = true)]
async fn a_chair_a_secretary_appointed_late_is_listed_after_its_removal() {
    on_each(["chair"], async |store, _| {
        let s = Senate::ready(store.clone()).await?;
        s.cover(&["ios"]).await?;
        store.next(
            1,
            Act::Hold,
            |w| matches!(w, Write::Append(e) if e.meta.contains_key(meta::CHAIR)),
        );
        assert!(s.appoint_as("clerk", "ios", "next").await.is_err());
        let last = EventId::new();
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!(pending(&scope), [("ios", true)]);
        release(&s, &store).await?;
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
        assert_eq!(scope.chairs.len(), 1);
        assert_eq!(scope.chairs[0].1.chair, seat("next"));
        assert!(s.appoint_as("clerk", "ios", "ios-lead").await.is_err());
        s.stop().await
    })
    .await;
}

/// The end on ios is not answered in time and then fails: the stalled disk
/// reports an error. Nothing overlaps, and the next change names the state it
/// was decided on. It lists ios, web and `also`, which cannot be written yet.
async fn listed_again_after_an_end_that_failed(store: &Arc<Faulty>) -> Result<(Senate, EventId)> {
    let s = Senate::ready(store.clone()).await?;
    s.cover(&["ios", "web"]).await?;
    let scope = left(&s, store, Left::Queued, s.cover(&["web"])).await?;
    assert_eq!(pending(&scope), [("ios", true)]);
    store.next(1, Act::Fail, |w| appointment(w, "ios"));
    release(&s, store).await?;
    assert!(store.spent() && holds(&s, "ios").await?, "the end failed");

    store.fail(&["ops"]);
    let change = covering(&["ios", "web", "ops"], listed(&s).await?.state());
    let id = change.id.clone();
    let scope = set_secretary_scope(&s.0.requests, &s.local(), change).await?;
    // ios is settled: covered, and not pending.
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ios", "web"], vec![("ops", false)])
    );
    reseat(&s, "ios").await?;
    assert!(!holds(&s, "ios").await?, "its seat was removed");
    store.fail(&[]);
    Ok((s, id))
}

/// `docs/architecture.md`: an appointment that a pending change kept, and that
/// ends before the change is complete, is made again by neither startup nor a
/// retry.
#[tokio::test(start_paused = true)]
async fn a_retry_does_not_revive_one_kept_behind_a_late_end() -> Result {
    let store = Faulty::over(memory());
    let (s, id) = listed_again_after_an_end_that_failed(&store).await?;
    s.set(&id, "clerk", &["ios", "web", "ops"]).await?;
    assert!(!holds(&s, "ios").await?, "the retry made it again");
    s.stop().await
}

#[tokio::test(start_paused = true)]
async fn startup_does_not_revive_one_kept_behind_a_late_end() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let store = Faulty::over(storage::connect(&url).await?);
    let (s, _) = listed_again_after_an_end_that_failed(&store).await?;
    s.stop().await?;
    let s = Senate::open(store.clone(), "alice").await?;
    assert!(!holds(&s, "ios").await?, "startup made it again");
    s.stop().await
}

/// Two changes at once. The first one's appointment is late and the second is
/// answered by it: all three committees are covered and nothing is pending.
/// Then the seat on ios is removed.
#[tokio::test(start_paused = true)]
async fn a_retry_does_not_revive_one_that_an_earlier_change_made_late() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::ready(store.clone()).await?;
    *store.hold.lock().unwrap() = Some(At::Scope);
    let id = EventId::new();
    let (first, second) = tokio::join!(s.cover(&["ios"]), async {
        store.held.notified().await;
        let second = s.set(&id, "clerk", &["ios", "web"]);
        let mut second = std::pin::pin!(second);
        let waits = tokio::time::timeout(Duration::from_secs(1), &mut second).await;
        assert!(waits.is_err(), "it waits for the first");
        stop_answering(&s, &store, Left::InFlight).await;
        second.await
    });
    assert_eq!(pending(&first?), [("ios", false)]);
    release(&s, &store).await?;
    if second.is_err() {
        // Refused while ios was silent. Made now, it keeps the first one's.
        s.set(&id, "clerk", &["ios", "web"]).await?;
    }
    let scope = listed(&s).await?;
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ios", "web"], vec![])
    );
    reseat(&s, "ios").await?;
    s.set(&id, "clerk", &["ios", "web"]).await?;
    assert!(!holds(&s, "ios").await?, "the retry made it again");
    s.stop().await
}

/// Removals are always possible, also with the switch off. The writer of ios
/// has long answered, only the server does not know.
#[tokio::test(start_paused = true)]
async fn a_withdrawal_with_the_switch_off_is_not_refused_after_a_late_end() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::ready(store.clone()).await?;
    s.cover(&["ios", "web"]).await?;
    left(&s, &store, Left::Queued, s.cover(&["web"])).await?;
    store.next(1, Act::Fail, |w| appointment(w, "ios"));
    release(&s, &store).await?;
    s.1.set_appointed_authority(false).await?;
    let withdrawn = s.cover(&["ios"]).await;
    s.1.set_appointed_authority(true).await?;
    assert!(withdrawn.is_ok(), "{withdrawn:?}");
    assert!(!holds(&s, "web").await?, "it still covers web");
    s.stop().await
}

/// The writer of ios dies during the append of the first change, and nothing of
/// it is stored. A new writer answers, so the next change is complete at once.
#[tokio::test(start_paused = true)]
async fn a_new_writer_answers_for_one_that_died() {
    on_each([&[][..], &["ios"][..]], async |store, to: &[&str]| {
        let s = Senate::ready(store.clone()).await?;
        store.next(1, Act::Die, |w| appointment(w, "ios"));
        assert_eq!(pending(&s.cover(&["ios"]).await?), [("ios", false)]);
        let last = EventId::new();
        let scope = s.set(&last, "clerk", to).await?;
        assert_eq!((covered(&scope), pending(&scope)), (to.to_vec(), vec![]));
        stands(s, &store, &last, to).await
    })
    .await;
}

/// What one secretary's change left unanswered is not pending for another.
#[tokio::test(start_paused = true)]
async fn a_silent_committee_holds_up_no_other_secretary() {
    on_each(BOTH, async |store, how| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, how, s.cover(&["ios"])).await?;
        let other = s.set(&EventId::new(), "next", &["web"]).await?;
        assert_eq!((covered(&other), pending(&other)), (vec!["web"], vec![]));
        let last = EventId::new();
        s.set(&last, "clerk", &[]).await?;
        release(&s, &store).await?;
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// Committees that do not answer are waited for together, so they cost one
/// timeout, however many there are. The listing and the changes of other
/// secretaries wait behind them no longer than that.
#[tokio::test(start_paused = true)]
async fn silent_committees_are_waited_for_together() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::ready(store.clone()).await?;
    let silent = |w: &Write<'_>| appointment(w, "ios") || appointment(w, "web");
    store.next(2, Act::Hold, silent);
    let begun = tokio::time::Instant::now();
    let scope = s.cover(&["ios", "web"]).await?;
    assert_eq!(pending(&scope), [("ios", false), ("web", false)]);
    let appointed = begun.elapsed();

    let (last, other) = (EventId::new(), EventId::new());
    let begun = tokio::time::Instant::now();
    let (withdrawn, elsewhere, listing) = tokio::join!(
        s.set(&last, "clerk", &[])
            .map(|done| (done, begun.elapsed())),
        s.set(&other, "next", &["ops"])
            .map(|done| (done, begun.elapsed())),
        listed(&s).map(|done| (done, begun.elapsed())),
    );
    assert_eq!(pending(&withdrawn.0?), [("ios", true), ("web", true)]);
    assert_eq!(pending(&elsewhere.0?), []);
    listing.0?;
    let waited = [appointed, withdrawn.1, elsewhere.1, listing.1];
    let most = Duration::from_secs(31);
    assert!(waited.iter().all(|w| *w < most), "waited {waited:?}");

    store.go_on.notify_one();
    release(&s, &store).await?;
    stands(s, &store, &last, &[]).await
}

/// An appointment the store wrote after it reported an error is unknown to the
/// committee's writer, so there is nothing for it to end yet. The change stays
/// pending until the writer has stored something else and read the log.
#[tokio::test(start_paused = true)]
async fn an_appointment_its_writer_has_not_seen_stays_pending() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::ready(store.clone()).await?;
    store.next(1, Act::ErrorThenStore, |w| appointment(w, "ios"));
    assert_eq!(pending(&s.cover(&["ios"]).await?), [("ios", false)]);
    let last = EventId::new();
    assert_eq!(pending(&s.set(&last, "clerk", &[]).await?), []);
    store.late.release.notify_one();
    store.late.stored.notified().await;
    for _ in 0..2 {
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!(pending(&scope), [("ios", true)]);
    }
    let note = NewEvent::new(at("ios"), Kind::Note, senator("worker"), "more");
    s.send(note).await?;
    let scope = s.set(&last, "clerk", &[]).await?;
    assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
    stands(s, &store, &last, &[]).await
}

/// A store that finishes an append after the writer that sent it has died, or
/// after it reported an error. No later change can be behind such a write, and
/// neither built-in store does this. The appointment is then one that no change
/// asked to keep: the listing says so, also after a restart, and a repeat of
/// the last change ends it, also with the switch off.
#[tokio::test(start_paused = true)]
async fn an_appointment_that_the_last_change_does_not_name_ends_with_its_repeat() {
    on_each([Act::Die, Act::ErrorThenStore], async |store, act| {
        let s = Senate::ready(store.clone()).await?;
        store.next(1, act, |w| appointment(w, "ios"));
        assert_eq!(pending(&s.cover(&["ios"]).await?), [("ios", false)]);
        let last = EventId::new();
        assert_eq!(pending(&s.set(&last, "clerk", &[]).await?), []);
        store.late.release.notify_one();
        store.late.stored.notified().await;
        let surplus = (vec!["ios"], vec![("ios", true)]);
        let scope = listed(&s).await?;
        assert_eq!((covered(&scope), pending(&scope)), surplus);
        s.stop().await?;

        let s = Senate::open(store.clone(), "alice").await?;
        let scope = listed(&s).await?;
        assert_eq!((covered(&scope), pending(&scope)), surplus);
        s.1.set_appointed_authority(false).await?;
        let scope = s.set(&last, "clerk", &[]).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
        stands(s, &store, &last, &[]).await
    })
    .await;
}

/// A writer that has answered since is not waited for again. ios answers when
/// the second change names it. Its seat is removed there, and once its writer
/// is silent for another reason, leaving it out asks nothing of it.
#[tokio::test(start_paused = true)]
async fn a_writer_that_has_answered_is_not_waited_for_again() {
    on_each(["answered"], async |store, _| {
        let s = Senate::ready(store.clone()).await?;
        left(&s, &store, Left::Queued, s.cover(&["ios"])).await?;
        release(&s, &store).await?;
        assert_eq!(pending(&s.cover(&["ios", "web"]).await?), []);
        reseat(&s, "ios").await?;
        let last = EventId::new();
        let change = s.set(&last, "clerk", &["web"]);
        let scope = left(&s, &store, Left::Queued, change).await?;
        assert_eq!((covered(&scope), pending(&scope)), (vec!["web"], vec![]));
        release(&s, &store).await?;
        stands(s, &store, &last, &["web"]).await
    })
    .await;
}

/// A completed change adds nothing more, also one that an earlier version
/// stored without what it kept. Here its appointment on ios has ended.
#[tokio::test]
async fn a_completed_change_adds_nothing_more() -> Result {
    let (store, id) = (memory(), EventId::new());
    let record = serde_json::json!({
        "id": id, "by": "alice", "committees": ["ios"], "done": true,
    });
    store
        .put_registry("secretary-scope:clerk", Some(record))
        .await?;
    let s = Senate::ready(store).await?;
    assert_eq!(pending(&listed(&s).await?), []);
    let scope = s.set(&id, "clerk", &["ios"]).await?;
    assert_eq!((covered(&scope), pending(&scope)), (vec![], vec![]));
    s.stop().await
}

/// Every sequence of three changes over two committees, all let in before the
/// first is stored. The first or the second write of ios's part is held and let
/// go after the second or the third change.
#[tokio::test(start_paused = true)]
async fn the_last_of_three_changes_stands_whichever_write_is_late() -> Result {
    const SETS: [&[&str]; 4] = [&[], &["ios"], &["web"], &["ios", "web"]];
    let (mut held, mut failed) = (0, Vec::new());
    for case in 0..SETS.len().pow(3) * 4 {
        let (order, nth, after) = (case / 4, case % 2, 1 + case / 2 % 2);
        let changes = [order / 16, order / 4 % 4, order % 4].map(|n| SETS[n]);
        let store = Faulty::over(memory());
        let s = Senate::ready(store.clone()).await?;
        let ids = [(); 3].map(|()| EventId::new());

        *store.hold.lock().unwrap() = Some(At::Scope);
        let calls = ids.iter().zip(changes);
        let mut calls: Vec<_> = calls
            .map(|(id, to)| Box::pin(s.set(id, "clerk", to)))
            .collect();
        for call in &mut calls {
            let waits = tokio::time::timeout(Duration::from_secs(1), call).await;
            assert!(waits.is_err(), "it waits for the first");
        }
        let seen = AtomicUsize::new(0);
        store.next(1, Act::Hold, move |w| {
            appointment(w, "ios") && seen.fetch_add(1, Relaxed) == nth
        });
        store.go_on.notify_one();
        // One that lists a committee whose writer is silent may be refused.
        // Nothing of it is stored, so the one before it stands.
        let mut last = None;
        for (n, call) in calls.into_iter().enumerate() {
            match call.await {
                Ok(_) => last = Some(n),
                Err(refused) => assert_eq!(refused.status(), 503, "{refused:?}"),
            }
            if n == after {
                held += usize::from(store.spent());
                store.next(0, Act::Fail, |_| false);
                release(&s, &store).await?;
            }
        }
        let last = last.ok_or("the first change is never refused")?;
        if let Err(error) = stands(s, &store, &ids[last], changes[last]).await {
            failed.push(format!(
                "{changes:?}, write {nth} let go after change {after}: {error}"
            ));
        }
    }
    println!("{} of {held} cases failed", failed.len());
    assert!(held > 100, "{held} held");
    assert!(failed.is_empty(), "{failed:#?}");
    Ok(())
}

#[path = "late_walk.rs"]
mod walk;

#[path = "late_model.rs"]
pub(super) mod model;
