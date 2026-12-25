//! A list brings the stored tasks up to date with the committees. What it
//! stores and what it asks of the store follow the open work, not the past.
use super::*;

/// A question to another person's agent, which wants triage.
async fn question(s: &Senate) -> Result<Seq> {
    let ask = NewEvent::new(ios(), Kind::Question, senator("bob"), "which one?");
    Ok(s.1.append(ask.to(senator("worker"))).await?.event.seq)
}

async fn reply(s: &Senate, root: Seq) -> Result {
    let more = note(senator("worker"), "more").in_thread(root);
    s.1.append(more).await?;
    Ok(())
}

/// `alice` and `bob` say `count` things a digest covers.
async fn activity(s: &Senate, count: usize) -> Result {
    for from in ["alice", "bob"].into_iter().cycle().take(count) {
        let said = NewEvent::new(ios(), Kind::Answer, senator(from), "it works");
        s.1.append(said).await?;
    }
    Ok(())
}

fn one(tasks: Vec<IntelligentTaskItem>) -> IntelligentTaskItem {
    let [task] = tasks.try_into().unwrap();
    task
}

/// A record of an older task, as an earlier version left them.
async fn closed(store: &Watched, like: &Value, state: State, attempts: u32) -> Result<EventId> {
    let (id, mut record) = (EventId::new(), like.clone());
    record["dedup_key"] = json!(format!("discovery-v1:{id}"));
    record["item"]["id"] = json!(id);
    record["item"]["state"] = json!(state);
    record["item"]["attempts"] = json!(attempts);
    let key = format!("{TASKS}{id}");
    store.inner.put_registry(&key, Some(record)).await?;
    Ok(id)
}

#[tokio::test]
async fn a_task_nobody_claimed_leaves_no_record() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        let root = question(&s).await?;
        let mut offered: Vec<EventId> = Vec::new();
        for _ in 0..5 {
            reply(&s, root).await?;
            let task = one(s.list(Task::SemanticTriage, true).await?);
            assert!(!offered.contains(&task.id), "not a new task");
            offered.push(task.id);
            assert_eq!(store.tasks().await?.len(), 1);
        }
        // A worker that listed one of the earlier ones comes too late.
        let first = &offered[0];
        let late = s.claim(first).await.unwrap_err();
        assert_eq!(late.status(), 409);
        assert_eq!(
            late.message(),
            "intelligent task inputs are no longer current"
        );
        let other = json!({
            "actor": "bob", "action": "claim_intelligent_task", "task": first, "id": EventId::new(),
        });
        assert_eq!(s.work(other).await.unwrap_err().status(), 403);
        s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_digest_nobody_claimed_leaves_no_record_when_it_grows() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        activity(&s, 12).await?;
        let short = one(s.list(Task::MemoryDigest, true).await?);
        activity(&s, 1).await?;
        let long = one(s.list(Task::MemoryDigest, true).await?);
        assert_ne!(short.id, long.id);
        assert_eq!(store.tasks().await?.len(), 1);
        assert_eq!(s.claim(&short.id).await.unwrap_err().status(), 409);
        s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_task_somebody_claimed_stays_and_answers_as_before() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        let root = question(&s).await?;
        let task = one(s.list(Task::SemanticTriage, false).await?);
        let claimed = s.claim(&task.id).await?;
        reply(&s, root).await?;
        let next = one(s.list(Task::SemanticTriage, false).await?);
        assert_ne!(next.id, task.id);
        let kept = s.list(Task::SemanticTriage, true).await?;
        let kept = kept.iter().find(|t| t.id == task.id).unwrap();
        assert_eq!((kept.state, kept.attempts), (State::Cancelled, 1));

        let triage = json!({"kind": "semantic_triage", "verdict": "agent", "reason": "plain"});
        let late = s.submit(&claimed, &triage).await.unwrap_err();
        assert_eq!(late.status(), 409);
        assert!(late.message().ends_with("is already Cancelled"));
        let late = s.claim(&task.id).await.unwrap_err();
        assert_eq!(late.status(), 409);
        s.stop().await
    })
    .await
}

/// What a question waits for can come back, as an absence does.
#[tokio::test]
async fn a_cancelled_task_is_offered_anew_when_its_inputs_are_back() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        question(&s).await?;
        let task = one(s.list(Task::SemanticTriage, false).await?);
        s.claim(&task.id).await?;
        let mut record = store.tasks().await?.remove(0);
        record["item"]["state"] = json!(State::Cancelled);
        let key = format!("{TASKS}{}", task.id);
        store.inner.put_registry(&key, Some(record)).await?;
        let again = one(s.list(Task::SemanticTriage, false).await?);
        assert_ne!(again.id, task.id);
        s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_list_removes_the_unclaimed_records_an_earlier_version_kept() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        question(&s).await?;
        let open = one(s.list(Task::SemanticTriage, false).await?);
        let like = store.tasks().await?.remove(0);
        for _ in 0..3 {
            closed(&store, &like, State::Cancelled, 0).await?;
        }
        let kept = [
            open.id,
            closed(&store, &like, State::Cancelled, 1).await?,
            closed(&store, &like, State::Completed, 1).await?,
        ];
        let listed = s
            .list(Task::SemanticTriage, true)
            .await?
            .into_iter()
            .map(|t| t.id);
        assert_eq!(listed.collect::<BTreeSet<_>>(), kept.clone().into());
        assert_eq!(store.tasks().await?.len(), kept.len());
        s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_list_asks_the_store_no_more_for_more_finished_tasks() -> Result {
    on_both(async |store| {
        let s = Senate::open(store.clone()).await?;
        question(&s).await?;
        s.list(Task::SemanticTriage, false).await?;
        let like = store.tasks().await?.remove(0);
        let mut cost = Vec::new();
        for finished in [1, 50] {
            for _ in 0..finished {
                closed(&store, &like, State::Completed, 1).await?;
            }
            store.calls.store(0, Relaxed);
            one(s.list(Task::SemanticTriage, false).await?);
            cost.push(store.calls.load(Relaxed));
        }
        assert_eq!(cost[0], cost[1], "calls with 1 and with 51 finished tasks");
        s.stop().await
    })
    .await
}
