//! A digest is one summary and up to seven points, each an event of its own.
//! Whatever stops it between two of them, sending it again completes it.
use super::*;

/// A claimed digest of one note, on a store that is told what to refuse.
struct Digest {
    store: Arc<Watched>,
    s: Senate,
    source: Seq,
    task: IntelligentTaskItem,
}

impl Digest {
    async fn claimed(store: Arc<Watched>) -> Result<Self> {
        let s = Senate::open(store.clone()).await?;
        let said = s.1.append(note(senator("worker"), "facts")).await?;
        s.1.append(note(senator("worker"), "more facts")).await?;
        let source = said.event.seq;
        let spec = NewIntelligentTask {
            id: EventId::new(),
            dedup_key: None,
            supersede_prefix: None,
            kind: Task::MemoryDigest,
            committee: ios(),
            thread: None,
            input_revision: Seq::ZERO,
            from_seq: source,
            through_seq: source.next(),
            input_refs: vec![source, source.next()],
            payload: Value::Null,
        };
        let task = s.1.enqueue_intelligent_task(spec).await?.0;
        let task = s.claim(&task.id).await?;
        Ok(Self {
            store,
            s,
            source,
            task,
        })
    }

    /// The ID an earlier version gave the point at `number`.
    fn id(&self, number: usize) -> EventId {
        let through = self.task.through_seq.to_string();
        derived_event_id(&["memory", "ios", &through, &number.to_string()])
    }

    /// A point as Senate stores it.
    fn point(&self, text: &str, supersedes: &[Seq]) -> NewEvent {
        let point = MemoryPayload::Point {
            refs: vec![self.source],
            supersedes: supersedes.to_vec(),
            digest: None,
        };
        note(Address::Speaker, text).with_meta(meta::MEMORY, point.to_value())
    }

    async fn submit(&self, memory: &[&str]) -> Reply<IntelligentTaskItem> {
        let points = json!([{"text": "summary", "refs": [self.source]}]);
        let memory = memory.iter().map(|text| self.draft(text, &[]));
        self.send(points, memory.collect()).await
    }

    fn draft(&self, text: &str, supersedes: &[Seq]) -> Value {
        json!({"text": text, "refs": [self.source], "supersedes": supersedes})
    }

    async fn send(&self, points: Value, memory: Value) -> Reply<IntelligentTaskItem> {
        let digest = json!({"kind": "memory_digest", "points": points, "memory": memory});
        self.s.submit(&self.task, &digest).await
    }

    /// Submit `memory`, and stop before the point `at` is stored.
    async fn cut(&self, memory: &[&str], at: &str) {
        self.store.refuse(at);
        assert!(self.submit(memory).await.is_err(), "not cut");
    }

    async fn events(&self) -> Result<Vec<Event>> {
        Ok(self.store.inner.read(&ios(), Seq::ZERO, 200).await?)
    }

    /// The points in the log, in order.
    async fn stored(&self) -> Result<Vec<String>> {
        let events = self.events().await?.into_iter();
        let points = events.filter(|e| MemoryPayload::of(e).is_some());
        Ok(points.map(|e| e.body).collect())
    }
}

#[tokio::test]
async fn a_digest_sent_again_stores_the_points_it_had_left() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        d.cut(&["a", "b", "c"], "b").await;
        d.cut(&["a", "b", "c"], "c").await;
        let done = d.submit(&["a", "b", "c"]).await?;
        assert_eq!(done.state, State::Completed);
        assert_eq!(d.stored().await?, ["a", "b", "c"]);
        d.s.stop().await
    })
    .await
}

/// What a digest looks like that an earlier version stored in part: `a` has the
/// number 0, and `second` the number 1.
async fn left_half_written(memory: &[&str], second: &str, whole: &[&str]) -> Result {
    on_both(async |store| {
        let mut d = Digest::claimed(store.clone()).await?;
        d.cut(memory, "b").await;
        let events = d.events().await?;
        let a = events.iter().find(|e| e.body == "a").unwrap();
        assert_eq!(a.id, d.id(0));
        let next = d.point(second, &[]).with_id(d.id(1));
        d.s.stop().await?;
        store.inner.append(next).await?;

        d.s = Senate::open(store).await?;
        d.submit(memory).await?;
        assert_eq!(d.stored().await?, whole);
        d.s.stop().await
    })
    .await
}

/// The second try of an earlier version numbered what was left from 0 again.
/// It skipped `b`, since `a` had that number, and stored `c`.
#[tokio::test]
async fn a_digest_an_earlier_version_tried_twice_is_completed() -> Result {
    left_half_written(&["a", "b", "c", "d"], "c", &["a", "c", "b", "d"]).await
}

/// An earlier version stored a repeated text each time.
#[tokio::test]
async fn a_digest_an_earlier_version_left_with_a_text_twice_is_completed() -> Result {
    left_half_written(&["a", "A", "b"], "A", &["a", "A", "b"]).await
}

#[tokio::test]
async fn a_text_a_digest_repeats_is_one_point() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        d.cut(&["a", "b", "A", "a ", "c"], "c").await;
        d.submit(&["a", "b", "A", "a ", "c"]).await?;
        assert_eq!(d.stored().await?, ["a", "b", "c"]);
        d.s.stop().await
    })
    .await
}

/// Neither the sources nor the retirements of a repeated text are lost.
#[tokio::test]
async fn a_repeated_text_keeps_all_it_cites_and_replaces() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        let mut old = Vec::new();
        for text in ["one", "two"] {
            old.push(d.s.1.append(d.point(text, &[])).await?.event.seq);
        }
        let mut again = d.draft("a", &old[..1]);
        again["refs"] = json!([d.source.next()]);
        d.send(json!([]), json!([d.draft("a", &old[1..]), again]))
            .await?;
        let events = d.events().await?;
        let a = events.iter().find(|e| e.body == "a").unwrap();
        let Some(MemoryPayload::Point {
            refs, supersedes, ..
        }) = MemoryPayload::of(a)
        else {
            panic!("{a:?}")
        };
        assert_eq!(refs, [d.source, d.source.next()]);
        assert_eq!(supersedes, old);
        d.s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_point_replaced_before_the_retry_does_not_come_back() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        d.cut(&["a", "b"], "b").await;
        let a = d.events().await?.last().unwrap().seq;
        d.s.1.append(d.point("newer", &[a])).await?;
        d.submit(&["a", "b"]).await?;
        assert_eq!(d.stored().await?, ["a", "newer", "b"]);
        d.s.stop().await
    })
    .await
}

/// The last point is stored, and the task is not yet marked as done.
#[tokio::test]
async fn a_digest_with_nothing_left_to_store_completes() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        let memory = json!([d.draft("a", &[])]);
        d.store.refuse(TASKS);
        assert!(d.send(json!([]), memory.clone()).await.is_err());
        assert_eq!(d.stored().await?, ["a"]);
        let done = d.send(json!([]), memory).await?;
        assert_eq!(done.state, State::Completed);
        assert_eq!(d.stored().await?, ["a"]);
        d.s.stop().await
    })
    .await
}

#[tokio::test]
async fn a_digest_sent_twice_stores_no_more_points_than_one_sent_once() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        let all = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
        d.cut(&all, "d").await;
        d.submit(&all).await?;
        assert_eq!(d.stored().await?, all[..MAX_NEW_POINTS]);
        d.s.stop().await
    })
    .await
}

/// A worker may write the digest again in other words. A place that holds a
/// point keeps it, so that no fact is stored twice.
#[tokio::test]
async fn a_reworded_digest_adds_only_the_points_it_had_left() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        d.cut(&["a", "b"], "b").await;
        d.submit(&["a in other words", "b in other words"]).await?;
        assert_eq!(d.stored().await?, ["a", "b in other words"]);
        d.s.stop().await
    })
    .await
}

/// However often it is sent, and whatever is moved or reworded.
#[tokio::test]
async fn a_digest_never_stores_more_points_than_the_limit() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        let first = ["a", "b", "c", "d", "e", "f", "g"];
        d.cut(&first, "g").await;
        let whole = ["a", "b", "c", "d", "e", "f", "7"];
        d.store.refuse(TASKS);
        let reworded = ["1", "2", "3", "4", "5", "6", "7"];
        assert!(d.submit(&reworded).await.is_err());
        assert_eq!(d.stored().await?, whole);
        let moved = ["b", "c", "d", "e", "f", "7", "new"];
        let done = d.submit(&moved).await?;
        assert_eq!(done.state, State::Completed);
        assert_eq!(d.stored().await?, whole);
        d.s.stop().await
    })
    .await
}

/// A writer chooses the ID of its event, and could choose that of a point.
#[tokio::test]
async fn a_point_whose_id_is_taken_is_stored_under_another() -> Result {
    on_both(async |store| {
        let d = Digest::claimed(store).await?;
        let taken = note(senator("worker"), "mine").with_id(d.id(0));
        d.s.1.append(taken).await?;
        let memory = json!([d.draft("a", &[]), d.draft("b", &[])]);
        d.store.refuse(TASKS);
        assert!(d.send(json!([]), memory.clone()).await.is_err());
        assert_eq!(d.stored().await?, ["a", "b"]);
        // Both are found again, though the first number is not theirs.
        let done = d.send(json!([]), memory).await?;
        assert_eq!(done.state, State::Completed);
        assert_eq!(d.stored().await?, ["a", "b"]);
        d.s.stop().await
    })
    .await
}
