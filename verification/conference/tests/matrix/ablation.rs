use super::*;
use sins::{Kind, NewEvent, engine::procedure::AppendEvent};

sample!(intent, |app| {
    // Even a durable, exclusive host reservation has the same state
    // before a call and after a lost response.
    let key = "consumer:pending";
    let intent = json!({"request":request()});
    assert!(app.log.insert_registry(key, intent.clone()).await.unwrap());
    app.counts("pending before call", &[]).await;
    let lost = app.plain(request()).await;
    assert_eq!(
        app.log.registry_value(key).await.unwrap(),
        Some(intent.clone())
    );
    assert!(!app.log.insert_registry(key, intent).await.unwrap());
    app.counts("pending after call", &[FULL]).await;
    assert_ne!(lost.id, app.plain(request()).await.id);
    app.counts("resume pending", &[FULL, FULL]).await;
});

sample!(linked_threads, |app| {
    let first = app.plain(request()).await;
    let second = app.plain(request()).await;
    assert_ne!(first.id, second.id);
    let visible = app.list("bob").await;
    assert_eq!(visible.len(), 2);
    assert!(
        visible
            .iter()
            .all(|s| s.linked_threads == request().linked_threads)
    );
    // A synthetic marker would also be copied into the other committee.
    let beta: Vec<_> = app
        .events()
        .await
        .into_iter()
        .filter(|e| e.committee.as_str() == "beta" && e.meta.contains_key(meta::CONFERENCE_INVITE))
        .collect();
    assert_eq!(beta.len(), 2);
    for e in beta {
        assert_eq!(
            e.meta[meta::CONFERENCE_INVITE]["linked_threads"],
            json!(request().linked_threads)
        );
    }
    app.counts("same links", &[FULL, FULL]).await;
});

sample!(topic_lookup, |app| {
    let barrier = tokio::sync::Barrier::new(2);
    let find_or_create = || async {
        let found = app
            .list("alice")
            .await
            .into_iter()
            .find(|r| r.topic == request().topic);
        barrier.wait().await;
        match found {
            Some(room) => room,
            None => app.plain(request()).await,
        }
    };
    let (a, b) = tokio::join!(find_or_create(), find_or_create());
    assert_ne!(a.id, b.id);
    assert_eq!(
        app.list("alice")
            .await
            .iter()
            .filter(|r| r.topic == request().topic)
            .count(),
        2
    );
    app.counts("both looked before either created", &[FULL, FULL])
        .await;
});

sample!(event_ids, |app| {
    let note = NewEvent::new(
        "alpha".parse().unwrap(),
        Kind::Note,
        "senator::desk".parse().unwrap(),
        "synthetic intent",
    );
    let who = app.person("alice");
    let write = || {
        Box::pin(invoke(
            &app.host.requests,
            &who,
            None,
            AppendEvent(note.clone()),
        ))
    };
    let first = write().await.unwrap();
    let retry = write().await.unwrap();
    assert!(!first.duplicate && retry.duplicate);
    assert_eq!(first.event, retry.event);
    app.plain(request()).await;
    app.plain(request()).await;
    let ids: Vec<_> = app
        .events()
        .await
        .into_iter()
        .filter(|e| e.committee.as_str() == "alpha" && e.meta.contains_key(meta::CONFERENCE_INVITE))
        .map(|e| e.id)
        .collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    app.counts("log dedup", &[FULL, FULL]).await;
});

sample!(unknown_key_field, |app| {
    let mut body = json!(request());
    body["key"] = json!("attempt-1");
    for _ in 0..2 {
        let parsed: CreateConferenceRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(parsed, request());
        app.plain(parsed).await;
    }
    app.counts("ignored key", &[FULL, FULL]).await;
});
