//! Only the owning Senate keeps a session open. Adjournment also awaits the log lease.
use futures::{FutureExt, StreamExt};
use sins::{
    Address, Charter, CommitteeId, Credentials, Kernel, Kind, NewEvent, Organization, Senate,
};

fn note(room: &CommitteeId) -> NewEvent {
    NewEvent::new(
        room.clone(),
        Kind::Note,
        Address::Senator("alice".parse().unwrap()),
        "minutes",
    )
}

#[tokio::test]
async fn leaving_scope_closes_retained_handles_before_an_unread_frame()
-> Result<(), Box<dyn std::error::Error>> {
    let alice = Credentials::generate()?;
    let room = "ios".parse()?;
    let (client, observer, mut stream) = {
        let charter: Charter = Senate::charter("demo").person("alice", &alice);
        let senate: Senate = charter.convene().await?;
        let client = senate.client();
        let observer = senate.observer(None, false);
        let event = client.append(&alice, note(&room)).await?.event;
        assert_eq!(observer.get(&room, event.seq).await?, Some(event));
        let stream = client
            .subscribe(&alice, &room, Default::default(), false)
            .await?;
        (client, observer, stream)
    };
    // Stop is synchronous even if the actors have not yet completed teardown.
    assert!(matches!(stream.next().now_or_never(), Some(None)));
    assert_eq!(
        client
            .append(&alice, note(&room))
            .await
            .unwrap_err()
            .status(),
        503
    );
    assert!(observer.head(&room).await.is_err());
    Ok(())
}

#[tokio::test]
async fn adjourn_releases_sqlite_even_with_a_retained_client()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("session.sqlite");
    let alice = Credentials::generate()?;
    let room = "ios".parse()?;
    let old: Organization = Senate::charter("demo")
        .person("alice", &alice)
        .sqlite(&file);
    let senate: Kernel = old.convene().await?;
    let client = senate.client();
    let epoch = client.me(&alice).await?.epoch;
    let event = client.append(&alice, note(&room)).await?.event;
    senate.adjourn().await?;

    let charter: Charter = Organization::new("demo")
        .person("alice", &alice)
        .sqlite(&file);
    let next: Senate = charter.start().await?;
    assert_eq!(client.me(&alice).await.unwrap_err().status(), 503);
    assert_eq!(next.client().me(&alice).await?.epoch, epoch);
    let page = next
        .client()
        .events(&alice, &room, Default::default())
        .await?;
    assert!(page.events.contains(&event));
    next.shutdown().await?;
    Ok(())
}
