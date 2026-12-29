//! The opt-in lightweight build needs neither filesystem access nor a listener.
#![cfg(feature = "memory")]
use sins::prelude::*;

#[tokio::test]
async fn memory_sdk_retains_events_only_for_the_owner_lifetime()
-> Result<(), Box<dyn std::error::Error>> {
    let who = Credentials::generate()?;
    let open = || Senate::charter("demo").person("alice", &who).convene();
    let first = open().await?;
    let c = first.client();
    let room = CommitteeId::new("ios")?;
    let note = NewEvent::new(
        room.clone(),
        Kind::Note,
        Address::Senator("alice".parse()?),
        "hello",
    );
    let written = c.append(&who, note).await?.event;
    assert_eq!(
        c.events(&who, &room, Default::default()).await?.events,
        [written]
    );
    let epoch = c.me(&who).await?.epoch;
    first.adjourn().await?;
    let second = open().await?;
    assert_ne!(second.client().me(&who).await?.epoch, epoch);
    Ok(())
}

#[cfg(not(feature = "log"))]
#[tokio::test]
async fn disk_requests_fail_before_opening_files() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("ignored.db");
    let url = format!("sqlite:{}", file.display());
    let who = Credentials::generate()?;
    let result = Senate::charter("demo")
        .person("alice", &who)
        .sqlite(file)
        .convene()
        .await;
    assert!(result.is_err());
    assert!(sins::storage::connect(&url).await.is_err());
    assert!(sins::storage::inspect(&url).await.is_err());
    assert_eq!(dir.path().read_dir()?.count(), 0);
    Ok(())
}

/// Every agent of a person holds the person's token. A program that shows them
/// what they decide says so for that one call.
#[tokio::test]
async fn a_host_tells_a_person_from_their_token() -> Result<(), Box<dyn std::error::Error>> {
    use sins::{InPerson, api::code, meta, procedure::ResolveProposal};

    let alice = Credentials::generate()?;
    let open = |grant| {
        Senate::charter("demo")
            .person("alice", &alice)
            .agent("worker", "alice")
            .appoint_speaker("alice")
            .convene_administered(grant)
    };
    let (senate, admin) = open(Administration::Governance).await?;
    let client = senate.client();
    client.join_as_chair(&alice, "ios", "worker").await?;
    admin
        .set_in_person_actions(["publish".parse()?].into())
        .await?;

    let room = CommitteeId::new("ios")?;
    let effect = serde_json::json!({"v": 1, "title": "t", "resolution": "r", "effect":
        {"kind": "action", "spec": {"seat": "worker", "action": "publish"}}});
    let asks = NewEvent::new(
        room.clone(),
        Kind::Note,
        "senator::worker".parse()?,
        "please",
    );
    let root = client.append(&alice, asks.with_meta(meta::PROPOSAL, effect));
    let root = root.await?.event;
    let approve = || {
        let approve = serde_json::json!({"action": "approve", "expected_revision": root.id});
        ResolveProposal(
            room.clone(),
            root.seq,
            serde_json::from_value(approve).unwrap(),
        )
    };
    let refused = client.invoke(&alice, approve()).await.unwrap_err();
    assert_eq!((refused.status(), refused.code()), (403, code::IN_PERSON));
    let herself = admin.in_person(&alice, InPerson::Verified)?;
    let done = client.invoke(&herself, approve()).await?;
    assert_eq!(done.proposal.in_person, Some(InPerson::Verified));
    assert!(done.dispatch_seq.is_some());

    let (_other, admin) = open(Administration::Services).await?;
    assert!(admin.in_person(&alice, InPerson::Verified).is_err());
    Ok(())
}

#[tokio::test]
async fn embedded_subscription_keeps_conference_updates_and_checks_ownership()
-> Result<(), Box<dyn std::error::Error>> {
    use futures::StreamExt;
    use sins::{api::StreamQuery, engine::Frame};

    let owner = Credentials::generate()?;
    let peer = Credentials::generate()?;
    let senate = Senate::charter("demo")
        .person("alice", &owner)
        .person("bob", &peer)
        .agent("lead", "alice")
        .convene()
        .await?;
    let client = senate.client();
    let room = CommitteeId::new("ios")?;
    client.join_as_chair(&owner, "ios", "lead").await?;
    let query = StreamQuery {
        after: Seq::ZERO,
        senator: Some("lead".parse()?),
    };
    let denied = client.subscribe(&peer, &room, query.clone(), true).await;
    assert!(matches!(denied, Err(e) if e.status() == 403));
    let mut stream = client.subscribe(&owner, &room, query, true).await?;
    // An initial office snapshot can precede the conference list.
    let mut frame = stream.next().await;
    if matches!(frame, Some(Frame::Office(_))) {
        frame = stream.next().await;
    }
    assert!(matches!(frame, Some(Frame::Conferences(rows)) if rows.is_empty()));
    drop(stream);
    senate.adjourn().await?;
    Ok(())
}
