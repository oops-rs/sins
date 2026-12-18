#![cfg(feature = "host")]
//! An adapter gets only the identities selected while assembling its own runtime.
use sins::engine::{Server, ServerConfig, ServerError, host};
use sins::{Name, Principal, RosterConfig};
use std::collections::BTreeSet;

async fn start(name: &Name) -> Result<host::Hosted<(), ()>, ServerError> {
    let config = ServerConfig::new(
        RosterConfig {
            principals: vec![Principal::new(name.clone())],
            ..Default::default()
        },
        vec![sins::engine::TokenConfig::with_token(
            name.clone(),
            "test-only",
        )],
    );
    let store = sins::storage::connect("memory:").await?;
    host::launch(
        Server::builder(config, store),
        Some(name.clone()),
        BTreeSet::from([name.clone()]),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await
}

#[tokio::test]
async fn local_authority_is_scoped_to_its_engine_and_does_not_follow_managed_owners()
-> Result<(), Box<dyn std::error::Error>> {
    let name = Name::new("alice")?;
    let a = start(&name).await?;
    let b = start(&name).await?;
    let local = a.local.as_ref().ok_or("no local identity")?;
    let managed = a.managed.get(&name).ok_or("no managed identity")?;
    let ctx = &a.requests;
    assert_eq!(managed.identify(ctx)?.into_name(), name);
    assert_eq!(local.identify(ctx)?.into_name(), name);
    assert!(matches!(local.identify(&b.requests),Err(e) if e.status()==401));
    assert!(matches!(managed.identify(&b.requests),Err(e) if e.status()==401));
    let issue = || sins::worker::Admin::Issue {
        worker: name.clone(),
        committees: BTreeSet::new(),
        desk_inbox: None,
    };
    // An invalid label gets to input validation only on the local route.
    assert!(
        matches!(host::ops::worker::admin(ctx,Some(local),issue()).await,Err(e) if e.status()==400)
    );
    assert!(
        matches!(host::ops::worker::admin(ctx,Some(managed),issue()).await,Err(e) if e.status()==404)
    );
    let ctx = a.requests.clone();
    a.runtime.shutdown().await?;
    assert!(local.identify(&ctx).is_err());
    b.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn host_requests_are_bound_to_one_engine_and_one_bearer_scope()
-> Result<(), Box<dyn std::error::Error>> {
    let name = Name::new("alice")?;
    let a = start(&name).await?;
    let b = start(&name).await?;
    let person = a.local.as_ref().unwrap().identify(&a.requests)?;
    assert_eq!(
        host::ops::me(&b.requests, &person, None)
            .await
            .unwrap_err()
            .status(),
        401
    );
    let read = || sins::engine::procedure::ReadEvents("demo".parse().unwrap(), Default::default());
    assert_eq!(
        host::procedure::invoke(&b.requests, &person, None, read())
            .await
            .unwrap_err()
            .status(),
        401
    );
    let bearer = host::auth::request(async {
        let who = host::ops::identify(&a.requests, Some("test-only")).await?;
        host::ops::me(&a.requests, &who, None).await?;
        Ok::<_, sins::engine::ApiFailure>(who)
    })
    .await?;
    assert_eq!(
        host::ops::me(&a.requests, &bearer, None)
            .await
            .unwrap_err()
            .status(),
        401
    );
    host::auth::request(async {
        let _current = host::ops::identify(&a.requests, Some("test-only")).await?;
        assert_eq!(
            host::procedure::invoke(&a.requests, &bearer, None, read())
                .await
                .unwrap_err()
                .status(),
            401
        );
        assert_eq!(
            host::ops::me(&a.requests, &bearer, None)
                .await
                .unwrap_err()
                .status(),
            401
        );
        Ok::<_, sins::engine::ApiFailure>(())
    })
    .await?;
    let view = &a.observer;
    let allowed = BTreeSet::from(["one".parse()?]);
    let scoped = view.reader(Some(&allowed), false).unwrap();
    let committee = "two".parse()?;
    assert!(scoped.read(&committee, sins::Seq::ZERO, 10).await.is_err());
    assert!(scoped.head(&committee).await.is_err());
    assert!(scoped.office().is_none());
    let reader = view.reader(None, false).unwrap();
    let ctx = a.requests.clone();
    a.runtime.shutdown().await?;
    assert!(view.reader(None, false).is_none());
    assert!(reader.head(&committee).await.is_err());
    assert!(host::ops::me(&ctx, &person, None).await.is_err());
    b.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn an_existing_reader_loses_access_when_a_committee_becomes_private()
-> Result<(), Box<dyn std::error::Error>> {
    use sins::{Address, CommitteeId, EventId, Kind, NewEvent, Seq};
    let alice = Name::new("alice")?;
    let config = ServerConfig::new(
        RosterConfig {
            principals: vec![Principal::new(alice.clone())],
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        },
        vec![],
    );
    let server = host::launch(
        Server::builder(config, sins::storage::connect("memory:").await?),
        Some(alice.clone()),
        BTreeSet::new(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?;
    let ctx = &server.requests;
    let owner = server.local.as_ref().ok_or("no owner")?;
    let id: CommitteeId = "demo".parse()?;
    let reader = server.observer.reader(None, false).ok_or("no reader")?;
    let mut changes = server.observer.changes(None);
    let msg = NewEvent::new(id.clone(), Kind::Note, Address::senior(&alice), "synthetic");
    host::procedure::invoke(
        ctx,
        &owner.identify(ctx)?,
        None,
        host::procedure::Write(id.clone(), msg),
    )
    .await?;
    tokio::time::timeout(std::time::Duration::from_secs(5), changes.recv()).await??;
    assert_eq!(reader.read(&id, Seq::ZERO, 1).await?[0].body, "synthetic");
    host::ops::committee_seat::put_visibility(
        ctx.clone(),
        owner.identify(ctx)?,
        None,
        Ok("demo".into()),
        Ok(sins::api::SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        }),
    )
    .await?;
    assert!(reader.read(&id, Seq::ZERO, 1).await.is_err());
    assert!(reader.get(&id, Seq(1)).await.is_err());
    assert!(!reader.committees_by_archive().await?.0.contains(&id));
    server.runtime.shutdown().await?;
    Ok(())
}
