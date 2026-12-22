//! An independent adapter using only the published host surface.
use chrono::Utc;
use personal_consumer::{Host, Result, appoint, delegate, grant, open, open_with_limit, prepare};
use sins::{
    Event,
    engine::{
        host::{
            ops::secretary_work::{dispatch, issue_grant, list_grants, revoke_grant},
            procedure::invoke,
        },
        procedure::{ReadDelegation, ReadEvents},
    },
    secretary_work::SecretaryGrant,
};

async fn allowed(h: &Host, e: &Event) -> Result<bool> {
    let ctx = &h.requests;
    let person = h.local.as_ref().unwrap().identify(ctx)?;
    let permit = invoke(
        ctx,
        &person,
        None,
        ReadDelegation(e.committee.clone(), e.seq),
    )
    .await?;
    Ok(permit.is_some_and(|p| {
        p.allows(
            e,
            e.to[0].as_senator().unwrap(),
            &person.into_name(),
            Utc::now(),
        )
    }))
}

#[tokio::test]
async fn a_revocation_reaches_every_slot_but_only_its_committee_grant() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("test.db").display());
    let ios = SecretaryGrant {
        max_requests: 2,
        ..grant()
    };
    let web = SecretaryGrant {
        committee: "web".parse()?,
        ..grant()
    };
    let h = open(&url).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let mut work = Vec::new();
    for g in [&ios, &web] {
        prepare(&h, g).await?;
        issue_grant(ctx, &owner, g.clone()).await?;
        for slot in 0..g.max_requests {
            let root = dispatch(ctx, &owner, &g.secretary, &g.id, slot, "review".into()).await?;
            let child = invoke(ctx, &owner, None, delegate(g, root.seq))
                .await?
                .event;
            assert!(allowed(&h, &root).await? && allowed(&h, &child).await?);
            work.extend([root, child]);
        }
    }
    revoke_grant(ctx, &owner, &ios.id).await?;
    h.runtime.shutdown().await?;
    let h = open(&url).await?;
    for e in &work {
        assert_eq!(allowed(&h, e).await?, e.committee == web.committee);
    }
    let owner = h.local.as_ref().unwrap().identify(&h.requests)?;
    assert_eq!(
        list_grants(&h.requests, &owner).await?,
        std::slice::from_ref(&web)
    );
    appoint(&h, &web, false).await?;
    h.runtime.shutdown().await?;
    let h = open(&url).await?;
    appoint(&h, &web, true).await?;
    let owner = h.local.as_ref().unwrap().identify(&h.requests)?;
    assert!(list_grants(&h.requests, &owner).await?.is_empty());
    for e in &work {
        assert!(!allowed(&h, e).await?);
    }
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn policy_changes_affect_only_new_slots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("test.db").display());
    let g = SecretaryGrant {
        max_requests: 2,
        ..grant()
    };
    let h = open_with_limit(&url, 0).await?;
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    issue_grant(ctx, &owner, g.clone()).await?;
    let original = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "review".into()).await?;
    assert!(allowed(&h, &original).await?);
    h.runtime.shutdown().await?;
    let h = open_with_limit(&url, 1).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let retry = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "review".into()).await?;
    assert_eq!(retry, original);
    assert!(
        invoke(ctx, &owner, None, delegate(&g, retry.seq))
            .await
            .is_err()
    );
    let fresh = dispatch(ctx, &owner, &g.secretary, &g.id, 1, "review".into()).await?;
    let child = invoke(ctx, &owner, None, delegate(&g, fresh.seq))
        .await?
        .event;
    assert!(allowed(&h, &child).await?);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_promotion_invalidates_an_outstanding_permit() -> Result<()> {
    let h = open("memory:").await?;
    let g = grant();
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    issue_grant(ctx, &owner, g.clone()).await?;
    let root = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "review".into()).await?;
    let command = delegate(&g, root.seq);
    let child = invoke(ctx, &owner, None, command.clone()).await?.event;
    let retry = invoke(ctx, &owner, None, command.clone()).await?;
    assert!(retry.duplicate);
    assert_eq!(retry.event, child);
    let second = SecretaryGrant {
        secretary: child.to[0].as_senator().unwrap().clone(),
        ..grant()
    };
    appoint(&h, &second, true).await?;
    assert!(allowed(&h, &child).await?);
    issue_grant(ctx, &owner, second).await?;
    assert!(!allowed(&h, &child).await?);
    assert!(invoke(ctx, &owner, None, command).await.is_err());
    let page = invoke(
        ctx,
        &owner,
        None,
        ReadEvents(g.committee.clone(), Default::default()),
    )
    .await?;
    assert!(!page.has_more);
    assert_eq!(
        page.events
            .iter()
            .filter(
                |e| e.thread == Some(root.seq) && e.meta.contains_key(sins::meta::DELEGATION_USAGE)
            )
            .count(),
        1
    );
    assert!(allowed(&h, &root).await?);
    h.runtime.shutdown().await?;
    Ok(())
}
