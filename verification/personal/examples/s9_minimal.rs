//! Minimal Senate S9 consumer: one default and one tenure-bound personal grant.
//!
//! Synthetic principal and sessions on a disposable SQLite file. Run from
//! `verification/personal` with `cargo run --locked --example s9_minimal`.
//! The host keeps its own receipt of each grant ID, kind and terms. A listing
//! and a receipt are readings, never authority: check a fresh permit before work.
use chrono::Utc;
use personal_consumer::{Host, Result, grant, open, prepare};
use sins::{
    Event,
    engine::{
        host::{
            ops::secretary_work::{dispatch, issue_grant, issue_tenure_grant, list_grants},
            procedure::invoke,
        },
        procedure::{PutChair, ReadDelegation},
    },
    secretary_work::SecretaryGrant,
};

/// The check to run immediately before starting work for a root.
async fn may_start(h: &Host, e: &Event) -> Result<bool> {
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
        let worker = e.to[0].as_senator().unwrap();
        p.allows(e, worker, &person.into_name(), Utc::now())
    }))
}

async fn seat_chair(h: &Host, g: &SecretaryGrant, chair: &str) -> Result<()> {
    let ctx = &h.requests;
    let person = h.local.as_ref().unwrap().identify(ctx)?;
    let change = PutChair {
        committee: g.committee.clone(),
        senator: chair.parse()?,
        acted_by: None,
    };
    invoke(ctx, &person, None, change).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let h = open(&format!("sqlite:{}", dir.path().join("s9.db").display())).await?;
    let ctx = &h.requests;
    let person = h.local.as_ref().unwrap().identify(ctx)?;
    let plain = SecretaryGrant {
        max_requests: 2,
        ..grant()
    };
    let bound = SecretaryGrant {
        max_requests: 2,
        ..grant()
    };
    // Seats the sessions, explicitly appoints `lead` as Chair and appoints
    // the Secretary session. A tenure-bound grant needs an explicit Chair.
    prepare(&h, &plain).await?;

    // The person confirmed both grants. Persist the receipts first, then issue.
    issue_grant(ctx, &person, plain.clone()).await?;
    issue_tenure_grant(ctx, &person, bound.clone()).await?;
    println!("listed: {}", list_grants(ctx, &person).await?.len());

    for g in [&plain, &bound] {
        let root = dispatch(ctx, &person, &g.secretary, &g.id, 0, "review".into()).await?;
        println!(
            "slot 0 root {} may start: {}",
            root.seq,
            may_start(&h, &root).await?
        );
    }

    // A -> B -> A. Old roots lose their permits either way.
    seat_chair(&h, &plain, "claude-assistant").await?;
    seat_chair(&h, &plain, "lead").await?;

    // The default grant's unused slot works again under the returning Chair,
    // as in 0.4.0. The tenure-bound grant stays void for good.
    let reused = dispatch(ctx, &person, &plain.secretary, &plain.id, 1, "next".into()).await?;
    println!(
        "default slot 1 may start: {}",
        may_start(&h, &reused).await?
    );
    let refused = dispatch(ctx, &person, &bound.secretary, &bound.id, 1, "next".into()).await;
    println!(
        "tenure slot 1: {}",
        refused.map(|_| 200).unwrap_or_else(|e| e.status())
    );
    // Still listed: a listing does not say a grant is usable.
    println!(
        "listed after A->B->A: {}",
        list_grants(ctx, &person).await?.len()
    );
    h.runtime.shutdown().await?;
    Ok(())
}
