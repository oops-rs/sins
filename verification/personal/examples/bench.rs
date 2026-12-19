//! Sequential, warm public calls on one growing log per store.
//! cargo run --release --locked --example bench -- 300 > samples.csv
use chrono::Utc;
use personal_consumer::{Result, delegate, grant, open, prepare};
use sins::engine::{
    host::{
        ops::secretary_work::{dispatch, issue_grant},
        procedure::invoke,
    },
    procedure::ReadDelegation,
};
use std::time::Instant;

const WARMUP: u32 = 20;

async fn measure(store: &str, url: &str, samples: u32) -> Result<()> {
    let h = open(url).await?;
    let mut g = grant();
    g.max_requests = samples.checked_add(WARMUP).ok_or("too many samples")?;
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    issue_grant(ctx, &owner, g.clone()).await?;
    let mut rows = Vec::new();
    for slot in 0..g.max_requests {
        let body = String::from("review");
        let start = Instant::now();
        let root = dispatch(ctx, &owner, &g.secretary, &g.id, slot, body).await?;
        let root_ns = start.elapsed().as_nanos();

        let command = delegate(&g, root.seq);
        let start = Instant::now();
        let receipt = invoke(ctx, &owner, None, command).await?;
        let child_ns = start.elapsed().as_nanos();
        assert!(!receipt.duplicate);

        let mut ns = [0; 2];
        for (time, event) in ns.iter_mut().zip([&root, &receipt.event]) {
            let query = ReadDelegation(g.committee.clone(), event.seq);
            let start = Instant::now();
            let permit = invoke(ctx, &owner, None, query).await?;
            *time = start.elapsed().as_nanos();
            let permit = permit.ok_or("missing live permit")?;
            assert!(permit.allows(event, &permit.seat, &g.principal, Utc::now()));
            assert_eq!(permit.grant_id, root.id);
        }
        if slot >= WARMUP {
            rows.push((slot - WARMUP, root_ns, child_ns, ns));
        }
    }
    h.runtime.shutdown().await?;
    for (sample, root, child, [rp, cp]) in rows {
        println!("{store},{sample},{root},{child},{rp},{cp}");
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let samples = std::env::args()
        .nth(1)
        .map(|n| n.parse::<u32>())
        .transpose()?
        .unwrap_or(300);
    if samples == 0 {
        return Err("expected a positive sample count".into());
    }
    println!("store,sample,root_ns,child_ns,root_permit_ns,child_permit_ns");
    measure("memory", "memory:", samples).await?;
    let temp = tempfile::tempdir()?;
    let url = format!("sqlite:{}", temp.path().join("history.db").display());
    measure("sqlite", &url, samples).await
}
