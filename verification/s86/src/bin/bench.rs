//! `bench ordinary|personal|tenure|list memory|sqlite SAMPLES time|count`. One mode, one
//! store and one growing log per process, so peak RSS belongs to one mode.
//! `time` runs on the plain store. `count` uses the wrapper and is not timed.
use s86_consumer::{ALICE, App, Result, grant, open, probe::Probe};
use sins::{
    Event,
    secretary_work::SecretaryGrant,
    storage::{LogStore, MemoryStore, SqliteStore},
};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

const WARMUP: u32 = 20;

/// User and system CPU of the whole process in microseconds.
#[allow(unsafe_code)]
fn cpu() -> (i64, i64) {
    // SAFETY: getrusage fills the zeroed struct and keeps no reference.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
        usage
    };
    let us = |t: libc::timeval| t.tv_sec * 1_000_000 + i64::from(t.tv_usec);
    (us(usage.ru_utime), us(usage.ru_stime))
}

#[derive(Default)]
struct Record {
    ns: BTreeMap<&'static str, Vec<u64>>,
    calls: BTreeMap<&'static str, Vec<BTreeMap<&'static str, u64>>>,
}

struct Run {
    app: App,
    probe: Option<Arc<Probe>>,
    record: Record,
}

macro_rules! step {
    ($run:ident, $name:literal, $call:expr) => {{
        if let Some(probe) = &$run.probe {
            probe.take();
        }
        let start = Instant::now();
        let out = $call.await?;
        let ns = start.elapsed().as_nanos() as u64;
        match &$run.probe {
            Some(p) => $run.record.calls.entry($name).or_default().push(p.take()),
            None => $run.record.ns.entry($name).or_default().push(ns),
        }
        out
    }};
}

impl Run {
    /// Submit, obtain authority, delegate one child and check its permit.
    async fn ordinary(&mut self) -> Result<()> {
        let root = step!(self, "submit", self.app.request("ios", "review"));
        step!(self, "approve", self.app.approve(&root));
        self.finish(&root).await
    }

    async fn personal(&mut self, g: &SecretaryGrant, slot: u32) -> Result<()> {
        let root = step!(self, "submit", self.app.dispatch(g, slot, "review"));
        step!(self, "root_permit", self.app.live(&root));
        self.finish(&root).await
    }

    async fn finish(&mut self, root: &Event) -> Result<()> {
        let child = step!(self, "delegate", self.app.delegate(root));
        let live = step!(self, "child_permit", self.app.live(&child));
        if live {
            Ok(())
        } else {
            Err("child permit is not live".into())
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [mode, backend, samples, kind] = &args[..] else {
        return Err(
            "usage: bench ordinary|personal|tenure|list memory|sqlite SAMPLES time|count".into(),
        );
    };
    let samples: u32 = samples.parse()?;
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn LogStore> = match backend.as_str() {
        "memory" => Arc::new(MemoryStore::new()),
        "sqlite" => Arc::new(SqliteStore::open(dir.path().join("log.db")).await?),
        _ => return Err("unknown store".into()),
    };
    let probe = match kind.as_str() {
        "time" => None,
        "count" => Some(Probe::new(store.clone()).await?),
        _ => return Err("unknown kind".into()),
    };
    let engine = probe.clone().map_or(store, |p| p as Arc<dyn LogStore>);
    let app = open(engine, ALICE, 8).await?;
    app.seat("ios").await?;
    let mut g = grant("ios");
    g.max_requests = WARMUP + samples;
    app.appoint(&g, true).await?;
    match mode.as_str() {
        #[cfg(feature = "tenure")]
        "tenure" => {
            let bind = sins::engine::host::ops::secretary_work::issue_tenure_grant;
            Box::pin(bind(app.ctx(), &app.local(), g.clone())).await?;
        }
        _ => app.issue(&g).await?,
    }
    let mut run = Run {
        app,
        probe,
        record: Record::default(),
    };
    let (mut before, mut started) = (cpu(), Instant::now());
    for slot in 0..g.max_requests {
        if slot == WARMUP {
            run.record = Record::default();
            (before, started) = (cpu(), Instant::now());
        }
        match mode.as_str() {
            "ordinary" => Box::pin(run.ordinary()).await?,
            "personal" => Box::pin(run.personal(&g, slot)).await?,
            #[cfg(feature = "tenure")]
            "tenure" => Box::pin(run.personal(&g, slot)).await?,
            #[cfg(feature = "query")]
            "list" => {
                let me = run.app.local();
                let list = sins::engine::host::ops::secretary_work::list_grants;
                let held = step!(run, "list", list(run.app.ctx(), &me));
                assert_eq!(held.len(), 1);
            }
            _ => return Err("mode unavailable in this build".into()),
        }
    }
    let wall = started.elapsed().as_micros() as u64;
    let after = cpu();
    run.app.stop().await?;
    if let Some(probe) = &run.probe {
        probe.close().await;
    }
    println!(
        "{}",
        serde_json::json!({
            "mode": mode, "store": backend, "samples": samples, "warmup": WARMUP,
            "ns": run.record.ns, "calls": run.record.calls, "loop_wall_us": wall,
            "loop_user_us": after.0 - before.0, "loop_sys_us": after.1 - before.1,
        })
    );
    Ok(())
}
