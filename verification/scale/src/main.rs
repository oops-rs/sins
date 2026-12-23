//! How a server's cost grows with its committees, events and past chairs.
//! See README.md. Synthetic identities, and temporary stores unless
//! `--store` names one to keep.
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::json;
use sins::{
    Address, Admin, Administration, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, StatusPayload, StatusState,
    api::{AppointChair, Heartbeat, SetSecretaryScope, ThreadsQuery},
    engine::{
        Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::roles::{appoint_chair, set_secretary_scope},
            procedure::invoke,
        },
        procedure::{
            AppendEvent, DocketRole, GetChair, Procedure, ReadDelegation, ReadDocket, ReadThreads,
            SendHeartbeat,
        },
    },
    meta,
    storage::{self, LogStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The two committees with seated agents and appointed chairs. The others
/// only hold events.
const STAFFED: [&str; 2] = ["ios", "web"];
const AGENTS: [&str; 5] = ["clerk", "ios-lead", "web-lead", "next", "worker"];
const BODY: &str = "please review this change and report back with the tests you ran";

struct Options {
    committees: usize,
    events: usize,
    appointments: usize,
    settle: u64,
    store: Option<PathBuf>,
}

impl Options {
    fn parse() -> Result<Self> {
        let mut options = Self {
            committees: 100,
            events: 100_000,
            appointments: 20,
            settle: 5,
            store: None,
        };
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            let value = args.next().ok_or(format!("{flag} needs a value"))?;
            match flag.as_str() {
                "--committees" => options.committees = value.parse()?,
                "--events" => options.events = value.parse()?,
                "--appointments" => options.appointments = value.parse()?,
                "--settle" => options.settle = value.parse()?,
                "--store" => options.store = Some(value.into()),
                _ => return Err(format!("unknown option {flag}; see README.md").into()),
            }
        }
        if options.committees < STAFFED.len() {
            return Err("--committees must be at least 2".into());
        }
        Ok(options)
    }
}

fn main() -> Result {
    let runtime = tokio::runtime::Runtime::new()?;
    // Seeding happens in another process, so its memory is not counted.
    if let Ok(path) = std::env::var("SCALE_SEED") {
        return runtime.block_on(seed(Path::new(&path), &Options::parse()?));
    }
    let options = Options::parse()?;
    let temporary = tempfile::tempdir()?;
    let seeded = options
        .store
        .clone()
        .unwrap_or_else(|| temporary.path().join("seeded.db"));
    if !seeded.exists() {
        let status = Command::new(std::env::current_exe()?)
            .args(std::env::args_os().skip(1))
            .env("SCALE_SEED", &seeded)
            .status()?;
        if !status.success() {
            return Err("seeding failed".into());
        }
    }
    // Measuring writes, so it works on a copy.
    let copy = temporary.path().join("measured.db");
    std::fs::copy(&seeded, &copy)?;
    runtime.block_on(measure(&copy, &options))
}

async fn seed(path: &Path, options: &Options) -> Result {
    let started = Instant::now();
    let senate = Senate::open(path).await?;
    for committee in STAFFED {
        for agent in AGENTS {
            senate.send(event(committee, agent, Kind::Note)).await?;
            senate.beat(committee, agent).await?;
        }
    }
    senate.admin.set_appointed_authority(true).await?;
    senate.cover_staffed().await?;
    for i in 0..options.appointments {
        let chair = ["next", "ios-lead"][i % 2];
        senate.appoint("ios", chair).await?;
    }
    senate.appoint("ios", "ios-lead").await?;
    senate.appoint("web", "web-lead").await?;
    senate.host.runtime.shutdown().await?;

    // Written to the store directly: a request, its answer and its end.
    let store = connect(path).await?;
    let threads = options.events / options.committees / 3;
    for i in 0..options.committees {
        let committee = match STAFFED.get(i) {
            Some(name) => (*name).to_owned(),
            None => format!("c{i}"),
        };
        for _ in 0..threads {
            let request = event(&committee, "ios-lead", Kind::Request).to(senator("worker"));
            let root = store.append(request).await?.event.seq;
            store
                .append(event(&committee, "worker", Kind::Answer).in_thread(root))
                .await?;
            let archived = json!(StatusPayload::new(StatusState::Archived));
            let status = event(&committee, "ios-lead", Kind::Status).in_thread(root);
            store
                .append(status.with_meta(meta::STATUS, archived))
                .await?;
        }
    }
    store.close().await?;
    println!(
        "seeded {} committees, {} events, {} past appointments in {:.0} s",
        options.committees,
        threads * 3 * options.committees,
        options.appointments,
        started.elapsed().as_secs_f64(),
    );
    Ok(())
}

async fn measure(path: &Path, options: &Options) -> Result {
    let started = Instant::now();
    let senate = Senate::open(path).await?;
    println!(
        "{:<28} {:>6.2} s",
        "startup",
        started.elapsed().as_secs_f64()
    );
    for committee in STAFFED {
        for agent in AGENTS {
            senate.beat(committee, agent).await?;
        }
    }
    // The first watchdog pass reads every committee after the server opens.
    tokio::time::sleep(Duration::from_secs(options.settle)).await;
    println!("{:<28} {:>6} MB", "memory after startup", resident_mb()?);

    println!("{:<28} {:>9} {:>9}", "", "median", "p95");
    let note = || senate.send(event("ios", "worker", Kind::Note));
    time("note", 200, note).await?;
    let across = || {
        let request = event("ios", "ios-lead", Kind::Request);
        senate.send(request.with_meta(meta::INTENDED, "web::chair".into()))
    };
    time("request to another committee", 100, across).await?;

    let request = event("ios", "ios-lead", Kind::Request).to(senator("worker"));
    let work = senate.send(request).await?;
    let permit = async || {
        let permit = senate.call(ReadDelegation(at("ios"), work.seq)).await?;
        permit.map(drop).ok_or_else(|| "no permit".into())
    };
    time("permit", 100, permit).await?;
    time("chair", 50, || senate.call(GetChair(at("ios")))).await?;
    let all: ThreadsQuery = serde_json::from_value(json!({}))?;
    let board = || senate.call(ReadThreads(at("ios"), all.clone()));
    time("task board", 20, board).await?;
    let docket = || senate.call(ReadDocket(at("ios"), DocketRole::Chair));
    time("docket", 20, docket).await?;
    println!("{:<28} {:>6} MB", "memory after reads", resident_mb()?);
    senate.host.runtime.shutdown().await?;
    Ok(())
}

/// Runs `call` one at a time and prints how long it took.
async fn time<T>(name: &str, runs: usize, call: impl AsyncFn() -> Result<T>) -> Result {
    let mut millis = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = Instant::now();
        call().await?;
        millis.push(started.elapsed().as_secs_f64() * 1e3);
    }
    millis.sort_by(f64::total_cmp);
    let (median, p95) = (millis[runs / 2], millis[runs * 95 / 100]);
    println!("{name:<28} {median:>6.2} ms {p95:>6.2} ms");
    Ok(())
}

fn resident_mb() -> Result<u64> {
    let pid = std::process::id().to_string();
    let ps = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()?;
    Ok(String::from_utf8(ps.stdout)?.trim().parse::<u64>()? / 1024)
}

struct Senate {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
}

impl Senate {
    async fn open(path: &Path) -> Result<Self> {
        let alice = Name::new("alice")?;
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone())],
            agents: AGENTS
                .map(|agent| SeatedAgent::new(seat(agent), alice.clone()))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(alice.clone(), "synthetic");
        let mut config = ServerConfig::new(roster, vec![token]);
        config.owners = vec![alice.clone()];
        let (host, admin) = assembly::launch(
            Server::builder(config, connect(path).await?),
            Administration::ServicesAndGovernance,
            Some(alice.clone()),
            [alice].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, admin })
    }

    /// The person at the server's own machine, who may appoint.
    fn local(&self) -> Result<host::ops::Person> {
        let local = self.host.local.as_ref().ok_or("no local person")?;
        Ok(local.identify(&self.host.requests)?)
    }

    async fn call<P: Procedure>(&self, procedure: P) -> Result<P::Output> {
        let context = &self.host.requests;
        let alice = self.host.managed[&Name::new("alice")?].identify(context)?;
        Ok(Box::pin(invoke(context, &alice, None, procedure)).await?)
    }

    async fn send(&self, event: NewEvent) -> Result<Event> {
        Ok(self.call(AppendEvent(event)).await?.event)
    }

    async fn beat(&self, committee: &str, agent: &str) -> Result {
        let beat: Heartbeat =
            serde_json::from_value(json!({"agent": agent, "sessions": 1, "cursor": 0}))?;
        self.call(SendHeartbeat(at(committee), beat)).await?;
        Ok(())
    }

    async fn appoint(&self, committee: &str, chair: &str) -> Result {
        let change = AppointChair {
            id: EventId::new(),
            committee: at(committee),
            senator: seat(chair),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        appoint_chair(&self.host.requests, &self.local()?, change).await?;
        Ok(())
    }

    /// Makes `clerk` the secretary of the staffed committees, so that one
    /// may send the other's chair a request.
    async fn cover_staffed(&self) -> Result {
        let change = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat("clerk"),
            committees: STAFFED.map(at).into(),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        set_secretary_scope(&self.host.requests, &self.local()?, change).await?;
        Ok(())
    }
}

async fn connect(path: &Path) -> Result<Arc<dyn LogStore>> {
    Ok(storage::connect(&format!("sqlite:{}", path.display())).await?)
}

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).expect("a synthetic committee")
}

fn seat(name: &str) -> SenatorName {
    name.parse().expect("a synthetic senator")
}

fn senator(name: &str) -> Address {
    Address::senator(&seat(name))
}

fn event(committee: &str, from: &str, kind: Kind) -> NewEvent {
    NewEvent::new(at(committee), kind, senator(from), BODY)
}
