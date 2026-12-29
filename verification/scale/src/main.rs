//! How a server's cost grows with its committees, events, past chairs, open
//! streams, concurrent callers and agents.
//! See README.md. Synthetic identities, and temporary stores unless
//! `--store` names one to keep.
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

use futures::StreamExt;
use serde_json::json;
use sins::{
    Address, Admin, Administration, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    api::{AppointChair, Heartbeat, PendingQuery, SetSecretaryScope, StreamQuery, ThreadsQuery},
    engine::{
        Frame, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::{
                discovery::directory,
                me,
                roles::{appoint_chair, set_secretary_scope},
            },
            procedure::invoke,
        },
        procedure::{
            AppendEvent, DocketRole, GetChair, Procedure, ReadDelegation, ReadDocket, ReadPending,
            ReadThreads, SendHeartbeat, Subscribe,
        },
    },
    meta,
    storage::{self, LogStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The two committees with seated agents and appointed chairs. The others
/// only hold events.
const STAFFED: [&str; 2] = ["ios", "web"];
const AGENTS: [&str; 5] = ["clerk", "ios-lead", "web-lead", "next", "worker"];
/// Notes in each row of the table of streams and callers. A stream that falls
/// further behind than its buffer is closed, so this stays below it.
const NOTES: usize = 500;
const BODY: &str = "please review this change and report back with the tests you ran";

struct Options {
    committees: usize,
    events: usize,
    appointments: usize,
    settle: u64,
    streams: Vec<usize>,
    callers: Vec<usize>,
    roster: Vec<usize>,
    chain: bool,
    store: Option<PathBuf>,
}

impl Options {
    fn parse() -> Result<Self> {
        let mut options = Self {
            committees: 100,
            events: 100_000,
            appointments: 20,
            settle: 5,
            streams: vec![0, 1, 10, 50],
            callers: vec![1, 10, 50],
            roster: vec![10, 200, 1000],
            chain: false,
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
                "--streams" => options.streams = list(&value)?,
                "--callers" => options.callers = list(&value)?,
                "--roster" => options.roster = list(&value)?,
                "--chain" => options.chain = value.parse()?,
                "--store" => options.store = Some(value.into()),
                _ => return Err(format!("unknown option {flag}; see README.md").into()),
            }
        }
        if options.committees < STAFFED.len() {
            return Err("--committees must be at least 2".into());
        }
        let sizes = options.streams.iter().chain(&options.callers);
        if options.callers.contains(&0) || sizes.max() > Some(&NOTES) {
            return Err(format!("--streams and --callers go up to {NOTES}, callers from 1").into());
        }
        Ok(options)
    }
}

fn list(value: &str) -> Result<Vec<usize>> {
    Ok(value
        .split(',')
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?)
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
    runtime.block_on(async {
        measure(&copy, &options).await?;
        for &agents in &options.roster {
            let path = temporary.path().join(format!("{agents}.db"));
            measure_roster(&path, agents, &options).await?;
        }
        Ok(())
    })
}

async fn seed(path: &Path, options: &Options) -> Result {
    let started = Instant::now();
    let senate = Senate::open(path, 0).await?;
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
    let senate = Senate::open(path, 0).await?;
    println!(
        "{:<28} {:>6.2} s",
        "startup",
        started.elapsed().as_secs_f64()
    );
    senate.admin.set_command_chain(options.chain).await?;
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
    let waits = || senate.call(ReadPending(at("ios"), PendingQuery::default()));
    time("what waits", 20, waits).await?;
    time("me", 20, || senate.me()).await?;
    time("directory", 20, || senate.directory(None)).await?;
    time("directory of a committee", 20, || {
        senate.directory(Some("ios"))
    })
    .await?;
    let end = senate.send(event("web", "worker", Kind::Note)).await?.seq;
    let replay = async || {
        let mut follower = senate.follow("web", "worker", Seq::ZERO).await?;
        follower.reach(end).await
    };
    time("replay of web", 10, replay).await?;
    println!("{:<28} {:>6} MB", "memory after reads", resident_mb()?);

    let senate = Arc::new(senate);
    println!("{:<28} {:>9} {:>9} {:>9}", "", "median", "p95", "notes/s");
    for &streams in &options.streams {
        for &callers in &options.callers {
            let name = format!("{streams} streams, {callers} callers");
            crowd(&senate, &name, streams, callers).await?;
        }
    }
    stop(senate).await
}

/// The same calls on an empty store, in a Senate with `agents` more agents.
async fn measure_roster(path: &Path, agents: usize, options: &Options) -> Result {
    let senate = Arc::new(Senate::open(path, agents).await?);
    senate.admin.set_appointed_authority(true).await?;
    senate.admin.set_command_chain(options.chain).await?;
    for agent in AGENTS {
        senate.beat("ios", agent).await?;
    }
    println!("with {agents} more agents");
    let note = || senate.send(event("ios", "worker", Kind::Note));
    time("  note", 200, note).await?;
    let docket = || senate.call(ReadDocket(at("ios"), DocketRole::Speaker));
    time("  docket", 50, docket).await?;
    let (streams, callers) = (*options.streams.iter().max().unwrap_or(&0), 1);
    let name = format!("  {streams} streams, {callers} callers");
    crowd(&senate, &name, streams, callers).await?;
    stop(senate).await
}

async fn stop(senate: Arc<Senate>) -> Result {
    let senate = Arc::into_inner(senate).ok_or("the Senate is still in use")?;
    senate.host.runtime.shutdown().await?;
    Ok(())
}

/// Appends [`NOTES`] notes to `ios` from `callers` at once, while `streams`
/// named streams follow it. Prints how long one append took, and how many
/// notes per second had reached every stream.
async fn crowd(senate: &Arc<Senate>, name: &str, streams: usize, callers: usize) -> Result {
    let start = senate.send(event("ios", "worker", Kind::Note)).await?.seq;
    let mut followers = Vec::new();
    for i in 0..streams {
        followers.push(
            senate
                .follow("ios", AGENTS[i % AGENTS.len()], start)
                .await?,
        );
    }
    // Every stream has caught up before the first note.
    let ready = senate.send(event("ios", "worker", Kind::Note)).await?.seq;
    for follower in &mut followers {
        follower.reach(ready).await?;
    }
    let started = Instant::now();
    let mut tasks = Vec::new();
    for caller in 0..callers {
        let senate = senate.clone();
        let notes = NOTES / callers + usize::from(caller < NOTES % callers);
        tasks.push(tokio::spawn(async move {
            let mut millis = Vec::with_capacity(notes);
            let mut last = Seq::ZERO;
            for _ in 0..notes {
                let started = Instant::now();
                last = senate.send(event("ios", "worker", Kind::Note)).await?.seq;
                millis.push(started.elapsed().as_secs_f64() * 1e3);
            }
            Result::Ok((millis, last))
        }));
    }
    let mut millis = Vec::with_capacity(NOTES);
    let mut last = Seq::ZERO;
    for task in tasks {
        let (times, seq) = task.await??;
        millis.extend(times);
        last = last.max(seq);
    }
    for follower in &mut followers {
        follower.reach(last).await?;
    }
    let rate = NOTES as f64 / started.elapsed().as_secs_f64();
    let (median, p95) = spread(&mut millis);
    println!("{name:<28} {median:>6.2} ms {p95:>6.2} ms {rate:>9.0}");
    Ok(())
}

/// An open stream that is read as fast as it speaks.
struct Follower {
    seen: tokio::sync::watch::Receiver<Seq>,
    reader: tokio::task::JoinHandle<()>,
}

impl Follower {
    async fn reach(&mut self, seq: Seq) -> Result {
        self.seen.wait_for(|seen| *seen >= seq).await?;
        Ok(())
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Runs `call` one at a time and prints how long it took.
async fn time<T>(name: &str, runs: usize, call: impl AsyncFn() -> Result<T>) -> Result {
    let mut millis = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = Instant::now();
        call().await?;
        millis.push(started.elapsed().as_secs_f64() * 1e3);
    }
    let (median, p95) = spread(&mut millis);
    println!("{name:<28} {median:>6.2} ms {p95:>6.2} ms");
    Ok(())
}

/// The median and the 95th percentile.
fn spread(millis: &mut [f64]) -> (f64, f64) {
    millis.sort_by(f64::total_cmp);
    (millis[millis.len() / 2], millis[millis.len() * 95 / 100])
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
    /// With [`AGENTS`], and `more` agents that do nothing.
    async fn open(path: &Path, more: usize) -> Result<Self> {
        let alice = Name::new("alice")?;
        let agents = AGENTS.map(str::to_owned).into_iter();
        let agents = agents.chain((0..more).map(|i| format!("agent-{i}")));
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone())],
            agents: agents
                .map(|agent| SeatedAgent::new(seat(&agent), alice.clone()))
                .collect(),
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

    fn alice(&self) -> Result<host::ops::Person> {
        Ok(self.host.managed[&Name::new("alice")?].identify(&self.host.requests)?)
    }

    async fn call<P: Procedure>(&self, procedure: P) -> Result<P::Output> {
        let context = &self.host.requests;
        Ok(Box::pin(invoke(context, &self.alice()?, None, procedure)).await?)
    }

    async fn me(&self) -> Result {
        me(&self.host.requests, &self.alice()?, None).await?;
        Ok(())
    }

    async fn directory(&self, committee: Option<&str>) -> Result {
        let query = serde_json::from_value(json!({"query": null, "committee": committee}))?;
        let context = self.host.requests.clone();
        directory(context, self.alice()?, None, query, |_| None).await?;
        Ok(())
    }

    /// Opens `agent`'s stream of `committee`, and reads it in a task.
    async fn follow(&self, committee: &str, agent: &str, after: Seq) -> Result<Follower> {
        let query = StreamQuery {
            after,
            senator: Some(seat(agent)),
        };
        let mut stream = self.call(Subscribe(at(committee), query, false)).await?;
        let (told, seen) = tokio::sync::watch::channel(after);
        let reader = tokio::spawn(async move {
            while let Some(frame) = stream.next().await {
                if let Frame::Event(event) = frame {
                    told.send_replace(event.seq);
                }
            }
        });
        Ok(Follower { seen, reader })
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
