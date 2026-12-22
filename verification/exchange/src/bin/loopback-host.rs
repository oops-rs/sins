//! The SINS implementation of the loopback host contract in HOST.md.
//!
//! One thread serves each connection and drives the kernel's own dispatcher.
//! Every process generates its local credential. No executor is installed.
use serde_json::{Value, json};
use sins::{
    Client, CommitteeId, Credentials, Event, Kind, Senate, Seq,
    api::EventsQuery,
    rpc::{Dispatcher, Route},
    storage::{self, Inspection},
};
use std::{
    error::Error,
    io::{self, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::runtime::Handle;

const MAX_TOKEN: usize = 128;
const MAX_DOCUMENT: usize = 256 * 1024;
const COMMITTEE: &str = "internal";
const AGENT: &str = "lead";
const SERVICE: &str = "operator";

struct Options {
    store: PathBuf,
    org: String,
    routes: Option<PathBuf>,
    memory: bool,
    crash_after_commit: bool,
    no_offer: bool,
    product_version: Option<String>,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, String> {
        let (mut store, mut org, mut routes, mut product_version) = (None, None, None, None);
        let (mut memory, mut crash_after_commit, mut no_offer) = (false, false, false);
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or(format!("{flag} needs a value"));
            match flag.as_str() {
                "--store" => store = Some(value()?.into()),
                "--org" => org = Some(value()?),
                "--routes" => routes = Some(value()?.into()),
                "--product-version" => product_version = Some(value()?),
                "--memory" => memory = true,
                "--crash-after-commit" => crash_after_commit = true,
                "--no-offer" => no_offer = true,
                _ => return Err(format!("unknown option {flag}")),
            }
        }
        Ok(Self {
            store: store.ok_or("--store is required")?,
            org: org.ok_or("--org is required")?,
            routes,
            memory,
            crash_after_commit,
            no_offer,
            product_version,
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let mode = args.next();
    let options = Options::parse(args)?;
    match mode.as_deref() {
        Some("serve") => serve(options).await,
        Some("audit") => audit(options).await,
        _ => Err("usage: loopback-host serve|audit --store PATH --org NAME".into()),
    }
}

struct Host {
    client: Client,
    dispatcher: Dispatcher,
    local: Credentials,
    routes: PathBuf,
    crash_after_commit: bool,
    no_offer: bool,
}

async fn serve(options: Options) -> Result<(), Box<dyn Error>> {
    let routes = options.routes.ok_or("--routes is required")?;
    // Restarting is also how the local credential rotates.
    let local = Credentials::generate()?;
    let mut charter = Senate::charter(&options.org)
        .service(SERVICE, &local)
        .agent(AGENT, SERVICE)
        .appoint_speaker(SERVICE)
        .authorize_dispatch(COMMITTEE, AGENT);
    if !options.memory {
        charter = charter.sqlite(options.store);
    }
    let senate = charter.convene().await?;
    let client = senate.client();
    client.join_as_chair(&local, COMMITTEE, AGENT).await?;
    let epoch = client.me(&local).await?.epoch;
    if let Some(version) = options.product_version {
        // Operator-facing metadata only. Nothing below can read it.
        eprintln!("{} product version {version}", options.org);
    }

    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let ready = json!({
        "listen": listener.local_addr()?.to_string(),
        "senate": senate.id(),
        "epoch": epoch,
    });
    let host = Arc::new(Host {
        dispatcher: Dispatcher::new(client.clone(), options.org),
        client,
        local,
        routes,
        crash_after_commit: options.crash_after_commit,
        no_offer: options.no_offer,
    });
    let runtime = Handle::current();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (host, runtime) = (host.clone(), runtime.clone());
            std::thread::spawn(move || {
                if let Err(error) = stream.and_then(|s| host.connection(s, &runtime)) {
                    eprintln!("connection failed: {error}");
                }
            });
        }
    });
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{ready}")?;
    stdout.flush()?;
    drop(stdout);

    tokio::task::spawn_blocking(|| io::copy(&mut io::stdin().lock(), &mut io::sink())).await??;
    senate.adjourn().await?;
    Ok(())
}

impl Host {
    fn connection(&self, mut stream: TcpStream, runtime: &Handle) -> io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        let limit = MAX_TOKEN + 1 + MAX_DOCUMENT;
        let mut input = Vec::new();
        (&mut stream)
            .take(limit as u64 + 1)
            .read_to_end(&mut input)?;
        if input.len() > limit {
            // Closing with unread input can reset the connection and discard
            // the reply. Give up on a sender that never stops.
            io::copy(&mut (&mut stream).take(1 << 20), &mut io::sink())?;
        }
        let route = input
            .iter()
            .position(|byte| *byte == b'\n')
            .and_then(|end| Some((self.route(&input[..end])?, &input[end + 1..])));
        // The route is read after the document, so a revocation that finished
        // before the client half-closed always applies.
        let reply = match route {
            Some((route, document)) => runtime.block_on(self.reply(&route, document)),
            None => Some(
                error(Value::Null, -32001, "unavailable")
                    .to_string()
                    .into_bytes(),
            ),
        };
        stream.write_all(&reply.unwrap_or_default())
    }

    /// An unreadable or malformed route file admits nobody.
    fn route(&self, token: &[u8]) -> Option<Route> {
        let token = std::str::from_utf8(token)
            .ok()
            .filter(|t| t.is_ascii() && (1..=MAX_TOKEN).contains(&t.len()))?;
        let file: Value = serde_json::from_slice(&std::fs::read(&self.routes).ok()?).ok()?;
        let entry = file.get("peers")?.get(token)?;
        Some(Route {
            peer: entry.get("peer")?.as_str()?.into(),
            destination: entry.get("destination")?.as_str()?.into(),
            committee: COMMITTEE.parse().ok()?,
            agent: AGENT.parse().ok()?,
        })
    }

    async fn reply(&self, route: &Route, document: &[u8]) -> Option<Vec<u8>> {
        if self.no_offer {
            return self.without_offer(route, document).await;
        }
        if !self.crash_after_commit {
            return self.dispatcher.dispatch(&self.local, route, document).await;
        }
        // An acknowledged duplicate looks like a new receipt, so compare what
        // is stored. A duplicate commits nothing and gets its response.
        let before = self.roots().await;
        let reply = self.dispatcher.dispatch(&self.local, route, document).await;
        if self.roots().await > before {
            // No response, no graceful SQLite close.
            std::process::exit(42);
        }
        reply
    }

    async fn roots(&self) -> usize {
        let committee = COMMITTEE.parse().expect("committee");
        let mut query = EventsQuery::default();
        let mut roots = 0;
        loop {
            let page = self
                .client
                .events(&self.local, &committee, query)
                .await
                .expect("read local events");
            roots += page.events.iter().filter(|e| is_root(e)).count();
            match page.events.last() {
                Some(last) if page.has_more => query.after = last.seq,
                _ => return roots,
            }
        }
    }

    /// The same kernel with the receiving role switched off in the adapter.
    /// Task methods never reach the dispatcher.
    async fn without_offer(&self, route: &Route, document: &[u8]) -> Option<Vec<u8>> {
        let is_task = |entry: &Value| {
            entry["method"]
                .as_str()
                .is_some_and(|m| m.starts_with("task."))
        };
        let parsed = serde_json::from_slice::<Value>(document).unwrap_or_default();
        if parsed.as_array().is_some_and(|b| b.iter().any(is_task)) {
            return Some(
                error(Value::Null, -32004, "Unsupported profile")
                    .to_string()
                    .into_bytes(),
            );
        }
        if is_task(&parsed) {
            let id = parsed.get("id")?.clone();
            return Some(
                error(id, -32004, "Unsupported profile")
                    .to_string()
                    .into_bytes(),
            );
        }
        let reply = self
            .dispatcher
            .dispatch(&self.local, route, document)
            .await?;
        let mut reply: Value = serde_json::from_slice(&reply).ok()?;
        let entries = match &mut reply {
            Value::Array(entries) => entries.as_mut_slice(),
            single => std::slice::from_mut(single),
        };
        for entry in entries {
            if let Some(offers) = entry.pointer_mut("/result/offers") {
                *offers = json!([]);
            }
        }
        Some(reply.to_string().into_bytes())
    }
}

fn is_root(event: &Event) -> bool {
    event.kind == Kind::Request && event.thread.is_none()
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

/// Read the log through a plain store handle. Convening a Senate would append
/// its own membership events. Run this only after the serving process exits.
async fn audit(options: Options) -> Result<(), Box<dyn Error>> {
    let url = database_url(&options.store)?;
    if !matches!(storage::inspect(&url).await?, Inspection::Log { .. }) {
        return Err("no log at --store".into());
    }
    let store = storage::connect(&url).await?;
    let committee: CommitteeId = COMMITTEE.parse()?;
    let (mut after, mut roots, mut events) = (Seq::ZERO, 0, 0);
    loop {
        let page = store.read(&committee, after, 200).await?;
        let Some(last) = page.last() else { break };
        after = last.seq;
        events += page.len();
        roots += page.iter().filter(|e| is_root(e)).count();
    }
    let report = json!({
        "senate": store.registry_value("sins:organization:v1").await?,
        "epoch": store.epoch().await?,
        "roots": roots,
        "events": events,
    });
    store.close().await?;
    println!("{report}");
    Ok(())
}

fn database_url(path: &Path) -> Result<String, &'static str> {
    let path = path.to_str().ok_or("--store must be UTF-8")?;
    Ok(format!("{}{path}", storage::SQLITE_PREFIX))
}
