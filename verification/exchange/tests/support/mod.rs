//! Drives any host that implements HOST.md. It uses no SINS types.
#![allow(dead_code)] // Each test binary uses a different part.
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{Receiver, channel},
    },
    time::Duration,
};
use tempfile::TempDir;

pub const DURABLE: &str = "task-exchange/1";
pub const SESSION: &str = "task-exchange-session/1";
/// Bounds a hang. No ordering depends on it.
const HANG: Duration = Duration::from_secs(60);
/// Local names of the default host, which no peer may learn.
const PRIVATE: &[&str] = &["committee", "agent", "internal", "lead", "operator"];

pub fn default_host() -> Vec<String> {
    vec![env!("CARGO_BIN_EXE_loopback-host").into()]
}

pub fn configured_host() -> Option<Vec<String>> {
    let raw = std::env::var("SINS_EXCHANGE_HOST_CMD").ok()?;
    let command: Vec<String> =
        serde_json::from_str(&raw).expect("SINS_EXCHANGE_HOST_CMD must be a JSON string array");
    assert!(!command.is_empty(), "SINS_EXCHANGE_HOST_CMD is empty");
    Some(command)
}

/// Tokens are synthetic and unique within a test process.
pub fn token() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("synthetic-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

/// On macOS a pipe is briefly inheritable while it is created. A concurrent
/// spawn could keep another host's stdin open, so start one child at a time.
fn spawn(command: &mut Command) -> Child {
    static SPAWN: Mutex<()> = Mutex::new(());
    let _one = SPAWN.lock().unwrap_or_else(|e| e.into_inner());
    command.spawn().expect("start host")
}

/// One organization: its own directory, store and route file.
pub struct Org {
    pub name: String,
    dir: TempDir,
    command: Vec<String>,
    store: PathBuf,
    homes: AtomicU64,
    peers: Mutex<BTreeMap<String, Value>>,
    /// Whether a host process owns the store.
    serving: Arc<AtomicBool>,
}

impl Org {
    pub fn new(name: &str) -> Self {
        Self::with_host(name, configured_host().unwrap_or_else(default_host))
    }

    pub fn with_host(name: &str, command: Vec<String>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let org = Self {
            name: name.into(),
            dir,
            command,
            store: root.join("log.db"),
            homes: AtomicU64::new(0),
            peers: Mutex::default(),
            serving: Arc::default(),
        };
        org.write_routes();
        org
    }

    fn root(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap()
    }

    /// Point later processes at a store that does not exist yet.
    pub fn replace_store(&mut self) {
        self.store = self.root().join("replacement.db");
        assert!(!self.store.exists());
    }

    pub fn grant(&self, token: &str, peer: &str, destination: &str) {
        self.peers.lock().unwrap().insert(
            token.into(),
            json!({"peer": peer, "destination": destination}),
        );
        self.write_routes();
    }

    pub fn revoke(&self, token: &str) {
        assert!(self.peers.lock().unwrap().remove(token).is_some());
        self.write_routes();
    }

    /// Rename into place so a connection never reads a partial file.
    fn write_routes(&self) {
        let next = self.root().join("routes.next");
        let routes = json!({"peers": *self.peers.lock().unwrap()});
        std::fs::write(&next, routes.to_string()).unwrap();
        std::fs::rename(next, self.routes()).unwrap();
    }

    fn routes(&self) -> PathBuf {
        self.root().join("routes.json")
    }

    /// Every process gets a new, empty home.
    fn command(&self, mode: &str) -> Command {
        let n = self.homes.fetch_add(1, Ordering::Relaxed);
        let home = self.root().join(format!("home-{n}"));
        std::fs::create_dir(&home).unwrap();
        let mut command = Command::new(&self.command[0]);
        command
            .args(&self.command[1..])
            .arg(mode)
            .arg("--store")
            .arg(&self.store)
            .args(["--org", &self.name])
            .current_dir(&home)
            .env("HOME", &home)
            .env("SENATE_HOME", &home)
            .stdout(Stdio::piped());
        command
    }

    pub fn start(&self, flags: &[&str]) -> Host {
        let owned = self.serving.swap(true, Ordering::SeqCst);
        assert!(!owned, "one process owns a store");
        let mut command = self.command("serve");
        command.arg("--routes").arg(self.routes()).args(flags);
        let mut child = spawn(command.stdin(Stdio::piped()));
        let stdin = child.stdin.take();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let (send, output) = channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let _ = stdout.read_line(&mut line);
            let _ = send.send(line);
            let mut rest = String::new();
            let _ = stdout.read_to_string(&mut rest);
            let _ = send.send(rest);
        });
        let mut host = Host {
            child,
            stdin,
            output,
            serving: self.serving.clone(),
            address: ([127, 0, 0, 1], 0).into(),
            senate: String::new(),
            epoch: String::new(),
        };
        let line = host.output.recv_timeout(HANG).expect("host did not start");
        let ready: Value = serde_json::from_str(&line).expect("one JSON startup line");
        let field = |name: &str| ready[name].as_str().expect(name).to_owned();
        host.address = field("listen").parse().unwrap();
        assert!(host.address.ip().is_loopback());
        host.senate = field("senate");
        host.epoch = field("epoch");
        assert!(!host.senate.is_empty() && !host.epoch.is_empty());
        host
    }

    /// Run one host process to a clean exit, then count what is stored.
    pub fn session<T>(&self, flags: &[&str], work: impl FnOnce(&Host) -> T) -> (T, Audit) {
        let host = self.start(flags);
        let result = work(&host);
        host.stop();
        (result, self.audit())
    }

    /// Like `session`, but `work` must leave no trace. A restart can append
    /// events of its own, so compare with an idle session of the same host.
    pub fn quiet<T>(&self, flags: &[&str], work: impl FnOnce(&Host) -> T) -> T {
        let start = self.audit();
        let ((), idle) = self.session(flags, |_| ());
        let (result, end) = self.session(flags, work);
        assert_eq!(idle.identity(), start.identity());
        assert_eq!(end.identity(), start.identity());
        assert_eq!([idle.roots, end.roots], [start.roots; 2]);
        assert_eq!(end.events - idle.events, idle.events - start.events);
        result
    }

    /// Count from storage. Only valid once the owning process has exited.
    pub fn audit(&self) -> Audit {
        assert!(!self.serving.load(Ordering::SeqCst), "stop the host first");
        let child = spawn(self.command("audit").stdin(Stdio::null()));
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "audit failed: {:?}", out.status);
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        Audit {
            senate: report["senate"].as_str().unwrap().into(),
            epoch: report["epoch"].as_str().unwrap().into(),
            roots: report["roots"].as_u64().unwrap(),
            events: report["events"].as_u64().unwrap(),
        }
    }

    /// Where this organization keeps what it sends.
    pub fn intent_path(&self) -> PathBuf {
        self.root().join("intent.json")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Audit {
    pub senate: String,
    pub epoch: String,
    pub roots: u64,
    pub events: u64,
}

impl Audit {
    pub fn identity(&self) -> (&str, &str) {
        (&self.senate, &self.epoch)
    }
}

/// A running host process. Dropping it kills the process.
pub struct Host {
    child: Child,
    stdin: Option<ChildStdin>,
    output: Receiver<String>,
    serving: Arc<AtomicBool>,
    pub address: SocketAddr,
    pub senate: String,
    pub epoch: String,
}

impl Host {
    /// End the process through stdin EOF and wait for it.
    pub fn stop(mut self) {
        drop(self.stdin.take());
        self.finish();
    }

    /// End the process without any chance to clean up.
    pub fn kill(mut self) {
        self.child.kill().unwrap();
        self.finish();
    }

    /// Wait for the process to end by itself.
    pub fn exit_code(mut self) -> Option<i32> {
        self.finish()
    }

    fn finish(&mut self) -> Option<i32> {
        let rest = self.output.recv_timeout(HANG).expect("host did not exit");
        assert_eq!(rest, "", "stdout must hold only the startup line");
        self.child.wait().unwrap().code()
    }

    pub fn peer(&self, token: &str) -> Peer {
        Peer {
            address: self.address,
            token: token.into(),
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.serving.store(false, Ordering::SeqCst);
    }
}

/// A sender's configured connection: an address and a bearer token.
#[derive(Clone)]
pub struct Peer {
    address: SocketAddr,
    token: String,
}

impl Peer {
    /// Every byte the host wrote before it closed the connection.
    pub fn exchange(&self, document: &Value) -> Vec<u8> {
        let mut stream = TcpStream::connect_timeout(&self.address, HANG).unwrap();
        stream.set_read_timeout(Some(HANG)).unwrap();
        stream
            .write_all(format!("{}\n{document}", self.token).as_bytes())
            .unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).unwrap();
        reply
    }

    /// The bytes a host wrote before it exited without replying. A process
    /// that exits with unread input may reset the connection instead of
    /// closing it (Windows does), so a reset counts as the end of the reply.
    pub fn lost_reply(&self, document: &Value) -> Vec<u8> {
        let mut stream = TcpStream::connect_timeout(&self.address, HANG).unwrap();
        stream.set_read_timeout(Some(HANG)).unwrap();
        stream
            .write_all(format!("{}\n{document}", self.token).as_bytes())
            .unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        let mut reply = Vec::new();
        match stream.read_to_end(&mut reply) {
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ) => {}
            Err(error) => panic!("reading the reply: {error}"),
        }
        reply
    }

    /// One call with a fresh correlation ID. Checks the envelope and privacy.
    pub fn call(&self, method: &str, params: &Value) -> Value {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = format!("call-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let document = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let raw = String::from_utf8(self.exchange(&document)).unwrap();
        let lower = raw.to_lowercase();
        for name in PRIVATE {
            assert!(!lower.contains(name), "{name:?} disclosed in {raw}");
        }
        let reply: Value = serde_json::from_str(&raw).unwrap();
        if reply != refusal() {
            assert_eq!(reply["jsonrpc"], "2.0");
            assert_eq!(reply["id"], id);
            assert!(reply.get("result").is_some() != reply.get("error").is_some());
        }
        reply
    }

    pub fn discover(&self) -> Value {
        self.call("sins.discover", &json!({}))["result"].clone()
    }

    pub fn submit(&self, intent: &Value) -> Value {
        self.call("task.submit", intent)
    }

    pub fn resolve(&self, intent: &Value) -> Value {
        let mut key = intent.clone();
        key.as_object_mut()
            .unwrap()
            .retain(|k, _| matches!(k.as_str(), "profile" | "epoch" | "request_id"));
        self.call("task.resolve", &key)
    }

    pub fn read(&self, intent: &Value, ticket: &str) -> Value {
        let params = json!({"profile":intent["profile"],"epoch":intent["epoch"],"ticket":ticket});
        self.call("task.read", &params)
    }

    /// A concurrent retry may be indeterminate. Resolving settles it.
    pub fn submit_and_settle(&self, intent: &Value) -> String {
        let reply = self.submit(intent);
        if code(&reply) == Some(-32005) {
            return ticket(&self.resolve(intent), intent);
        }
        ticket(&reply, intent)
    }
}

/// The fixed reply to an unknown or revoked token.
pub fn refusal() -> Value {
    json!({"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"unavailable"}})
}

pub fn code(reply: &Value) -> Option<i64> {
    reply["error"]["code"].as_i64()
}

/// Choose a profile this sender allows from an exact offer, or nothing.
pub fn negotiate(discovery: &Value, allowed: &[&str]) -> Option<String> {
    let offers = discovery["offers"].as_array().expect("offers");
    allowed
        .iter()
        .find(|profile| offers.contains(&json!({"profile": profile, "role": "receive"})))
        .map(|profile| profile.to_string())
}

pub fn intent(discovery: &Value, profile: &str, request_id: &str) -> Value {
    json!({
        "profile": profile,
        "epoch": discovery["epoch"],
        "request_id": request_id,
        "destination": "review",
        "text": "Check the synthetic change.\n回归",
    })
}

/// The ticket of a successful reply that belongs to this intent and shares
/// nothing beyond the four public fields.
pub fn ticket(reply: &Value, intent: &Value) -> String {
    let result = &reply["result"];
    let ticket = result["ticket"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a ticket, got {reply}"));
    assert!(ticket.len() == 64 && ticket.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        *result,
        json!({
            "epoch": intent["epoch"],
            "request_id": intent["request_id"],
            "ticket": ticket,
            "status": "accepted",
        })
    );
    ticket.into()
}

pub fn save(path: &Path, value: &Value) {
    let mut file = std::fs::File::create(path).unwrap();
    file.write_all(value.to_string().as_bytes()).unwrap();
    file.sync_all().unwrap();
}

pub fn load(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}
