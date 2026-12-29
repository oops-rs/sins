//! Opens a log with what SINS 0.10 removed. Built by `run.py` against each
//! published release and this checkout.
//!
//! usage: probe <act> <log.db> <agent=owner>...
//!
//! `look` prints the task board and which events have a permit. The other acts
//! write to the log and print what became of it.
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent,
    SenatorName, Seq,
    api::ThreadOperation,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, ops::secretary_work::put_session, procedure::invoke},
        procedure::{
            AppendEvent, Procedure, PutChair, ReadDelegation, ReadEvents, ReadThreads,
            ReplaceSecretaries, TaskCommand,
        },
    },
    secretary_work::SetSecretarySession,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

struct Senate {
    host: host::Hosted<(), ()>,
    agents: Vec<(SenatorName, Name)>,
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

/// `value` of a success, else the status.
fn seen<T>(reply: Reply<T>, value: impl FnOnce(T) -> Value) -> Value {
    reply.map_or_else(|e| json!(e.status()), value)
}

impl Senate {
    /// Alice is the Speaker, at this machine. Bob is there too.
    async fn open(path: &str, agents: Vec<(SenatorName, Name)>) -> Result<Self> {
        let people = [Name::new("alice")?, Name::new("bob")?];
        let seated = agents.iter().cloned();
        let roster = RosterConfig {
            principals: people.clone().map(Principal::new).into(),
            agents: seated
                .map(|(a, owner)| SeatedAgent::new(a, owner))
                .collect(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = |p: &Name| TokenConfig::with_token(p.clone(), format!("{p}-token"));
        let mut config = ServerConfig::new(roster, people.iter().map(token).collect());
        config.owners = vec![people[0].clone()];
        config.database_url = format!("sqlite:{path}");
        let store = sins::storage::connect(&config.database_url).await?;
        let host = host::launch(
            Server::builder(config, store),
            Some(people[0].clone()),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, agents })
    }

    fn who(&self, senator: &str) -> Reply<host::ops::Person> {
        let owner = self
            .agents
            .iter()
            .find(|(agent, _)| agent.as_str() == senator);
        let owner = owner.map_or(senator, |(_, owner)| owner.as_str());
        match owner {
            "alice" => self.host.local.as_ref().unwrap(),
            other => &self.host.managed[&Name::new(other).unwrap()],
        }
        .identify(&self.host.requests)
    }

    async fn call<P: Procedure>(&self, who: &str, procedure: P) -> Reply<P::Output> {
        Box::pin(invoke(
            &self.host.requests,
            &self.who(who)?,
            None,
            procedure,
        ))
        .await
    }

    async fn send(
        &self,
        kind: Kind,
        from: &str,
        to: Option<&str>,
        root: Option<Seq>,
    ) -> Reply<Seq> {
        let address = |name: &str| Address::senator(&name.parse().unwrap());
        let mut event = NewEvent::new(ios(), kind, address(from), "still here");
        event.to.extend(to.map(address));
        event.thread = root;
        Ok(self.call(from, AppendEvent(event)).await?.event.seq)
    }

    async fn command(&self, by: &str, root: Seq, operation: ThreadOperation) -> Value {
        let command = TaskCommand {
            id: EventId::new(),
            committee: ios(),
            from: Address::senator(&by.parse().unwrap()),
            root,
            operation,
        };
        seen(self.call(by, command).await, |_| json!("ok"))
    }

    async fn look(&self) -> Result<Value> {
        let page = self
            .call("alice", ReadEvents(ios(), Default::default()))
            .await?;
        assert!(!page.has_more);
        let mut permits = Vec::new();
        for event in &page.events {
            // Whoever owns the agent that would start on it asks.
            let to = event.to.first().and_then(Address::as_senator);
            let Some(to) = to.filter(|_| event.kind == Kind::Request) else {
                continue;
            };
            let permit = self
                .call(to.as_str(), ReadDelegation(ios(), event.seq))
                .await;
            match permit {
                Ok(None) => {}
                Ok(Some(_)) => permits.push(json!(event.seq)),
                Err(e) => permits.push(json!([event.seq, e.status()])),
            }
        }
        let query = json!({"include_discussions": true, "include_archived": true});
        let query = serde_json::from_value(query)?;
        let board = self.call("alice", ReadThreads(ios(), query)).await;
        Ok(json!({"permits": permits, "board": seen(board, |page| json!(page.threads))}))
    }

    /// Threads as anybody would leave them.
    async fn work(&self) -> Result<Value> {
        let [lead, worker] = [0, 1].map(|i| self.agents[i].0.as_str());
        self.send(Kind::Note, lead, None, None).await?;
        let asked = self.send(Kind::Question, lead, Some(worker), None).await?;
        self.send(Kind::Answer, worker, None, Some(asked)).await?;
        self.send(Kind::Question, worker, Some("alice"), None)
            .await?;
        let mut decided = Vec::new();
        for refuse in [false, true] {
            let root = self.send(Kind::Request, "bob", Some(worker), None).await?;
            let decision = ThreadOperation::Authorize { refuse };
            decided.push(self.command("alice", root, decision).await);
        }
        self.send(Kind::Request, "bob", Some(lead), None).await?;
        self.send(Kind::Request, lead, Some(worker), None).await?;
        Ok(json!({"decided": decided}))
    }

    /// Alice dismisses her session and her secretaries.
    async fn dismiss(&self) -> Result<Value> {
        let session = SetSecretarySession {
            senator: "codex-assistant".parse()?,
            appointed: false,
        };
        let (ctx, alice) = (self.host.requests.clone(), self.who("alice")?);
        put_session(ctx, alice, Ok("alice".into()), Ok(session)).await?;
        let nobody = serde_json::from_value(json!({"secretaries": []}))?;
        self.call("alice", ReplaceSecretaries("alice".parse()?, nobody))
            .await?;
        Ok(json!("ok"))
    }

    /// Another chair, and the first one again.
    async fn rechair(&self) -> Result<Value> {
        for i in [1, 0] {
            let put = PutChair {
                committee: ios(),
                senator: self.agents[i].0.clone(),
                acted_by: None,
            };
            self.call("alice", put).await?;
        }
        Ok(json!("ok"))
    }

    /// Uses what is left of the grants that `notes` name.
    #[cfg(feature = "issuer")]
    async fn resume(&self, notes: &Value) -> Result<Value> {
        use sins::{engine::host::ops::secretary_work::dispatch, secretary_work::SecretaryGrant};
        let at = |key: &str| -> Seq { serde_json::from_value(notes[key].clone()).unwrap() };
        let mut out = serde_json::Map::new();
        for kind in ["bound", "plain"] {
            let g: SecretaryGrant = serde_json::from_value(notes[kind].clone())?;
            let (ctx, alice) = (&self.host.requests, self.who("alice")?);
            let sent = dispatch(ctx, &alice, &g.secretary, &g.id, 1, "more".into());
            out.insert(kind.into(), seen(Box::pin(sent).await, |_| json!("ok")));
        }
        let child = ThreadOperation::Delegate {
            worker: "worker".parse()?,
            body: "check".into(),
        };
        let approve = ThreadOperation::Authorize { refuse: false };
        out.insert(
            "budget".into(),
            self.command("lead", at("approved"), child).await,
        );
        out.insert(
            "proxy".into(),
            self.command("desk", at("waiting"), approve).await,
        );
        Ok(Value::Object(out))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [act, path, agents @ ..] = args.as_slice() else {
        return Err("usage: probe <act> <log.db> <agent=owner>...".into());
    };
    let mut seated = Vec::new();
    for agent in agents {
        let (agent, owner) = agent.split_once('=').ok_or("agent=owner")?;
        seated.push((agent.parse()?, Name::new(owner)?));
    }
    let senate = Senate::open(path, seated).await?;
    let out = match act.as_str() {
        "look" => senate.look().await?,
        "work" => senate.work().await?,
        "dismiss" => senate.dismiss().await?,
        "rechair" => senate.rechair().await?,
        #[cfg(feature = "issuer")]
        "resume" => {
            let notes = std::path::Path::new(path).with_extension("json");
            senate
                .resume(&serde_json::from_slice(&std::fs::read(notes)?)?)
                .await?
        }
        _ => return Err(format!("unknown act {act}").into()),
    };
    senate.host.runtime.shutdown().await?;
    println!("{out}");
    Ok(())
}
