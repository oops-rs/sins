//! What a peer is told when the receiver cannot take a correct request.
#![cfg(feature = "rpc")]
use serde_json::{Value, json};
use sins::{
    Kernel, Name, Principal, RosterConfig, SeatedAgent,
    api::SetCommitteeArchive,
    engine::{ServerConfig, ServiceSpeakerPolicy, TokenConfig},
    prelude::*,
    procedure::SetArchive,
    roster::PrincipalKind,
    rpc::{Discovery, Dispatcher, Route, SESSION_EXCHANGE, TASK_EXCHANGE},
    storage::{LogStore, MemoryStore},
};
use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Opens the same log again on each call.
enum Log {
    Memory(Arc<MemoryStore>),
    #[cfg(feature = "log")]
    Sqlite(tempfile::TempDir),
}

impl Log {
    async fn open(&self) -> Result<Arc<dyn LogStore>> {
        Ok(match self {
            Self::Memory(store) => store.clone(),
            #[cfg(feature = "log")]
            Self::Sqlite(dir) => {
                let file = dir.path().join("exchange.db");
                sins::storage::connect(&format!("sqlite:{}", file.display())).await?
            }
        })
    }

    /// The person `alice` and the service `ci`, with `speaker` in office.
    async fn start(&self, speaker: &str) -> Result<Kernel> {
        let (alice, ci) = (Name::new("alice")?, Name::new("ci")?);
        let roster = RosterConfig {
            speaker: Some(format!("senator::{speaker}").parse()?),
            principals: vec![
                Principal::new(alice.clone()),
                Principal::of_kind(ci.clone(), PrincipalKind::Service),
            ],
            agents: vec![SeatedAgent::new("lead".parse()?, ci.clone())],
            ..Default::default()
        };
        let tokens = vec![
            TokenConfig::with_token(alice, "alice-token"),
            TokenConfig::with_token(ci.clone(), "ci-token"),
        ];
        let mut builder = Kernel::builder(ServerConfig::new(roster, tokens), self.open().await?);
        if speaker == "ci" {
            builder = builder.service_speaker(ServiceSpeakerPolicy::new(
                ci,
                [
                    ("ios".parse()?, "lead".parse()?),
                    ("web".parse()?, "lead".parse()?),
                ],
            ));
        }
        Ok(builder.start_embedded().await?)
    }
}

/// One authenticated connection to a running receiver.
struct Peer {
    rpc: Dispatcher,
    ci: Credentials,
    route: Route,
    profile: String,
    epoch: String,
}

impl Peer {
    async fn connect(kernel: &Kernel) -> Result<Self> {
        let mut peer = Self {
            rpc: Dispatcher::new(kernel.client(), "receiver"),
            ci: Credentials::bearer("ci-token"),
            route: Route {
                peer: "caller".into(),
                destination: "review".into(),
                committee: "ios".parse()?,
                agent: "lead".parse()?,
            },
            profile: String::new(),
            epoch: String::new(),
        };
        let offer = peer.call("sins.discover", json!({})).await?;
        let offer: Discovery = serde_json::from_value(offer["result"].clone())?;
        let selected = offer
            .negotiate(&[TASK_EXCHANGE, SESSION_EXCHANGE])
            .ok_or("no offer")?;
        (peer.profile, peer.epoch) = (selected.profile, selected.epoch);
        Ok(peer)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let call = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let reply = self
            .rpc
            .dispatch(&self.ci, &self.route, call.to_string().as_bytes())
            .await
            .ok_or("no reply")?;
        Ok(serde_json::from_slice(&reply)?)
    }

    async fn submit(&self, id: &str, text: &str) -> Result<Value> {
        let params = json!({
            "profile": self.profile, "epoch": self.epoch, "request_id": id,
            "destination": self.route.destination, "text": text,
        });
        self.call("task.submit", params).await
    }
}

async fn receiver_state_is_never_called_an_invalid_request(log: Log) -> Result {
    let kernel = log.start("ci").await?;
    let peer = Peer::connect(&kernel).await?;
    // The chair has not joined yet.
    assert_eq!(peer.submit("a", "Review").await?["error"]["code"], -32001);
    kernel
        .client()
        .join_as_chair(&peer.ci, "ios", "lead")
        .await?;
    // The refusal passes: the same request is accepted, and only once.
    let accepted = peer.submit("a", "Review").await?;
    assert_eq!(accepted["result"]["status"], "accepted");
    assert_eq!(peer.submit("a", "Review").await?, accepted);
    kernel.adjourn().await?;

    // Only a person may archive, so one holds the office meanwhile.
    let kernel = log.start("alice").await?;
    let archive = SetCommitteeArchive {
        archived: true,
        id: EventId::new(),
    };
    kernel
        .client()
        .invoke(
            &Credentials::bearer("alice-token"),
            SetArchive("ios".parse()?, archive),
        )
        .await?;
    kernel.adjourn().await?;

    let kernel = log.start("ci").await?;
    let peer = Peer::connect(&kernel).await?;
    assert_eq!(peer.submit("b", "Review").await?["error"]["code"], -32001);
    // What the sender did wrong is still told apart.
    assert_eq!(peer.submit("b", " ").await?["error"]["code"], -32602);
    // The archive hides nothing that was accepted before.
    assert_eq!(peer.submit("a", "Review").await?, accepted);
    let page = kernel
        .client()
        .events(&peer.ci, &"ios".parse()?, Default::default())
        .await?;
    let requests = page.events.iter().filter(|e| e.kind == Kind::Request);
    assert_eq!(requests.count(), 1);
    kernel.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn receiver_state_is_never_called_an_invalid_request_in_memory() -> Result {
    receiver_state_is_never_called_an_invalid_request(Log::Memory(Arc::default())).await
}

#[cfg(feature = "log")]
#[tokio::test]
async fn receiver_state_is_never_called_an_invalid_request_in_sqlite() -> Result {
    receiver_state_is_never_called_an_invalid_request(Log::Sqlite(tempfile::tempdir()?)).await
}

/// A conflict says that the ID is taken, not that nothing was accepted.
#[tokio::test]
async fn a_conflict_after_a_route_change_hides_an_accepted_task() -> Result {
    let kernel = Log::Memory(Arc::default()).start("ci").await?;
    let mut peer = Peer::connect(&kernel).await?;
    for committee in ["ios", "web"] {
        kernel
            .client()
            .join_as_chair(&peer.ci, committee, "lead")
            .await?;
    }
    let accepted = peer.submit("a", "Review").await?;
    assert_eq!(accepted["result"]["status"], "accepted");
    peer.route.committee = "web".parse()?;
    assert_eq!(peer.submit("a", "Review").await?["error"]["code"], -32002);
    peer.route.committee = "ios".parse()?;
    assert_eq!(peer.submit("a", "Review").await?, accepted);
    kernel.adjourn().await?;
    Ok(())
}
