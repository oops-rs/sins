#![cfg(feature = "rpc")]
use serde_json::{Value, json};
use sins::{
    prelude::*,
    procedure::{
        Descriptor, Effect, ExecuteTask, GetTask, Procedure, RequestTask, ResolveTask, SubmitTask,
    },
    rpc::{Discovery, Dispatcher, Route, SESSION_EXCHANGE, Status, TASK_EXCHANGE},
};

#[test]
fn metadata_is_explicit() {
    for (actual, method, effect) in [
        (SubmitTask::DESCRIPTOR, "task.submit", Effect::Write),
        (ResolveTask::DESCRIPTOR, "task.resolve", Effect::Read),
        (GetTask::DESCRIPTOR, "task.read", Effect::Read),
    ] {
        assert_eq!(
            actual,
            Some(Descriptor {
                profile: TASK_EXCHANGE,
                method,
                effect
            })
        );
    }
    assert_eq!(ExecuteTask::DESCRIPTOR, None);
    assert_eq!(RequestTask::DESCRIPTOR, None);
}

async fn call(d: &Dispatcher, c: &Credentials, r: &Route, method: &str, params: Value) -> Value {
    let message = json!({"jsonrpc":"2.0","id":7,"method":method,"params":params});
    let bytes = d
        .dispatch(c, r, message.to_string().as_bytes())
        .await
        .unwrap();
    let response: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(response["id"], 7);
    response
}

#[tokio::test]
async fn session_profile_refuses_unadmitted_work_and_binds_exactly_one_root()
-> Result<(), Box<dyn std::error::Error>> {
    let ci = Credentials::generate()?;
    let human = Credentials::generate()?;
    let senate = Senate::charter("demo")
        .person("alice", &human)
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .convene()
        .await?;
    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let d = Dispatcher::new(client.clone(), "host");
    let route = Route {
        peer: "caller".into(),
        destination: "bugs".into(),
        committee: "ios".parse()?,
        agent: "lead".parse()?,
    };
    let send = |method: &'static str, params| call(&d, &ci, &route, method, params);
    let offer: Discovery =
        serde_json::from_value(send("sins.discover", json!({})).await["result"].clone())?;
    assert!(offer.negotiate(&[TASK_EXCHANGE]).is_none());
    let selected = offer.negotiate(&[SESSION_EXCHANGE]).unwrap();
    let epoch = selected.epoch;
    let request = json!({"profile":SESSION_EXCHANGE,"epoch":epoch,"request_id":"a","destination":"bugs","text":"Review"});
    for who in [&human, &Credentials::generate()?] {
        assert_eq!(
            call(&d, who, &route, "task.submit", request.clone()).await["error"]["code"],
            -32001
        );
    }
    let notification = json!({"jsonrpc":"2.0","method":"task.submit","params":request});
    assert!(
        d.dispatch(&ci, &route, notification.to_string().as_bytes())
            .await
            .is_none()
    );
    assert_eq!(
        send("task.submit", json!([request])).await["error"]["code"],
        -32602
    );
    for (key, value, code) in [
        ("from", "alice", -32602),
        ("epoch", "old", -32003),
        ("profile", TASK_EXCHANGE, -32004),
    ] {
        let mut invalid = request.clone();
        invalid[key] = json!(value);
        assert_eq!(send("task.submit", invalid).await["error"]["code"], code);
    }
    let lookup = json!({"profile":SESSION_EXCHANGE,"epoch":epoch,"request_id":"a"});
    assert_eq!(
        send("task.resolve", lookup.clone()).await.get("result"),
        Some(&Value::Null)
    );
    let mut changed = request.clone();
    changed["text"] = json!("Different");
    let submit = |params| send("task.submit", params);
    let (a, b, x, y) = tokio::join!(
        submit(request.clone()),
        submit(changed.clone()),
        submit(request.clone()),
        submit(changed.clone())
    );
    assert_eq!(a, x);
    assert_eq!(b, y);
    let (ok, refused, winner) = if a.get("result").is_some() {
        (a, b, request)
    } else {
        (b, a, changed)
    };
    assert_eq!(refused["error"]["code"], -32002);
    assert_eq!(submit(winner).await, ok);
    assert_eq!(send("task.resolve", lookup).await, ok);
    let ticket = ok["result"]["ticket"].as_str().unwrap();
    let read = json!({"profile":SESSION_EXCHANGE,"epoch":epoch,"ticket":ticket});
    for other in [
        Route {
            peer: "other".into(),
            ..route.clone()
        },
        Route {
            destination: "other".into(),
            ..route.clone()
        },
    ] {
        assert_eq!(
            call(&d, &ci, &other, "task.read", read.clone()).await["error"]["code"],
            -32001
        );
    }
    assert_eq!(ok["result"]["status"], "accepted");
    let projected = d.clone().with_status(|_| Status::Completed);
    assert_eq!(
        call(&projected, &ci, &route, "task.read", read).await["result"],
        json!({"epoch":epoch,"ticket":ticket,"request_id":"a","status":"completed"})
    );
    let events = client
        .events(&ci, &route.committee, Default::default())
        .await?
        .events;
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == Kind::Request && e.thread.is_none())
            .count(),
        1
    );
    senate.adjourn().await?;
    Ok(())
}

/// The command chain starts what the Speaker itself asks. A task from another
/// organization only comes in under its name.
#[tokio::test]
async fn a_received_task_is_not_the_word_of_the_speaker() -> Result<(), Box<dyn std::error::Error>>
{
    let ci = Credentials::generate()?;
    let (senate, admin) = Senate::charter("demo")
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .convene_administered(Administration::Governance)
        .await?;
    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    admin.set_appointed_authority(true).await?;
    admin.set_command_chain(true).await?;
    let route = Route {
        peer: "caller".into(),
        destination: "bugs".into(),
        committee: "ios".parse()?,
        agent: "lead".parse()?,
    };
    admin
        .appoint_chair(&route.committee, route.agent.clone())
        .await?;
    let d = Dispatcher::new(client.clone(), "host");
    let offer = call(&d, &ci, &route, "sins.discover", json!({})).await;
    let offer: Discovery = serde_json::from_value(offer["result"].clone())?;
    let selected = offer.negotiate(&[SESSION_EXCHANGE]).unwrap();
    let task = json!({"profile":SESSION_EXCHANGE,"epoch":selected.epoch,"request_id":"a","destination":"bugs","text":"Review"});
    let first = call(&d, &ci, &route, "task.submit", task.clone()).await;
    assert_eq!(first["result"]["status"], "accepted");
    assert_eq!(call(&d, &ci, &route, "task.submit", task).await, first);

    let own = NewEvent::new(
        route.committee.clone(),
        Kind::Request,
        Address::Speaker,
        "Review",
    );
    let own = own.to(Address::senator(&route.agent));
    client.append(&ci, own).await?;
    let query = Default::default();
    let events = client.events(&ci, &route.committee, query).await?.events;
    let asked = events.iter().filter(|e| e.kind == Kind::Request);
    let started: Vec<_> = asked
        .map(|e| sins::ExecutionAuthPayload::of(e).is_some())
        .collect();
    assert_eq!(started, [false, true]);
    Ok(())
}

#[tokio::test]
async fn sender_pins_intent_and_checks_ticket_before_reading()
-> Result<(), Box<dyn std::error::Error>> {
    use sins::rpc::{Intent, Ticket};
    let ci = Credentials::generate()?;
    let senate = Senate::charter("home")
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .convene()
        .await?;
    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let rpc = Dispatcher::new(client, "home");
    let route = Route {
        peer: "partner".into(),
        destination: "review".into(),
        committee: "ios".parse()?,
        agent: "lead".parse()?,
    };
    let discovery: Discovery = serde_json::from_value(
        call(&rpc, &ci, &route, "sins.discover", json!({})).await["result"].clone(),
    )?;
    let intent = discovery
        .negotiate(&[SESSION_EXCHANGE])
        .unwrap()
        .intent("case-19".into(), "review".into(), "check".into())
        .unwrap();
    let saved = serde_json::to_vec(&intent)?;
    let send = async |msg: Value| {
        let bytes = rpc
            .dispatch(&ci, &route, &serde_json::to_vec(&msg).unwrap())
            .await
            .unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(reply["id"], msg["id"]);
        serde_json::from_value::<Ticket>(reply["result"].clone()).unwrap()
    };
    let ticket = send(intent.submit("a")).await;
    let recovered: Intent = serde_json::from_slice(&saved)?;
    assert_eq!(send(recovered.resolve("b")).await, ticket);
    assert_eq!(send(recovered.read("c", &ticket).unwrap()).await, ticket);
    let mut stale = ticket;
    stale.epoch.push('x');
    assert!(recovered.read("d", &stale).is_none());
    senate.adjourn().await?;
    let stopped = call(&rpc, &ci, &route, "sins.discover", json!({})).await;
    assert!(stopped.get("result").is_none());
    Ok(())
}

#[tokio::test]
async fn withdrawal_before_the_reply_hides_the_ticket_but_does_not_reissue_work()
-> Result<(), Box<dyn std::error::Error>> {
    use sins::{
        Name, Principal, RosterConfig, SeatedAgent,
        engine::{Authenticate, ServerConfig, ServiceSpeakerPolicy},
        roster::PrincipalKind,
        storage::MemoryStore,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    #[derive(Default)]
    struct Directory(AtomicBool);
    #[async_trait::async_trait]
    impl Authenticate for Directory {
        async fn authenticate(&self, token: &str) -> Option<Name> {
            let current = if self.0.load(Ordering::SeqCst) {
                "replacement"
            } else {
                "initial"
            };
            (token == current).then(|| Name::new("ci").unwrap())
        }
    }
    let verifier = Arc::new(Directory::default());
    let route = Route {
        peer: "caller".into(),
        destination: "review".into(),
        committee: "ios".parse()?,
        agent: "lead".parse()?,
    };
    let ci = Name::new("ci")?;
    let cfg = ServerConfig::new(
        RosterConfig {
            speaker: Some("senator::ci".parse()?),
            secretaries: Default::default(),
            principals: vec![Principal::of_kind(ci.clone(), PrincipalKind::Service)],
            agents: vec![SeatedAgent::new(route.agent.clone(), ci.clone())],
        },
        Vec::new(),
    );
    let s = Senate::builder(cfg, Arc::new(MemoryStore::new()))
        .auth(verifier.clone())
        .service_speaker(ServiceSpeakerPolicy::new(
            ci,
            [(route.committee.clone(), route.agent.clone())],
        ))
        .start_embedded()
        .await?;
    let old = Credentials::bearer("initial");
    let new = Credentials::bearer("replacement");
    let c = s.client();
    c.join_as_chair(&old, "ios", "lead").await?;
    let epoch = c.me(&old).await?.epoch;
    let key = json!({"profile":SESSION_EXCHANGE,"epoch":epoch,"request_id":"case"});
    let mut request = key.clone();
    request["destination"] = json!("review");
    request["text"] = json!("Check");
    let rpc = Dispatcher::new(c.clone(), "host");
    let rotating = rpc.clone().with_status(move |_| {
        verifier.0.store(true, Ordering::SeqCst);
        Status::Accepted
    });
    let denied = call(&rotating, &old, &route, "task.submit", request.clone()).await;
    assert!(denied.get("error").is_some() && denied.get("result").is_none());
    let recovered = call(&rpc, &new, &route, "task.resolve", key).await;
    assert_eq!(recovered["result"]["status"], "accepted");
    assert_eq!(
        call(&rpc, &new, &route, "task.submit", request).await,
        recovered
    );
    assert_eq!(
        c.events(&new, &route.committee, Default::default())
            .await?
            .events
            .iter()
            .filter(|e| e.kind == Kind::Request)
            .count(),
        1
    );
    s.adjourn().await?;
    Ok(())
}
