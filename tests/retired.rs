#![cfg(all(feature = "assembly", feature = "log"))]
//! The grants that appointments replace: issued as before while appointed
//! authority is off, refused while it is on. What was issued before the switch
//! keeps its own rules, and can be narrowed or revoked. Synthetic identities;
//! in-memory stores.
use std::{fmt::Debug, sync::Arc};

use chrono::{TimeDelta, Utc};
use sins::{
    Address, Admin, Administration, CommitteeId, DelegationPermit, Event, EventId,
    ExecutionAuthMode, ExecutionAuthPayload, Kind, Locator, Name, NewEvent, Origin, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{ExecutionProxyGrant, Heartbeat, SetSecretaries, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::secretary_work::{
                dispatch, issue_grant, issue_tenure_grant, list_grants, put_session, revoke_grant,
                work,
            },
            procedure::invoke,
        },
        procedure::{
            AppendEvent, PreviewDelegation, PutChair, ReadDelegation, ReplaceSecretaries,
            SendHeartbeat, TaskCommand,
        },
    },
    meta,
    secretary_work::{
        IntelligentTaskGrant, IntelligentTaskKind, SecretaryGrant, SecretaryWorkOp,
        SecretaryWorkRequest, SetSecretarySession,
    },
    storage::MemoryStore,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

const AGENTS: [&str; 5] = ["lead", "worker", "asker", "desk", "codex-assistant"];

struct Senate(host::Hosted<(), ()>, Arc<Admin>);

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn at(c: &str) -> CommitteeId {
    CommitteeId::new(c).unwrap()
}

fn grant(max_requests: u32) -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new("alice").unwrap(),
        secretary: seat("codex-assistant"),
        committee: at("ios"),
        chair: seat("lead"),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests,
        max_children: 2,
    }
}

fn proxy(minutes: Option<i64>) -> ExecutionProxyGrant {
    ExecutionProxyGrant {
        secretary: seat("desk"),
        expires_at: minutes.map(|m| Utc::now() + TimeDelta::minutes(m)),
    }
}

/// Refused with the reason while the switch is on, allowed while it is off.
#[track_caller]
fn only_off<T: Debug>(on: bool, what: &str, reply: Reply<T>) -> Option<T> {
    match (on, reply) {
        (false, Ok(done)) => Some(done),
        (true, Err(refused)) => {
            assert_eq!(refused.status(), 403, "{what}: {refused:?}");
            let said = format!("{refused:?}");
            assert!(said.contains("appointed authority is on"), "{what}: {said}");
            None
        }
        (_, reply) => panic!("{what} with the switch {on}: {reply:?}"),
    }
}

impl Senate {
    /// `lead` chairs ios and web, `desk` works Alice's desk as her proxy and
    /// `codex-assistant` is on her team. The switch is off.
    async fn open() -> Result<Self> {
        let alice = Name::new("alice")?;
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone())],
            agents: AGENTS
                .map(|a| SeatedAgent::new(seat(a), alice.clone()))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let tokens = vec![TokenConfig::with_token(alice.clone(), "test-only")];
        let mut config = ServerConfig::new(roster, tokens);
        config.owners = vec![alice.clone()];
        let (hosted, admin) = assembly::launch(
            Server::builder(config, Arc::new(MemoryStore::new())),
            Administration::ServicesAndGovernance,
            Some(alice.clone()),
            [alice].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let s = Self(hosted, admin);
        for committee in ["ios", "web"] {
            for agent in AGENTS {
                let from = Address::senator(&seat(agent));
                s.send(NewEvent::new(at(committee), Kind::Note, from, "ready"))
                    .await?;
                let beat = Heartbeat {
                    agent: seat(agent),
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                };
                let beat = SendHeartbeat(at(committee), beat);
                Box::pin(invoke(&s.0.requests, &s.alice(), None, beat)).await?;
            }
            let put = PutChair {
                committee: at(committee),
                senator: seat("lead"),
                acted_by: None,
            };
            Box::pin(invoke(&s.0.requests, &s.alice(), None, put)).await?;
        }
        let member = SetSecretarySession {
            senator: seat("codex-assistant"),
            appointed: true,
        };
        put_session(
            s.0.requests.clone(),
            s.alice(),
            Ok("alice".into()),
            Ok(member),
        )
        .await?;
        Ok(s)
    }

    fn alice(&self) -> host::ops::Person {
        let local = self.0.local.as_ref().unwrap();
        local.identify(&self.0.requests).unwrap()
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let append = AppendEvent(event);
        let sent = Box::pin(invoke(&self.0.requests, &self.alice(), None, append)).await?;
        Ok(sent.event)
    }

    /// A request that waits for somebody's approval.
    async fn ask(&self, to: &str) -> Reply<Event> {
        let from = Address::senator(&seat("asker"));
        let ask = NewEvent::new(at("ios"), Kind::Request, from, "build it");
        self.send(ask.to(Address::senator(&seat(to)))).await
    }

    async fn act(&self, by: &str, root: &Event, operation: ThreadOperation) -> Reply<Event> {
        let command = TaskCommand {
            id: EventId::new(),
            committee: root.committee.clone(),
            from: Address::senator(&seat(by)),
            root: root.seq,
            operation,
        };
        let done = Box::pin(invoke(&self.0.requests, &self.alice(), None, command)).await?;
        Ok(done.event)
    }

    async fn approve(&self, by: &str, root: &Event) -> Reply<Event> {
        self.act(by, root, ThreadOperation::Authorize { refuse: false })
            .await
    }

    async fn permit(&self, event: &Event) -> Reply<Option<DelegationPermit>> {
        let read = ReadDelegation(event.committee.clone(), event.seq);
        Box::pin(invoke(&self.0.requests, &self.alice(), None, read)).await
    }

    async fn proxies(&self, proxies: Option<Vec<ExecutionProxyGrant>>) -> Reply<()> {
        let set = SetSecretaries {
            secretaries: vec![seat("desk")],
            execution_proxies: proxies,
            acted_by: None,
        };
        let set = ReplaceSecretaries(seat("alice"), set);
        Box::pin(invoke(&self.0.requests, &self.alice(), None, set)).await?;
        Ok(())
    }

    async fn tasks(&self, grant: Option<IntelligentTaskGrant>) -> Reply<()> {
        let request = SecretaryWorkRequest {
            actor: seat("alice"),
            principal: None,
            operation: SecretaryWorkOp::SetIntelligentGrant {
                worker: seat("worker"),
                grant,
            },
        };
        work(self.0.requests.clone(), self.alice(), Ok(request)).await?;
        Ok(())
    }

    async fn dispatch(&self, g: &SecretaryGrant, slot: u32) -> Reply<Event> {
        let ctx = &self.0.requests;
        dispatch(ctx, &self.alice(), &g.secretary, &g.id, slot, "work".into()).await
    }
}

fn delegate() -> ThreadOperation {
    ThreadOperation::Delegate {
        worker: seat("worker"),
        body: "check".into(),
    }
}

async fn personal_grants(on: bool) -> Result {
    let s = Senate::open().await?;
    let (ctx, alice) = (&s.0.requests, s.alice());
    let (open, bound) = (grant(2), grant(2));
    issue_grant(ctx, &alice, open.clone()).await?;
    issue_tenure_grant(ctx, &alice, bound.clone()).await?;
    let root = s.dispatch(&open, 0).await?;
    s.1.set_appointed_authority(on).await?;

    only_off(on, "issue", issue_grant(ctx, &alice, grant(1)).await);
    let tenure = issue_tenure_grant(ctx, &alice, grant(1)).await;
    only_off(on, "issue for a tenure", tenure);
    // The same confirmation again, after a lost reply, issues nothing new.
    issue_grant(ctx, &alice, open.clone()).await?;
    issue_tenure_grant(ctx, &alice, bound.clone()).await?;

    only_off(on, "a fresh slot", s.dispatch(&open, 1).await);
    only_off(on, "a tenure's slot", s.dispatch(&bound, 0).await);
    assert_eq!(s.dispatch(&open, 0).await?, root, "a used slot");

    // What was sent before runs out by its own rules.
    assert!(s.permit(&root).await?.is_some());
    let child = s.act("lead", &root, delegate()).await?;
    assert!(s.permit(&child).await?.is_some());
    assert!(list_grants(ctx, &alice).await?.contains(&open));
    revoke_grant(ctx, &alice, &open.id).await?;
    assert_eq!(s.permit(&root).await?, None);
    assert_eq!(s.permit(&child).await?, None);
    Ok(())
}

#[tokio::test]
async fn personal_grants_are_issued_and_used_only_while_the_switch_is_off() -> Result {
    personal_grants(false).await?;
    personal_grants(true).await
}

async fn budgets(on: bool) -> Result {
    let s = Senate::open().await?;
    let ctx = &s.0.requests;
    let before = s.ask("lead").await?;
    let held = s.approve("alice", &before).await?;
    assert!(held.meta.contains_key(meta::DELEGATION_BUDGET));
    let shown = s.ask("lead").await?;
    let preview = async |root: &Event| {
        let read = PreviewDelegation(root.committee.clone(), root.seq);
        Box::pin(invoke(ctx, &s.alice(), None, read)).await
    };
    let confirmed = preview(&shown).await?;
    assert!(confirmed.budget.is_some());
    s.1.set_appointed_authority(on).await?;

    // Terms shown before the switch are not approved under other ones.
    let confirm = ThreadOperation::ConfirmAuthorization { preview: confirmed };
    let confirm = s.act("alice", &shown, confirm).await;
    assert_eq!(confirm.is_ok(), !on, "{confirm:?}");
    assert!(confirm.err().is_none_or(|e| e.status() == 409));

    // The person's approval stands. Only the budget is no longer added.
    let root = s.ask("lead").await?;
    assert_eq!(preview(&root).await?.budget.is_some(), !on);
    let approval = s.approve("alice", &root).await?;
    let auth = ExecutionAuthPayload::of(&approval).expect("an approval");
    assert_eq!(auth.mode, ExecutionAuthMode::Direct);
    assert_eq!(auth.target_event_id, Some(root.id.clone()));
    assert_eq!(approval.meta.contains_key(meta::DELEGATION_BUDGET), !on);
    assert_eq!(s.act("lead", &root, delegate()).await.is_ok(), !on);
    assert_eq!(s.approve("alice", &root).await?, approval, "a retry");

    // A budget issued before is used up, repeated and revoked as before.
    assert_eq!(s.approve("alice", &before).await?, held);
    let child = s.act("lead", &before, delegate()).await?;
    assert!(s.permit(&child).await?.is_some());
    s.act("alice", &before, ThreadOperation::RevokeDelegation)
        .await?;
    assert_eq!(s.permit(&child).await?, None);
    Ok(())
}

#[tokio::test]
async fn an_approval_carries_a_budget_only_while_the_switch_is_off() -> Result {
    budgets(false).await?;
    budgets(true).await
}

/// A request the desk forwards to web, approved by its proxy as it is written.
fn stamped(source: &Event) -> NewEvent {
    let from = Locator::on(source.committee.clone(), source.from.clone());
    let origin = Origin {
        locator: from,
        thread: source.seq,
    };
    let auth = serde_json::json!({
        "authorized_by": "alice",
        "mode": {"kind": "secretary_proxy", "secretary": "desk"}
    });
    NewEvent::new(at("web"), Kind::Request, Address::Speaker, "build it")
        .to(Address::senator(&seat("worker")))
        .with_meta(meta::ORIGIN, origin.value())
        .with_meta(meta::ACTED_BY, "desk".into())
        .with_meta(meta::EXECUTION_AUTH, auth)
}

async fn proxies(on: bool, minutes: Option<i64>) -> Result {
    let s = Senate::open().await?;
    let held = proxy(minutes);
    s.proxies(Some(vec![held.clone()])).await?;
    let before = s.ask("worker").await?;
    let approved = s.approve("desk", &before).await?;
    let sent = stamped(&before);
    let stored = s.send(sent.clone()).await?;
    s.1.set_appointed_authority(on).await?;

    let root = s.ask("worker").await?;
    only_off(on, "a proxy's approval", s.approve("desk", &root).await);
    let root = s.ask("worker").await?;
    let forward = ThreadOperation::Forward {
        to: "web::senator::worker".parse()?,
        note: None,
        authorize: true,
    };
    only_off(on, "a proxy's forward", s.act("desk", &root, forward).await);
    only_off(on, "a stamped event", s.send(stamped(&root)).await);

    // Already decided, or refusing: neither is a new approval.
    assert_eq!(s.approve("desk", &before).await?, approved);
    assert_eq!(s.send(sent).await?, stored);
    let root = s.ask("worker").await?;
    let refuse = ThreadOperation::Authorize { refuse: true };
    let refused = s.act("desk", &root, refuse).await?;
    assert!(refused.meta.contains_key(meta::EXECUTION_REFUSED));
    // The person still approves what the proxy no longer can.
    let root = s.ask("worker").await?;
    s.approve("alice", &root).await?;
    Ok(())
}

#[tokio::test]
async fn a_proxy_approves_only_while_the_switch_is_off() -> Result {
    proxies(false, None).await?;
    proxies(true, None).await?;
    proxies(true, Some(30)).await
}

async fn proxy_rights(on: bool) -> Result {
    let s = Senate::open().await?;
    let held = proxy(Some(30));
    s.proxies(Some(vec![held.clone()])).await?;
    s.1.set_appointed_authority(on).await?;
    // As it is, unmentioned, or shorter.
    s.proxies(Some(vec![held.clone()])).await?;
    s.proxies(None).await?;
    only_off(on, "longer", s.proxies(Some(vec![proxy(Some(60))])).await);
    only_off(on, "endless", s.proxies(Some(vec![proxy(None)])).await);
    s.proxies(Some(vec![proxy(Some(10))])).await?;
    s.proxies(Some(vec![])).await?;
    only_off(on, "a new one", s.proxies(Some(vec![held])).await);
    Ok(())
}

#[tokio::test]
async fn proxy_rights_only_shrink_while_the_switch_is_on() -> Result {
    proxy_rights(false).await?;
    proxy_rights(true).await
}

async fn task_grants(on: bool) -> Result {
    use IntelligentTaskKind::{BriefTop, MemoryDigest, RouteSelection};
    let s = Senate::open().await?;
    let to = |kinds: &[IntelligentTaskKind], committees: Option<&[&str]>| {
        Some(IntelligentTaskGrant {
            kinds: kinds.iter().copied().collect(),
            committees: committees.map(|list| list.iter().map(|c| at(c)).collect()),
        })
    };
    let held = to(&[RouteSelection, BriefTop], Some(&["ios", "web"]));
    s.tasks(held.clone()).await?;
    s.1.set_appointed_authority(on).await?;

    s.tasks(held.clone()).await?;
    let more = to(&[RouteSelection, BriefTop, MemoryDigest], Some(&["ios"]));
    only_off(on, "another kind", s.tasks(more).await);
    s.tasks(held.clone()).await?;
    let wider = to(&[RouteSelection], None);
    only_off(on, "every committee", s.tasks(wider).await);
    s.tasks(to(&[RouteSelection], Some(&["ios"]))).await?;
    only_off(on, "what was given up", s.tasks(held).await);
    s.tasks(None).await?;
    let again = to(&[RouteSelection], Some(&["ios"]));
    only_off(on, "a new one", s.tasks(again).await);
    Ok(())
}

#[tokio::test]
async fn task_grants_only_shrink_while_the_switch_is_on() -> Result {
    task_grants(false).await?;
    task_grants(true).await
}
