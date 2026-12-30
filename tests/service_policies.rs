#![cfg(feature = "memory")]
//! What a service execution policy does after its deadline, seen by the host
//! that restarts with it and by the service that retries its work.
//!
//! No test waits for a deadline. A store that accepted a policy keeps only a
//! hash of its terms, so a test writes that hash for terms whose deadline has
//! already passed.

use sha2::{Digest, Sha256};
use sins::engine::{Authenticate, ServerConfig, ServerError, ServiceSpeakerPolicy};
use sins::prelude::*;
use sins::procedure::*;
use sins::roster::PrincipalKind;
use sins::storage::{LogStore, MemoryStore};
use sins::{Name, Principal, RosterConfig, SeatedAgent};
use std::sync::{Arc, Mutex, OnceLock};

type Out = Result<(), Box<dyn std::error::Error>>;
type Calls = Arc<Mutex<Vec<(EventId, u8)>>>;

/// The bearer token is the principal's name.
struct Names;

#[async_trait::async_trait]
impl Authenticate for Names {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        ["ci", "cd", "alice"]
            .contains(&token)
            .then(|| Name::new(token).ok())
            .flatten()
    }
}

/// A log that outlives the Senates started over it.
struct Log {
    memory: Option<Arc<dyn LogStore>>,
    dir: tempfile::TempDir,
}

impl Log {
    fn each() -> Result<Vec<Self>, std::io::Error> {
        let memory: Arc<dyn LogStore> = Arc::new(MemoryStore::new());
        let mut all = vec![Self {
            memory: Some(memory),
            dir: tempfile::tempdir()?,
        }];
        if cfg!(feature = "log") {
            all.push(Self {
                memory: None,
                dir: tempfile::tempdir()?,
            });
        }
        Ok(all)
    }

    async fn store(&self) -> Result<Arc<dyn LogStore>, sins::storage::LogError> {
        match &self.memory {
            Some(store) => Ok(store.clone()),
            None => {
                let file = self.dir.path().join("senate.db");
                sins::storage::connect(&format!("sqlite:{}", file.display())).await
            }
        }
    }

    /// Leave the store as it is once it has accepted `policy`.
    async fn accept(&self, policy: &ServiceExecutionPolicy, bound: bool) -> Out {
        let store = self.store().await?;
        store
            .put_registry(&key(&policy.id), Some(hash(policy, bound).into()))
            .await?;
        store.close().await?;
        Ok(())
    }

    /// Start with fixed and task-bound policies that record their runs. Slot
    /// one of each fails.
    async fn start(
        &self,
        fixed: &[&ServiceExecutionPolicy],
        bound: &[&ServiceExecutionPolicy],
        calls: &Calls,
    ) -> Result<Kernel, ServerError> {
        Warnings::seen();
        let ci = Name::new("ci").unwrap();
        let service =
            |name: &str| Principal::of_kind(Name::new(name).unwrap(), PrincipalKind::Service);
        let roster = RosterConfig {
            speaker: Some("senator::ci".parse().unwrap()),
            secretaries: Default::default(),
            principals: vec![
                service("ci"),
                // May not read the committee of these policies.
                Principal {
                    committees: Some(["android".parse().unwrap()].into()),
                    ..service("cd")
                },
                Principal::new(Name::new("alice").unwrap()),
            ],
            agents: vec![SeatedAgent::new("lead".parse().unwrap(), ci.clone())],
        };
        let store = self.store().await.unwrap();
        let mut builder = Kernel::builder(ServerConfig::new(roster, vec![]), store)
            .auth(Arc::new(Names))
            .service_speaker(ServiceSpeakerPolicy::new(
                ci,
                [("ios".parse().unwrap(), "lead".parse().unwrap())],
            ));
        let record = |calls: &Calls, work: ServiceWork| {
            calls.lock().unwrap().push((work.policy.id, work.slot));
            std::future::ready(if work.slot == 1 {
                Err("synthetic".to_owned())
            } else {
                Ok("done".to_owned())
            })
        };
        for policy in fixed {
            let calls = calls.clone();
            builder = builder.service_executor((*policy).clone(), move |w| record(&calls, w));
        }
        for policy in bound {
            let calls = calls.clone();
            builder = builder.mandate((*policy).clone(), move |w: TaskWork| record(&calls, w.work));
        }
        builder.start_embedded().await
    }
}

/// Every warning of this process, as text. One subscriber serves all tests:
/// installing one per test races with tests that log on other threads.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    fn seen() -> &'static Self {
        static SEEN: OnceLock<Warnings> = OnceLock::new();
        SEEN.get_or_init(|| {
            let seen = Warnings::default();
            tracing::subscriber::set_global_default(seen.clone()).unwrap();
            seen
        })
    }

    fn naming(id: &EventId) -> usize {
        let id = id.to_string();
        let seen = Self::seen().0.lock().unwrap();
        seen.iter().filter(|w| w.contains(&id)).count()
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Text(String);
        impl tracing::field::Visit for Text {
            fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{f}={v:?} "));
            }
        }
        let mut text = Text(String::new());
        event.record(&mut text);
        self.0.lock().unwrap().push(text.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn key(id: &EventId) -> String {
    format!("service-execution:v1:{id}")
}

/// The stored form of a policy's terms, unchanged since the first release
/// that had policies.
fn hash(p: &ServiceExecutionPolicy, bound: bool) -> String {
    let mut terms = serde_json::json!([
        "ci",
        p.committee,
        p.chair,
        p.prompt,
        p.expires_at,
        p.max_runs
    ]);
    if bound {
        terms = serde_json::json!(["task-bound-v1", terms]);
    }
    hex::encode(Sha256::digest(terms.to_string()))
}

fn policy(expires_at: chrono::DateTime<chrono::Utc>) -> ServiceExecutionPolicy {
    ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse().unwrap(),
        chair: "lead".parse().unwrap(),
        prompt: "Count reports".into(),
        expires_at,
        max_runs: 3,
    }
}

fn live() -> ServiceExecutionPolicy {
    policy(chrono::Utc::now() + chrono::Duration::hours(1))
}

fn past() -> ServiceExecutionPolicy {
    policy(chrono::Utc::now() - chrono::Duration::hours(1))
}

fn who(name: &str) -> Credentials {
    Credentials::bearer(name)
}

fn refusal(result: Result<Kernel, ServerError>) -> String {
    match result {
        Err(error @ ServerError::Config(_)) => error.to_string(),
        Err(other) => panic!("not a configuration error: {other}"),
        Ok(_) => panic!("the Senate started"),
    }
}

#[tokio::test]
async fn a_known_policy_past_its_deadline_starts_and_grants_nothing() -> Out {
    for log in Log::each()? {
        let calls = Calls::default();
        let (fixed, bound, other) = (past(), past(), live());
        log.accept(&fixed, false).await?;
        log.accept(&bound, true).await?;

        let senate = log.start(&[&fixed, &other], &[&bound], &calls).await?;
        let mut expired: Vec<_> = senate.mandates().expired().map(|m| m.id).collect();
        expired.sort();
        let mut expected = [&fixed.id, &bound.id];
        expected.sort();
        assert_eq!(expired, expected);
        let c = senate.client();
        c.join_as_chair(&who("ci"), "ios", "lead").await?;
        let run = c.run_service_task(&who("ci"), &fixed.id, 0).await;
        assert_eq!(run.unwrap_err().status(), 403);
        let submit = SubmitBoundTask {
            id: EventId::new(),
            mandate: Mandate {
                policy_id: bound.id.clone(),
                slot: 0,
            },
        };
        let submitted = c.invoke(&who("ci"), submit).await;
        assert_eq!(submitted.unwrap_err().status(), 403);
        assert!(calls.lock().unwrap().is_empty());

        // The policy beside them is unaffected.
        let run = c.run_service_task(&who("ci"), &other.id, 0).await?;
        assert_eq!(run.status, ServiceRunStatus::Succeeded);
        assert_eq!(*calls.lock().unwrap(), [(other.id, 0)]);
        senate.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn starting_with_an_expired_policy_warns_once_and_names_it() -> Out {
    let log = &Log::each()?[0];
    let (old, beside) = (past(), live());
    log.accept(&old, false).await?;
    let senate = log.start(&[&old, &beside], &[], &Calls::default()).await?;
    assert_eq!(
        (Warnings::naming(&old.id), Warnings::naming(&beside.id)),
        (1, 0)
    );
    senate.shutdown().await?;
    Ok(())
}

/// The hash was made by SINS 0.7.0's rule, outside this crate.
#[tokio::test]
async fn terms_stored_by_an_earlier_version_are_recognized() -> Out {
    let old = ServiceExecutionPolicy {
        id: "01JGFJJZ00000000000000000A".parse()?,
        ..policy("2025-01-01T00:00:00Z".parse()?)
    };
    let store: Arc<dyn LogStore> = Arc::new(MemoryStore::new());
    store
        .put_registry(
            &key(&old.id),
            Some("3ff471818f836be678ed6683c85afebb156a5c02bc49acade449019cb91fee03".into()),
        )
        .await?;
    let log = Log {
        memory: Some(store),
        dir: tempfile::tempdir()?,
    };
    log.start(&[&old], &[], &Calls::default())
        .await?
        .shutdown()
        .await?;
    Ok(())
}

#[tokio::test]
async fn new_or_changed_terms_past_their_deadline_are_refused_by_name() -> Out {
    for log in Log::each()? {
        let calls = Calls::default();
        let (new, beside) = (past(), live());
        let error = refusal(log.start(&[&new, &beside], &[], &calls).await);
        assert!(error.contains(&new.id.to_string()), "{error}");
        // Nothing was bound: the terms can still be corrected under this ID.
        let store = log.store().await?;
        assert_eq!(store.registry("service-execution:").await?, []);
        store.close().await?;

        let old = past();
        log.accept(&old, false).await?;
        for changed in [
            ServiceExecutionPolicy {
                prompt: "Count other reports".into(),
                ..old.clone()
            },
            ServiceExecutionPolicy {
                expires_at: old.expires_at + chrono::Duration::nanoseconds(1),
                ..old.clone()
            },
            ServiceExecutionPolicy {
                expires_at: beside.expires_at,
                ..old.clone()
            },
        ] {
            let error = refusal(log.start(&[&changed, &beside], &[], &calls).await);
            assert!(error.contains(&old.id.to_string()), "{error}");
            assert!(!error.contains(&beside.id.to_string()), "{error}");
        }
        // The same ID and terms in the other mode are different authority.
        let error = refusal(log.start(&[], &[&old], &calls).await);
        assert!(error.contains(&old.id.to_string()), "{error}");
        log.start(&[&old], &[], &calls).await?.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn invalid_terms_are_refused_by_name() -> Out {
    for bad in [
        ServiceExecutionPolicy {
            max_runs: 0,
            ..live()
        },
        ServiceExecutionPolicy {
            prompt: " ".into(),
            ..live()
        },
        ServiceExecutionPolicy {
            committee: "android".parse()?,
            ..live()
        },
        policy(chrono::Utc::now() + chrono::Duration::days(91)),
    ] {
        let log = &Log::each()?[0];
        let error = refusal(log.start(&[&live(), &bad], &[], &Calls::default()).await);
        assert!(error.contains(&bad.id.to_string()), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn a_retry_after_the_deadline_returns_the_recorded_state_to_its_author() -> Out {
    for log in Log::each()? {
        let calls = Calls::default();
        let (mut fixed, mut bound) = (live(), live());
        let senate = log.start(&[&fixed], &[&bound], &calls).await?;
        let c = senate.client();
        c.join_as_chair(&who("ci"), "ios", "lead").await?;
        let mut ran = Vec::new();
        for slot in [0, 1] {
            ran.push(c.run_service_task(&who("ci"), &fixed.id, slot).await?);
        }
        let mut tasks = Vec::new();
        for slot in [0, 2] {
            let submit = SubmitBoundTask {
                id: EventId::new(),
                mandate: Mandate {
                    policy_id: bound.id.clone(),
                    slot,
                },
            };
            tasks.push(c.invoke(&who("ci"), submit).await?);
        }
        let first = c.invoke(&who("ci"), ExecuteTask(tasks[0].clone())).await?;
        assert!(!first.duplicate);
        let before = calls.lock().unwrap().len();
        senate.shutdown().await?;

        // An hour later the same two policies are past their deadline.
        for (policy, is_bound) in [(&mut fixed, false), (&mut bound, true)] {
            policy.expires_at -= chrono::Duration::hours(2);
            log.accept(policy, is_bound).await?;
        }
        let senate = log.start(&[&fixed], &[&bound], &calls).await?;
        let c = senate.client();
        // Reading what was recorded needs no chair in place.
        for (slot, run) in ran.iter().enumerate() {
            let slot = u8::try_from(slot)?;
            let retry = c.run_service_task(&who("ci"), &fixed.id, slot).await?;
            assert!(retry.duplicate && retry.result.is_none());
            assert_eq!((&retry.id, retry.status), (&run.id, run.status));
        }
        assert_eq!(ran[1].status, ServiceRunStatus::Failed);
        let retry = c.invoke(&who("ci"), ExecuteTask(tasks[0].clone())).await?;
        assert!(retry.duplicate && retry.result.is_none());
        assert_eq!((retry.id, retry.status), (first.id, first.status));

        // A bound task's record is not the answer to a fixed run.
        let wrong = c.run_service_task(&who("ci"), &bound.id, 0).await;
        assert_eq!(wrong.unwrap_err().status(), 403);

        // Others learn nothing, not even that the policy or its committee exists.
        for name in ["cd", "alice"] {
            let mut said = Vec::new();
            for id in [&fixed.id, &EventId::new()] {
                let error = c.run_service_task(&who(name), id, 0).await.unwrap_err();
                assert_eq!(error.status(), 403, "{name}");
                said.push(error.message().replace(&id.to_string(), "ID"));
            }
            assert_eq!(said[0], said[1], "{name}");
            let task = c.invoke(&who(name), ExecuteTask(tasks[0].clone())).await;
            assert!(matches!(task.unwrap_err().status(), 403 | 404), "{name}");
        }
        let revoked = c.run_service_task(&who("nobody"), &fixed.id, 0).await;
        assert_eq!(revoked.unwrap_err().status(), 401);

        // What had not run stays refused.
        c.join_as_chair(&who("ci"), "ios", "lead").await?;
        let fresh = c.run_service_task(&who("ci"), &fixed.id, 2).await;
        assert_eq!(fresh.unwrap_err().status(), 403);
        let pending = c.invoke(&who("ci"), ExecuteTask(tasks[1].clone())).await;
        assert_eq!(pending.unwrap_err().status(), 403);
        assert_eq!(calls.lock().unwrap().len(), before);
        senate.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn refusals_tell_the_service_why_and_tell_others_nothing() -> Out {
    let log = &Log::each()?[0];
    let (fixed, bound, old) = (live(), live(), past());
    log.accept(&old, false).await?;
    let senate = log
        .start(&[&fixed, &old], &[&bound], &Calls::default())
        .await?;
    let c = senate.client();
    c.join_as_chair(&who("ci"), "ios", "lead").await?;
    let said = async |name: &str, id: &EventId, slot| {
        let error = c.run_service_task(&who(name), id, slot).await.unwrap_err();
        assert_eq!(error.status(), 403);
        error.message().replace(&id.to_string(), "ID")
    };
    let unknown = said("ci", &EventId::new(), 0).await;
    let mut reasons = vec![
        unknown.clone(),
        said("ci", &fixed.id, 3).await,
        said("ci", &bound.id, 0).await,
        said("ci", &old.id, 0).await,
    ];
    assert!(reasons[3].contains("expired"), "{}", reasons[3]);
    reasons.sort();
    reasons.dedup();
    assert_eq!(reasons.len(), 4, "{reasons:?}");
    for name in ["cd", "alice"] {
        for id in [&fixed.id, &old.id, &EventId::new()] {
            assert_eq!(said(name, id, 0).await, unknown);
        }
    }
    senate.shutdown().await?;
    Ok(())
}

/// This check runs before a store is asked, so it cannot tell a new policy from
/// one that was accepted long ago. Its advice has to be right for both.
#[tokio::test]
async fn an_expired_policy_refused_without_a_store_is_not_called_new() -> Out {
    let old = past();
    let started = Senate::charter("demo")
        .service("ci", &Credentials::generate()?)
        .appoint_speaker("ci")
        .agent("lead", "ci")
        .authorize_dispatch("ios", "lead")
        .service_executor(old.clone(), |_| async { Ok(String::new()) })
        .convene()
        .await;
    let Err(error) = started else {
        panic!("the Senate started")
    };
    let error = error.to_string();
    assert!(error.contains(&old.id.to_string()), "{error}");
    assert!(error.contains("Leave it out to start"), "{error}");
    Ok(())
}

/// So an earlier window stays closed if the clock is set back.
#[cfg(feature = "embedded")]
#[tokio::test]
async fn a_window_is_marked_as_used_with_its_first_task() -> Out {
    let (dir, ci, policy) = (tempfile::tempdir()?, Credentials::generate()?, live());
    let schedule = BudgetSchedule {
        starts_at: policy.expires_at - chrono::Duration::hours(2),
        periods: 3,
    };
    let windows = schedule.windows(&policy)?;
    let file = dir.path().join("senate.db");
    let senate = Senate::charter("demo")
        .sqlite(&file)
        .service("ci", &ci)
        .appoint_speaker("ci")
        .agent("lead", "ci")
        .agent("dev", "ci")
        .authorize_dispatch("ios", "lead")
        .scheduled_mandate(policy.clone(), schedule, ["dev".parse()?], |_| async {
            Ok(String::new())
        })
        .convene()
        .await?;
    let client = senate.client();
    for agent in ["lead", "dev"] {
        let beat = serde_json::json!({"agent": agent, "sessions": 1, "cursor": 0});
        let beat = SendHeartbeat("ios".parse()?, serde_json::from_value(beat)?);
        client.invoke(&ci, beat).await?;
    }
    let put = PutChair {
        committee: "ios".parse()?,
        senator: "lead".parse()?,
        acted_by: None,
    };
    client.invoke(&ci, put).await?;
    let submit = SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate {
            policy_id: windows[1].policy_id.clone(),
            slot: 0,
        },
    };
    client.invoke(&ci, submit).await?;
    senate.adjourn().await?;
    let store = sins::storage::connect(&format!("sqlite:{}", file.display())).await?;
    let used = store.registry("service-window:").await?;
    let mark = format!("service-window:v1:{}:1", policy.id);
    assert_eq!(used, [(mark, true.into())]);
    Ok(())
}

#[tokio::test]
async fn a_window_that_is_not_open_yet_is_not_called_expired() -> Out {
    let ci = Credentials::generate()?;
    let policy = live();
    let schedule = BudgetSchedule {
        starts_at: policy.expires_at - chrono::Duration::hours(2),
        periods: 4,
    };
    let windows = schedule.windows(&policy)?;
    let senate = Senate::charter("demo")
        .service("ci", &ci)
        .appoint_speaker("ci")
        .agent("lead", "ci")
        .agent("dev", "ci")
        .authorize_dispatch("ios", "lead")
        .scheduled_mandate(policy, schedule, ["dev".parse()?], |_| async {
            Ok(String::new())
        })
        .convene()
        .await?;
    for (window, reason) in [(&windows[0], "expired at"), (&windows[3], "opens at")] {
        let submit = SubmitBoundTask {
            id: EventId::new(),
            mandate: Mandate {
                policy_id: window.policy_id.clone(),
                slot: 0,
            },
        };
        let error = senate.client().invoke(&ci, submit).await.unwrap_err();
        assert_eq!(error.status(), 403);
        assert!(error.message().contains(reason), "{error}");
    }
    senate.adjourn().await?;
    Ok(())
}
