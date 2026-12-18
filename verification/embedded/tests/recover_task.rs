//! Recovery is a normal authenticated read, independent of execution authority.
use sins::{
    api::{Heartbeat, SetCommitteeVisibility},
    prelude::*,
    procedure::*,
};
use std::time::{Duration, SystemTime};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn resolve(task: &TaskRef) -> ResolveTask {
    ResolveTask {
        epoch: task.epoch.clone(),
        committee: task.committee.clone(),
        id: task.id.clone(),
    }
}

#[tokio::test]
async fn private_recovery_checks_membership_scope_epoch_and_root() -> Result<()> {
    let alice = &Credentials::generate()?;
    let bob = &Credentials::generate()?;
    let senate = Senate::charter("demo")
        .person("alice", alice)
        .person("bob", bob)
        .agent("lead", "alice")
        .convene()
        .await?;
    let c = senate.client();
    let room: CommitteeId = "ios".parse()?;
    c.invoke(
        alice,
        SetVisibility(
            room.clone(),
            SetCommitteeVisibility {
                private: true,
                members: Some(vec![]),
                id: EventId::new(),
            },
        ),
    )
    .await?;
    let sender = Address::Senator("alice".parse()?);
    let ticket = c
        .invoke(
            alice,
            SubmitTask(RequestTask {
                id: EventId::new(),
                committee: room.clone(),
                from: sender.clone(),
                to: Address::Senator("lead".parse()?),
                body: "Review".into(),
            }),
        )
        .await?;
    let reply = c
        .append(
            alice,
            NewEvent::new(room.clone(), Kind::Note, sender.clone(), "follow up")
                .in_thread(ticket.root),
        )
        .await?
        .event;
    let note = c
        .append(alice, NewEvent::new(room, Kind::Note, sender, "other"))
        .await?
        .event;
    let key = resolve(&ticket);
    let outside = alice.clone().from_committee("android".parse()?);
    for who in [bob, &outside] {
        assert_eq!(c.invoke(who, key.clone()).await.unwrap_err().status(), 404);
    }
    let mut stale = key.clone();
    stale.epoch.push_str("-stale");
    assert_eq!(c.invoke(alice, stale).await.unwrap_err().status(), 409);
    for id in [reply.id, note.id] {
        assert_eq!(
            c.invoke(alice, ResolveTask { id, ..key.clone() })
                .await
                .unwrap_err()
                .status(),
            404
        );
    }
    assert!(
        c.invoke(
            alice,
            ResolveTask {
                id: EventId::new(),
                ..key.clone()
            }
        )
        .await?
        .is_none()
    );
    assert_eq!(c.invoke(alice, key).await?, Some(ticket));
    senate.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn revoked_parent_and_child_are_recoverable_without_an_executor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ci = &Credentials::generate()?;
    let other = &Credentials::generate()?;
    let room: CommitteeId = "ios".parse()?;
    let chair: SenatorName = "lead".parse()?;
    let worker: SenatorName = "dev".parse()?;
    let charter = || {
        Senate::charter("demo")
            .sqlite(dir.path().join("tasks.sqlite"))
            .service("ci", ci)
            .service("other", other)
            .agent("lead", "ci")
            .agent("dev", "ci")
            .appoint_speaker("ci")
            .authorize_dispatch("ios", "lead")
    };
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: room.clone(),
        chair: chair.clone(),
        prompt: "Check report".into(),
        max_runs: 2,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let s = charter()
        .delegable_mandate(policy.clone(), [worker.clone()], |_| async {
            panic!("recovery ran work")
        })
        .convene()
        .await?;
    let c = s.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    c.invoke(
        ci,
        SendHeartbeat(
            room.clone(),
            Heartbeat {
                agent: worker.clone(),
                sessions: 1,
                cursor: Seq::ZERO,
                dir: None,
                branch: None,
                left: false,
                paused: false,
                hosted: None,
            },
        ),
    )
    .await?;
    let parent = c
        .invoke(
            ci,
            SubmitBoundTask {
                id: EventId::new(),
                mandate: Mandate {
                    policy_id: policy.id.clone(),
                    slot: 0,
                },
            },
        )
        .await?;
    let child = c
        .invoke(
            ci,
            DelegateTask {
                parent: parent.clone(),
                chair,
                worker,
                id: EventId::new(),
                slot: 1,
            },
        )
        .await?;
    c.invoke(ci, RevokeMandate(policy.id.clone())).await?;
    let before = c.invoke(ci, GetMandateStatus(policy.id.clone())).await?;
    assert_eq!(c.invoke(ci, resolve(&child)).await?, Some(child.clone()));
    assert_eq!(c.invoke(ci, GetMandateStatus(policy.id)).await?, before);
    s.adjourn().await?;

    let restored = charter().convene().await?;
    let c = restored.client();
    let events = c.events(ci, &room, Default::default()).await?;
    for task in [parent, child] {
        assert_eq!(
            c.invoke(other, resolve(&task)).await.unwrap_err().status(),
            404
        );
        assert_eq!(c.invoke(ci, resolve(&task)).await?, Some(task.clone()));
        assert!(c.invoke(ci, GetExecution(task)).await?.is_none());
    }
    assert_eq!(c.events(ci, &room, Default::default()).await?, events);
    restored.adjourn().await?;
    Ok(())
}

/// S4.4 could commit both registry keys and then fail before the root append.
#[tokio::test]
async fn legacy_reservation_without_root_is_readable_after_revocation() -> Result<()> {
    use sins::storage::SqliteStore;
    let dir = tempfile::tempdir()?;
    let donor = dir.path().join("reference.db");
    let db = dir.path().join("legacy.db");
    let ci = &Credentials::generate()?;
    let other = &Credentials::generate()?;
    let room: CommitteeId = "ios".parse()?;
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: room.clone(),
        chair: "lead".parse()?,
        prompt: "Do not execute".into(),
        max_runs: 2,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let charter = |file: &std::path::Path| {
        Senate::charter("demo")
            .sqlite(file)
            .service("ci", ci)
            .service("other", other)
            .agent("lead", "ci")
            .agent("dev", "ci")
            .appoint_speaker("ci")
            .authorize_dispatch("ios", "lead")
            .delegable_mandate(policy.clone(), ["dev".parse().unwrap()], |_| async {
                panic!("read must not execute")
            })
    };
    let id = EventId::new();
    let mandate = |slot| Mandate {
        policy_id: policy.id.clone(),
        slot,
    };
    let submit = || SubmitBoundTask {
        id: id.clone(),
        mandate: mandate(0),
    };
    // Obtain a genuine digest without copying the engine's hashing code.
    let source = charter(&donor).convene().await?;
    source.client().join_as_chair(ci, "ios", "lead").await?;
    source.client().invoke(ci, submit()).await?;
    source.adjourn().await?;
    {
        let store = SqliteStore::open(&donor).await?;
        let key = format!("append-receipt:{room}:{id}");
        let saved = store.registry_value(&key).await?.unwrap();
        let legacy = serde_json::json!({"v1":saved["v1"].as_str().unwrap(),"target":room});
        let empty = SqliteStore::open(&db).await?;
        assert!(empty.insert_registry(&key, legacy.clone()).await?);
        assert!(
            empty
                .insert_registry(&format!("service-task:v1:{}:0", policy.id), legacy)
                .await?
        );
    }

    let senate = charter(&db).convene().await?;
    let c = senate.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    let epoch = c.me(ci).await?.epoch;
    let inspect = |id: EventId, slot| InspectReservation {
        epoch: epoch.clone(),
        committee: room.clone(),
        id,
        mandate: mandate(slot),
    };
    let gap = || inspect(id.clone(), 0);
    let absent = || ResolveTask {
        epoch: epoch.clone(),
        committee: room.clone(),
        id: id.clone(),
    };
    let found = EventId::new();
    assert!(matches!(
        c.invoke(ci, inspect(found.clone(), 1)).await?,
        ReservationState::Missing
    ));
    let task = c
        .invoke(
            ci,
            SubmitBoundTask {
                id: found.clone(),
                mandate: mandate(1),
            },
        )
        .await?;
    assert!(
        matches!(c.invoke(ci,inspect(found,1)).await?,ReservationState::Registered(r) if r==task)
    );
    let events = c.events(ci, &room, Default::default()).await?;
    assert!(c.invoke(other, gap()).await.is_err());
    assert!(c.invoke(ci, inspect(id.clone(), 1)).await.is_err());
    assert!(matches!(
        c.invoke(ci, gap()).await?,
        ReservationState::ReservedWithoutRoot
    ));
    assert_eq!(c.invoke(ci, absent()).await?, None);
    assert_eq!(c.events(ci, &room, Default::default()).await?, events);
    c.invoke(ci, RevokeMandate(policy.id.clone())).await?;
    senate.adjourn().await?;

    let reopened = charter(&db).convene().await?;
    let c = reopened.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    let events = c.events(ci, &room, Default::default()).await?;
    assert!(matches!(
        c.invoke(ci, gap()).await?,
        ReservationState::ReservedWithoutRoot
    ));
    assert_eq!(c.invoke(ci, submit()).await.unwrap_err().status(), 403);
    assert_eq!(c.invoke(ci, absent()).await?, None);
    assert_eq!(c.events(ci, &room, Default::default()).await?, events);
    reopened.adjourn().await?;
    Ok(())
}
