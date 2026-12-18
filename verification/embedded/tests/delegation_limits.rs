//! A reservation records authority at submission. The writer checks it again at claim.
use sins::{
    CommitteeSeatAction,
    api::{SetCommitteeSeat, ThreadOperation},
    prelude::*,
    procedure::*,
};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn queued_work_depends_on_both_live_seats_and_an_open_parent()
-> Result<(), Box<dyn std::error::Error>> {
    let ci = &Credentials::generate()?;
    let policy = |id| ServiceExecutionPolicy {
        id,
        committee: "ios".parse().unwrap(),
        chair: "lead".parse().unwrap(),
        prompt: "Review".into(),
        max_runs: 3,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let grant = policy(EventId::new());
    let ordinary = policy(EventId::new());
    let worker: SenatorName = "reviewer".parse()?;
    let senate = Senate::charter("demo")
        .service("ci", ci)
        .appoint_speaker("ci")
        .agent("lead", "ci")
        .agent("alternate", "ci")
        .agent("reviewer", "ci")
        .authorize_dispatch("ios", "lead")
        .mandate(ordinary.clone(), |_| async {
            panic!("unexpected ordinary execution")
        })
        .delegable_mandate(grant.clone(), [worker.clone()], |_| async {
            panic!("unexpected worker execution")
        })
        .convene()
        .await?;
    let c = senate.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    let root = |policy_id| SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate { policy_id, slot: 0 },
    };
    let parent = c.invoke(ci, root(grant.id.clone())).await?;
    let child = |parent, slot| DelegateTask {
        parent,
        slot,
        id: EventId::new(),
        chair: grant.chair.clone(),
        worker: worker.clone(),
    };
    let reserve = |slot| child(parent.clone(), slot);
    let seat = |action| {
        SetSeat(
            grant.committee.clone(),
            SetCommitteeSeat {
                senator: worker.clone(),
                action,
                id: EventId::new(),
                acted_by: None,
                duty: None,
                keep_alias: false,
            },
        )
    };
    assert!(c.invoke(ci, reserve(1)).await.is_err());
    c.invoke(ci, seat(CommitteeSeatAction::Join)).await?;
    let plain = c.invoke(ci, root(ordinary.id)).await?;
    assert!(c.invoke(ci, child(plain, 1)).await.is_err());

    let queued = c.invoke(ci, reserve(1)).await?;
    let claim = || ExecuteTask(queued.clone());
    c.join_as_chair(ci, "ios", "alternate").await?;
    assert!(c.invoke(ci, claim()).await.is_err());
    c.join_as_chair(ci, "ios", "lead").await?;
    c.invoke(ci, seat(CommitteeSeatAction::Unseat)).await?;
    assert!(c.invoke(ci, claim()).await.is_err());
    c.invoke(ci, seat(CommitteeSeatAction::Join)).await?;

    c.invoke(
        ci,
        TaskCommand {
            id: EventId::new(),
            committee: parent.committee.clone(),
            root: parent.root,
            from: Address::Senator(grant.chair.clone()),
            operation: ThreadOperation::Close {
                hold: false,
                decision: None,
                reason: Some("cancelled".into()),
            },
        },
    )
    .await?;
    assert!(c.invoke(ci, reserve(2)).await.is_err());
    assert!(c.invoke(ci, claim()).await.is_err());
    assert!(c.invoke(ci, GetExecution(queued)).await?.is_none());
    let status = c.invoke(ci, GetMandateStatus(grant.id)).await?;
    assert_eq!(status.reserved_slots, vec![0, 1]);
    senate.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn archived_committee_allows_revocation_without_live_agents()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("archive.db");
    let room: CommitteeId = "ios".parse()?;
    let store = sins::storage::SqliteStore::open(&db).await?;
    store
        .append(
            sins::CommitteeArchive {
                archived: true,
                by: sins::Name::new("alice")?,
            }
            .event(room.clone(), EventId::new(), "archived".into()),
        )
        .await?;
    drop(store);
    let ci = Credentials::generate()?;
    let id = EventId::new();
    let policy = ServiceExecutionPolicy {
        id: id.clone(),
        committee: room,
        chair: "lead".parse()?,
        prompt: "Review".into(),
        max_runs: 2,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let senate = Senate::charter("demo")
        .sqlite(&db)
        .person("alice", &Credentials::generate()?)
        .service("ci", &ci)
        .agent("lead", "ci")
        .agent("dev", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .delegable_mandate(policy, ["dev".parse()?], |_| async { panic!("no work") })
        .convene()
        .await?;
    let c = senate.client();
    let seq = c.invoke(&ci, RevokeMandate(id.clone())).await?;
    assert_eq!(
        c.invoke(&ci, GetMandateStatus(id)).await?.revoked_at,
        Some(seq)
    );
    senate.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn only_an_explicit_worker_set_can_share_a_service_policy()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("policy.db");
    let ci = Credentials::generate()?;
    let bob = Credentials::generate()?;
    let grant = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Review".into(),
        max_runs: 3,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let draft = || {
        Senate::charter("demo")
            .sqlite(&file)
            .person("bob", &bob)
            .service("ci", &ci)
            .appoint_speaker("ci")
            .agent("lead", "ci")
            .agent("dev", "ci")
            .agent("review", "ci")
            .agent("other", "bob")
            .authorize_dispatch("ios", "lead")
    };
    let build = |policy: ServiceExecutionPolicy, workers: &[&str]| {
        let names = workers
            .iter()
            .map(|name| name.parse::<SenatorName>().unwrap())
            .collect::<Vec<_>>();
        draft().delegable_mandate(policy, names, |_| async {
            panic!("startup must not execute")
        })
    };
    for invalid in [
        &[][..],
        &["lead"],
        &["unknown"],
        &["other"],
        &["bob"],
        &["dev", "dev"],
    ] {
        assert!(build(grant.clone(), invalid).convene().await.is_err());
    }
    assert!(
        build(
            ServiceExecutionPolicy {
                max_runs: 1,
                ..grant.clone()
            },
            &["dev"]
        )
        .convene()
        .await
        .is_err()
    );
    assert!(
        build(
            ServiceExecutionPolicy {
                expires_at: SystemTime::UNIX_EPOCH.into(),
                ..grant.clone()
            },
            &["dev"]
        )
        .convene()
        .await
        .is_err()
    );
    assert!(!file.exists());
    build(grant.clone(), &["dev", "review"])
        .convene()
        .await?
        .adjourn()
        .await?;
    assert!(build(grant.clone(), &["dev"]).convene().await.is_err());
    assert!(
        draft()
            .mandate(grant.clone(), |_| async { Ok(String::new()) })
            .convene()
            .await
            .is_err()
    );
    build(grant, &["review", "dev"])
        .convene()
        .await?
        .adjourn()
        .await?;
    Ok(())
}
