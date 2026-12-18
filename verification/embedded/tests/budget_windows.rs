//! One explicit family spans three windows. Reopening the same database must
//! neither mint more slots nor narrow a withdrawal to the current window.
use sins::{prelude::*, procedure::*};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn only_the_current_window_spends_slots_and_revocation_covers_the_family()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let ci = &Credentials::generate()?;
    let now = SystemTime::now();
    let half = Duration::from_secs(15 * 60);
    let schedule = BudgetSchedule {
        starts_at: (now - half).into(),
        periods: 3,
    };
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Inspect the report".into(),
        expires_at: (now + half).into(),
        max_runs: 2,
    };
    let windows = schedule.windows(&policy)?;
    let current = &windows[1];
    assert!(current.contains(now.into()));
    let worker: SenatorName = "dev".parse()?;
    let charter = |terms| {
        Senate::charter("demo")
            .sqlite(dir.path().join("budget.db"))
            .service("ci", ci)
            .appoint_speaker("ci")
            .agent("lead", "ci")
            .agent("dev", "ci")
            .authorize_dispatch("ios", "lead")
            .scheduled_mandate(
                policy.clone(),
                terms,
                [worker.clone()],
                |_: DelegatedWork| async { panic!("withdrawn work must never run") },
            )
    };
    let submit = |window: &BudgetWindow, id| SubmitBoundTask {
        id,
        mandate: Mandate {
            policy_id: window.policy_id.clone(),
            slot: 0,
        },
    };
    let senate = charter(schedule).convene().await?;
    let c = senate.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    for inactive in [&windows[0], &windows[2]] {
        assert!(
            c.invoke(ci, submit(inactive, EventId::new()))
                .await
                .is_err()
        );
    }
    let task = c.invoke(ci, submit(current, EventId::new())).await?;
    senate.adjourn().await?;

    let changed = BudgetSchedule {
        starts_at: (now - half - Duration::from_secs(1)).into(),
        ..schedule
    };
    assert!(charter(changed).convene().await.is_err());
    let reopened = charter(schedule).convene().await?;
    let c = reopened.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    assert_eq!(c.invoke(ci, submit(current, task.id.clone())).await?, task);
    assert_eq!(
        c.invoke(ci, submit(current, EventId::new()))
            .await
            .unwrap_err()
            .status(),
        409
    );
    let seq = c
        .invoke(ci, RevokeMandate(current.policy_id.clone()))
        .await?;
    reopened.adjourn().await?;

    let restored = charter(schedule).convene().await?;
    let c = restored.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    for window in &windows {
        let status = c
            .invoke(ci, GetMandateStatus(window.policy_id.clone()))
            .await?;
        assert_eq!(status.revoked_at, Some(seq));
        assert_eq!(
            status.reserved_slots,
            if window == current { vec![0] } else { vec![] }
        );
    }
    assert!(c.invoke(ci, ExecuteTask(task.clone())).await.is_err());
    assert_eq!(c.invoke(ci, GetTask(task.clone())).await?.reference, task);
    restored.adjourn().await?;
    Ok(())
}
