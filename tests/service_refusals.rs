#![cfg(all(feature = "embedded", feature = "log"))]
//! What a service is told when a committee's writer does not take its work.
//! Synthetic identities, an in-memory and a SQLite store.
use sins::{api::Heartbeat, prelude::*, procedure::*};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

struct World {
    senate: Senate,
    ci: Credentials,
    policy: ServiceExecutionPolicy,
    _dir: tempfile::TempDir,
}

impl World {
    async fn on(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let ci = Credentials::generate()?;
        let policy = ServiceExecutionPolicy {
            id: EventId::new(),
            committee: "ios".parse()?,
            chair: "lead".parse()?,
            prompt: "Count reports".into(),
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            max_runs: 8,
        };
        let mut charter = Senate::charter("demo");
        if sqlite {
            charter = charter.sqlite(dir.path().join("log.db"));
        }
        let senate = charter
            .service("ci", &ci)
            .appoint_speaker("ci")
            .agent("lead", "ci")
            .agent("second", "ci")
            .agent("dev", "ci")
            .authorize_dispatch("ios", "lead")
            .delegable_mandate(policy.clone(), ["dev".parse()?], |_| async {
                Ok("done".to_owned())
            })
            .convene()
            .await?;
        Ok(Self {
            senate,
            ci,
            policy,
            _dir: dir,
        })
    }

    async fn join(&self, agent: &str) -> Result {
        let beat = Heartbeat {
            agent: agent.parse()?,
            sessions: 1,
            cursor: Seq::ZERO,
            left: false,
            paused: false,
            dir: None,
            branch: None,
            hosted: None,
        };
        let beat = SendHeartbeat("ios".parse()?, beat);
        self.senate.client().invoke(&self.ci, beat).await?;
        Ok(())
    }

    async fn chair(&self, agent: &str) -> Result {
        let put = PutChair {
            committee: "ios".parse()?,
            senator: agent.parse()?,
            acted_by: None,
        };
        self.senate.client().invoke(&self.ci, put).await?;
        Ok(())
    }

    async fn reply(&self, task: &TaskRef) -> Result {
        let from = Address::senator(&"lead".parse()?);
        let reply = NewEvent::new("ios".parse()?, Kind::Note, from, "Hold on");
        let reply = reply.in_thread(task.root);
        self.senate.client().append(&self.ci, reply).await?;
        Ok(())
    }

    fn task(&self, slot: u8) -> SubmitBoundTask {
        SubmitBoundTask {
            id: EventId::new(),
            mandate: Mandate {
                policy_id: self.policy.id.clone(),
                slot,
            },
        }
    }

    fn part(&self, parent: &TaskRef, slot: u8) -> DelegateTask {
        DelegateTask {
            parent: parent.clone(),
            chair: self.policy.chair.clone(),
            worker: "dev".parse().unwrap(),
            id: EventId::new(),
            slot,
        }
    }

    /// The reason for a refusal, which has to say `all` of this.
    async fn refused<P: Procedure>(&self, call: P, all: &[&str]) {
        let Err(refused) = self.senate.client().invoke(&self.ci, call).await else {
            panic!("accepted, not refused with {all:?}");
        };
        assert_eq!((refused.status(), refused.code()), (403, "forbidden"));
        for part in all {
            assert!(refused.message().contains(part), "{part}: {refused}");
        }
    }
}

#[tokio::test]
async fn a_service_is_told_what_its_work_is_missing() -> Result {
    for sqlite in [false, true] {
        let w = World::on(sqlite).await?;
        let c = w.senate.client();
        w.chair("lead").await?;
        w.refused(w.task(0), &["senator::lead", "has not joined"])
            .await;
        w.join("lead").await?;
        let parent = c.invoke(&w.ci, w.task(0)).await?;

        w.refused(w.part(&parent, 1), &["senator::dev", "has not joined"])
            .await;
        w.join("dev").await?;
        let part = c.invoke(&w.ci, w.part(&parent, 1)).await?;

        w.chair("second").await?;
        w.refused(w.task(2), &["senator::lead", "does not chair"])
            .await;
        w.chair("lead").await?;

        w.reply(&part).await?;
        w.refused(ExecuteTask(part), &["wrote in the task's thread"])
            .await;
        w.reply(&parent).await?;
        w.refused(w.part(&parent, 3), &["wrote in the parent task's thread"])
            .await;

        c.invoke(&w.ci, RevokeMandate(w.policy.id.clone())).await?;
        w.refused(w.task(4), &["revoked"]).await;
        w.senate.adjourn().await?;
    }
    Ok(())
}
