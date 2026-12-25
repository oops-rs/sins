//! What becomes of older delegations when the people change and the log cannot
//! record it at once. SQLite, two committees with the same history.
use std::time::Duration;

use super::*;
use sins::{engine::procedure::AssignAlias, roster::PrincipalKind};

/// The old log with bob in place of alice, on `ios` and on `web`.
fn two_committees() -> Disk {
    let disk = Disk::from(&LOG.replace("alice", "bob"));
    disk.side
        .execute_batch(
            r#"INSERT INTO committee_heads SELECT 'web', last_seq FROM committee_heads;
            INSERT INTO events SELECT 'web', seq, id, ts, kind, from_addr, thread, body,
                replace(envelope, '"committee":"ios"', '"committee":"web"') FROM events;
            INSERT INTO heartbeats SELECT 'web', agent, sessions, delivered_seq, seen_at
                FROM heartbeats;"#,
        )
        .unwrap();
    disk
}

impl Disk {
    /// Every log can be read, and none takes an event.
    fn fill(&self) -> Result {
        Ok(self.side.execute_batch(
            "CREATE TRIGGER full BEFORE INSERT ON events
             BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
        )?)
    }

    fn free_space(&self) -> Result {
        Ok(self.side.execute_batch("DROP TRIGGER full;")?)
    }

    /// The delegations each log says ended with a change of the people.
    fn ended(&self) -> Result<[i64; 2]> {
        let count = |committee| {
            self.side.query_row(
                "SELECT count(*) FROM events WHERE committee = ?1
                 AND body = 'Delegation ended after an ownership change.'",
                [committee],
                |row| row.get(0),
            )
        };
        Ok([count("ios")?, count("web")?])
    }

    /// Wait until the logs say what [`Disk::ended`] should be.
    async fn until_ended(&self, all: [i64; 2]) -> Result {
        for _ in 0..500 {
            if self.ended()? == all {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Err(format!("recorded {:?} of {all:?}", self.ended()?).into())
    }
}

/// Each committee has four delegations that nothing in its log ended.
const ALL: [i64; 2] = [4; 2];

/// Carol is the Speaker. Bob, if he is here, runs the agents.
async fn open(store: Arc<dyn LogStore>, with_bob: bool) -> Result<Desk> {
    let (carol, bob) = (Name::new("carol")?, Name::new("bob")?);
    let agents = ["lead", "worker", "asker", "desk", "codex-assistant"];
    let agents = agents.map(|a| SeatedAgent::new(seat(a), bob.clone()));
    let mut people = vec![carol.clone()];
    if with_bob {
        people.push(bob);
    }
    let roster = RosterConfig {
        principals: people.iter().cloned().map(Principal::new).collect(),
        agents: if with_bob { agents.into() } else { vec![] },
        speaker: Some("senator::carol".parse()?),
        ..Default::default()
    };
    let tokens = people
        .iter()
        .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")));
    let mut config = ServerConfig::new(roster, tokens.collect());
    config.owners = vec![carol.clone()];
    config.presence_disconnected_secs = 1;
    let (hosted, admin) = assembly::launch(
        Server::builder(config, store),
        Administration::ServicesAndGovernance,
        Some(carol),
        people.into_iter().collect(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?;
    Ok(Desk(hosted, admin))
}

fn people(bob: Option<PrincipalKind>) -> Vec<Principal> {
    let bob = bob.map(|kind| Principal::of_kind(Name::new("bob").unwrap(), kind));
    let carol = Principal::new(Name::new("carol").unwrap());
    [carol].into_iter().chain(bob).collect()
}

/// Whether the delegated work on each committee may go on, with bob's agents
/// connected.
async fn permits(d: &Desk) -> Result<[bool; 2]> {
    let bob = d.0.managed[&Name::new("bob")?].identify(&d.0.requests)?;
    let mut out = [false; 2];
    for (may, committee) in out.iter_mut().zip(["ios", "web"]) {
        let committee = CommitteeId::new(committee)?;
        for agent in ["lead", "worker"] {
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
            let beat = SendHeartbeat(committee.clone(), beat);
            Box::pin(invoke(&d.0.requests, &bob, None, beat)).await?;
        }
        let read = ReadDelegation(committee, noted("approved_child"));
        *may = Box::pin(invoke(&d.0.requests, &bob, None, read))
            .await?
            .is_some();
    }
    Ok(out)
}

#[tokio::test]
async fn a_writer_that_cannot_record_an_end_goes_on_and_records_it_later() -> Result {
    let disk = two_committees();
    disk.fill()?;
    let d = open(disk.store().await?, false).await?;
    let started = d.0.runtime.writers();
    let carol = d.0.managed[&Name::new("carol")?].identify(&d.0.requests)?;
    for _ in 0..20 {
        let chair = Box::pin(invoke(&d.0.requests, &carol, None, GetChair(ios()))).await?;
        assert_eq!(chair.chair, Some(seat("lead")));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(d.0.runtime.writers(), started, "a writer was started again");
    assert_eq!(disk.ended()?, [0; 2]);

    disk.free_space()?;
    disk.until_ended(ALL).await?;
    d.close().await?;
    // Bob is back with the next start. What had ended stays ended.
    let d = open(disk.store().await?, true).await?;
    assert_eq!(permits(&d).await?, [false; 2]);
    d.close().await?;
    assert_eq!(disk.ended()?, ALL, "each end is recorded once");
    Ok(())
}

#[tokio::test]
async fn a_delegation_stays_ended_while_its_end_is_not_recorded() -> Result {
    let disk = two_committees();
    let d = open(disk.store().await?, true).await?;
    assert_eq!(permits(&d).await?, [true; 2]);
    disk.fill()?;
    // As a service, bob delegates nothing, though he keeps his agents.
    let service = d.1.set_principals(people(Some(PrincipalKind::Service)));
    assert!(service.await.is_err());
    assert_eq!(permits(&d).await?, [false; 2]);
    // The host puts him back before the logs could say so.
    let back = d.1.set_principals(people(Some(PrincipalKind::Person)));
    assert!(back.await.is_err(), "an end is still owed to the logs");
    assert_eq!(permits(&d).await?, [false; 2]);
    disk.free_space()?;
    let back = d.1.set_principals(people(Some(PrincipalKind::Person)));
    back.await?;
    assert_eq!(disk.ended()?, ALL);
    assert_eq!(permits(&d).await?, [false; 2]);
    d.close().await?;
    Ok(())
}

/// One log refuses a write. The other must not depend on it, and its own
/// writer tries again without another call.
#[tokio::test]
async fn a_removal_reaches_every_committee_although_one_fails() -> Result {
    for fault in [Fault::Before, Fault::After] {
        let disk = two_committees();
        let probe = Probe::new(disk.store().await?);
        let d = open(probe.clone(), true).await?;
        assert_eq!(permits(&d).await?, [true; 2]);
        let stored = matches!(fault, Fault::After);
        probe.fail("append end", fault);
        let removed = d.1.set_principals(people(None)).await;
        assert_eq!(removed.is_ok(), stored, "{removed:?}");
        let now = disk.ended()?.iter().sum::<i64>();
        assert_eq!(now, if stored { 8 } else { 7 });
        disk.until_ended(ALL).await?;
        d.close().await?;
        let d = open(disk.store().await?, true).await?;
        assert_eq!(permits(&d).await?, [false; 2]);
        d.close().await?;
        assert_eq!(disk.ended()?, ALL);
    }
    Ok(())
}

#[tokio::test]
async fn a_removal_is_finished_although_its_caller_leaves() -> Result {
    for step in ["put committee-aliases", "append end"] {
        let disk = two_committees();
        let probe = Probe::new(disk.store().await?);
        let d = open(probe.clone(), true).await?;
        let bob = d.0.managed[&Name::new("bob")?].identify(&d.0.requests)?;
        let alias =
            serde_json::from_value(serde_json::json!({"alias": "hand", "committee": "ios"}))?;
        let assign = AssignAlias(seat("codex-assistant"), alias);
        Box::pin(invoke(&d.0.requests, &bob, None, assign)).await?;
        let paused = probe.pause(step);
        {
            let mut call = Box::pin(d.1.set_principals(people(None)));
            tokio::select! {
                done = &mut call => return Err(format!("not held: {done:?}").into()),
                reached = paused.reached => reached?,
            }
        }
        // A later change waits for the one under way.
        let mut later = Box::pin(d.1.set_principals(people(None)));
        stays_pending(&mut later).await;
        paused.release.send(()).unwrap();
        disk.until_ended(ALL).await?;
        later.await?;
        d.close().await?;
        assert_eq!(disk.ended()?, ALL);
    }
    Ok(())
}

#[tokio::test]
async fn people_stay_as_they_are_when_the_committees_cannot_be_listed() -> Result {
    let disk = two_committees();
    let probe = Probe::new(disk.store().await?);
    let d = open(probe.clone(), true).await?;
    probe.fail("committees", Fault::Before);
    assert!(d.1.set_principals(people(None)).await.is_err());
    assert_eq!(permits(&d).await?, [true; 2]);
    d.close().await
}

/// Nobody has a lease on this committee, so nothing else wakes its writer.
#[tokio::test]
async fn an_end_is_recorded_later_on_a_committee_without_leases() -> Result {
    let disk = Disk::from("");
    for store in [
        Arc::new(sins::storage::MemoryStore::new()),
        disk.store().await?,
    ] {
        let mode = serde_json::json!({"kind": "personal_secretary", "secretary": "asker",
            "grant_id": EventId::new(), "slot": 0});
        let budget = serde_json::json!({"expires_at": "2100-01-01T00:00:00Z", "limit": 2});
        let from = Address::senator(&seat("asker"));
        let granted = NewEvent::new(ios(), Kind::Request, from, "review")
            .to(Address::senator(&seat("lead")))
            .with_meta(meta::DELEGATION_BUDGET, budget)
            .with_meta(
                meta::EXECUTION_AUTH,
                serde_json::json!({"authorized_by": "bob", "mode": mode}),
            );
        let granted = store.append(granted).await?.event;
        let probe = Probe::new(store.clone());
        for _ in 0..2 {
            probe.fail("append end", Fault::Before);
        }
        let d = open(probe, false).await?;
        let mut last = None;
        for _ in 0..500 {
            last = store.read(&ios(), granted.seq, 10).await?.pop();
            if last.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let ended = last.ok_or("the end was never recorded")?;
        assert_eq!(
            ended.meta[meta::DELEGATION_REVOKED],
            serde_json::json!(granted.id)
        );
        d.close().await?;
    }
    Ok(())
}

/// Carol writes on `ios` while its store fails so, and its events cannot be
/// read from then on.
async fn lose(d: &Desk, probe: &Probe, fault: Fault) -> Result {
    *probe.then_unreadable.lock().unwrap() = Some(ios());
    probe.fail("append other", fault);
    let carol = d.0.managed[&Name::new("carol")?].identify(&d.0.requests)?;
    let note = NewEvent::new(
        ios(),
        Kind::Note,
        Address::senior(&Name::new("carol")?),
        "x",
    );
    let written = Box::pin(invoke(&d.0.requests, &carol, None, AppendEvent(note))).await;
    assert!(written.is_err());
    Ok(())
}

/// The log of `ios` cannot be read either while bob is a service. Its writer
/// is there and has not seen all of the log, or it cannot even start.
#[tokio::test]
async fn a_change_counts_although_no_writer_could_read_the_log_during_it() -> Result {
    for fault in [Fault::Before, Fault::Panic] {
        let disk = two_committees();
        let probe = Probe::new(disk.store().await?);
        let d = open(probe.clone(), true).await?;
        assert_eq!(permits(&d).await?, [true; 2]);
        lose(&d, &probe, fault).await?;
        let service = d.1.set_principals(people(Some(PrincipalKind::Service)));
        assert!(service.await.is_err());
        assert_eq!(disk.ended()?, [0, 4]);

        *probe.unreadable.lock().unwrap() = None;
        let back = d.1.set_principals(people(Some(PrincipalKind::Person)));
        back.await?;
        assert_eq!(disk.ended()?, ALL, "success means that every end is stored");
        assert_eq!(permits(&d).await?, [false; 2]);
        d.close().await?;
    }
    Ok(())
}

/// Its writer fails while it still owes the log an end, and bob is back.
#[tokio::test]
async fn an_end_that_is_owed_outlives_the_writer() -> Result {
    let disk = two_committees();
    let probe = Probe::new(disk.store().await?);
    let d = open(probe.clone(), true).await?;
    disk.fill()?;
    for kind in [PrincipalKind::Service, PrincipalKind::Person] {
        assert!(d.1.set_principals(people(Some(kind))).await.is_err());
    }
    let started = d.0.runtime.writers();
    lose(&d, &probe, Fault::Panic).await?;
    *probe.unreadable.lock().unwrap() = None;
    assert_eq!(permits(&d).await?, [false; 2]);
    assert_ne!(d.0.runtime.writers(), started, "the writer did not fail");
    disk.free_space()?;
    disk.until_ended(ALL).await?;
    d.close().await
}

/// Nobody has a lease and nobody asks again.
#[tokio::test]
async fn a_writer_records_an_end_once_it_can_read_its_log_again() -> Result {
    let disk = two_committees();
    disk.side.execute_batch("DELETE FROM heartbeats;")?;
    let probe = Probe::new(disk.store().await?);
    let d = open(probe.clone(), true).await?;
    lose(&d, &probe, Fault::Before).await?;
    assert!(d.1.set_principals(people(None)).await.is_err());
    assert_eq!(disk.ended()?, [0, 4]);
    *probe.unreadable.lock().unwrap() = None;
    disk.until_ended(ALL).await?;
    d.close().await
}
