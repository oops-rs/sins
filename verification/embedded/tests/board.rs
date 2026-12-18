//! A committee member can inspect the board without inheriting office permissions.
use kernel_consumer::{ALICE, BOB, CI, Directory, start};
use sins::{
    Address, BatchContextQuery, CommitteeId, EventId, ExternalBotSeatChange, Kind, NewEvent,
    SenatorName, api, engine::Credentials, procedure::*,
};
use std::sync::Arc;

#[tokio::test]
async fn member_reads_and_office_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let k = start(dir.path(), Arc::new(Directory::default()))
        .await
        .unwrap();
    let c = k.client();
    let bob = &Credentials::bearer(BOB);
    let alice = &Credentials::bearer(ALICE);
    let room: CommitteeId = "ios".parse().unwrap();
    let agent: SenatorName = "codex".parse().unwrap();
    let seed = c
        .invoke(
            bob,
            AppendEvent(NewEvent::new(
                room.clone(),
                Kind::Note,
                Address::Senator(agent.clone()),
                "ready",
            )),
        )
        .await
        .unwrap()
        .event;
    let batch = c
        .invoke(
            bob,
            ReadBatchContext(
                room.clone(),
                BatchContextQuery {
                    plan_root: seed.seq,
                    dispatch: seed.seq,
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(batch.plan_thread, batch.dispatch_thread);
    assert_eq!(batch.plan_thread[0].id, seed.id);
    assert!(
        c.invoke(bob, ListProposals(room.clone(), Default::default()))
            .await
            .unwrap()
            .proposals
            .is_empty()
    );
    assert!(
        c.invoke(bob, ListAgendas(room.clone()))
            .await
            .unwrap()
            .agendas
            .is_empty()
    );
    c.invoke(bob, ReadDocket(room.clone(), DocketRole::Chair))
        .await
        .unwrap();
    c.invoke(bob, ListSecretaries).await.unwrap();
    c.invoke(bob, GetSeatPolicy(room.clone())).await.unwrap();
    c.invoke(bob, ListBotSeats(room.clone())).await.unwrap();
    c.invoke(bob, ListCommitteeAliases).await.unwrap();
    c.invoke(
        bob,
        ReadFederationMemory(api::FederationMemoryQuery {
            q: "ready".into(),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        c.invoke(
            bob,
            LatestCheckpoint(
                room.clone(),
                api::CheckpointQuery {
                    agent: agent.clone()
                }
            )
        )
        .await
        .unwrap_err()
        .status(),
        404
    );
    let agent: SenatorName = "codex-fixture-a".parse().unwrap();
    c.invoke(
        bob,
        SendHeartbeat(
            room.clone(),
            api::Heartbeat {
                agent: agent.clone(),
                dir: None,
                branch: None,
                sessions: 1,
                cursor: sins::Seq::ZERO,
                left: false,
                paused: false,
                hosted: None,
            },
        ),
    )
    .await
    .unwrap();
    let alias: SenatorName = "reviewer".parse().unwrap();
    c.invoke(
        bob,
        AssignAlias(
            agent.clone(),
            api::SetAlias {
                alias: alias.clone(),
                initial: false,
                committee: Some(room.clone()),
                acted_by: None,
            },
        ),
    )
    .await
    .unwrap();
    let resolved = c
        .invoke(
            bob,
            ResolveName(api::ResolveQuery {
                name: "senator::reviewer".parse().unwrap(),
                committee: Some(room.clone()),
            }),
        )
        .await
        .unwrap();
    assert!(matches!(resolved, api::Resolved::Here { .. }));
    c.invoke(
        bob,
        DeleteAlias {
            primary: agent,
            alias,
            params: api::RemoveAlias {
                committee: Some(room.clone()),
                acted_by: None,
            },
        },
    )
    .await
    .unwrap();
    macro_rules! denied {($who:expr,$input:expr)=>{assert!(matches!(c.invoke($who,$input).await,Err(e) if e.status()==403));}}
    let ci = &Credentials::bearer(CI);
    denied!(
        ci,
        PutAgenda(
            room.clone(),
            "release".parse().unwrap(),
            api::PutAgendaRequest {
                title: "Release".into(),
                state: Default::default(),
                body: "Review".into()
            }
        )
    );
    let change = || api::SetSecretaries {
        secretaries: vec![],
        execution_proxies: None,
        acted_by: None,
    };
    denied!(bob, AddSecretaries("alice".parse().unwrap(), change()));
    denied!(bob, ReplaceSecretaries("alice".parse().unwrap(), change()));
    denied!(
        alice,
        SetArchive(
            room.clone(),
            api::SetCommitteeArchive {
                archived: true,
                id: EventId::new()
            }
        )
    );
    let remote = &Credentials::bearer(BOB).from_committee("other".parse().unwrap());
    denied!(
        remote,
        SetSeatPolicy(
            room.clone(),
            api::SetCommitteeSeatPolicy {
                policy: None,
                id: EventId::new()
            }
        )
    );
    denied!(
        remote,
        SetBotSeat(
            room,
            api::SetExternalBotSeat {
                change: ExternalBotSeatChange::Unseat {
                    platform: "fixture".into(),
                    bot_id: "example".into(),
                    by: "bob".parse().unwrap()
                },
                id: EventId::new()
            }
        )
    );
    k.shutdown().await.unwrap();
}
