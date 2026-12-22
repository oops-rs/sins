#![cfg(feature = "host")]
//! Adversarial API-minimization probes for `secretary_work::list_grants` and
//! `secretary_work::issue_tenure_grant`. Synthetic identities and disposable
//! in-memory or `tempfile` SQLite stores only; deterministic ordering, no sleeps.
use std::{
    future::Future,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use sins::{
    Address, Administration, Appended, ChairFold, ChairSource, CommitteeId, CommitteeSeatAction,
    CommitteeSeatPolicy, Credentials, Delegation, DuplicateDutyPolicy, DutyPayload, Event, EventId,
    ExecutionAuthMode, ExecutionAuthPayload, Kind, MirrorRef, Name, NewEvent, People, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    api::{EventsQuery, Heartbeat, SetCommitteeSeat, SetCommitteeSeatPolicy, ThreadOperation},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{
                dispatch, issue_grant, issue_tenure_grant, list_grants, put_session, revoke_grant,
                work,
            },
            procedure::invoke,
        },
        procedure::{
            AppendEvent, GetChair, ListSecretaries, PutChair, ReadDelegation, ReadEvents,
            SendHeartbeat, SetSeat, SetSeatPolicy, TaskCommand,
        },
    },
    meta,
    secretary_work::{
        SecretaryGrant, SecretaryWorkOp, SecretaryWorkReply, SecretaryWorkRequest,
        SetSecretarySession,
    },
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use tokio::sync::oneshot;

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Stored<T> = std::result::Result<T, LogError>;

enum Fault {
    Before,
    After,
    Pause(oneshot::Sender<()>, oneshot::Receiver<()>),
}

struct Probe {
    inner: Arc<dyn LogStore>,
    faults: Mutex<Vec<(String, Fault)>>,
    expired: Mutex<Option<EventId>>,
}

struct Paused {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Probe {
    fn new(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            faults: Mutex::default(),
            expired: Mutex::default(),
        })
    }

    fn fail(&self, label: &str, fault: Fault) {
        self.faults.lock().unwrap().push((label.into(), fault));
    }

    fn pause(&self, label: &str) -> Paused {
        let (reached, at) = oneshot::channel();
        let (release, go) = oneshot::channel();
        self.fail(label, Fault::Pause(reached, go));
        Paused {
            reached: at,
            release,
        }
    }

    async fn run<T>(&self, label: String, op: impl Future<Output = Stored<T>>) -> Stored<T> {
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let at = faults.iter().position(|(p, _)| label.starts_with(p));
            at.map(|i| faults.remove(i).1)
        };
        match fault {
            Some(Fault::Before) => return Err(LogError::Task("injected".into())),
            Some(Fault::After) => {
                op.await?;
                return Err(LogError::Task("injected".into()));
            }
            Some(Fault::Pause(reached, go)) => {
                let _ = reached.send(());
                let _ = go.await;
            }
            None => {}
        }
        op.await
    }
}

fn event_label(event: &NewEvent) -> String {
    let kind = [(meta::CHAIR, "chair"), (meta::DELEGATION_BUDGET, "root")]
        .into_iter()
        .find(|(k, _)| event.meta.contains_key(*k))
        .map_or("other", |(_, name)| name);
    format!("append {kind}")
}

#[async_trait]
impl LogStore for Probe {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn close(&self) -> Stored<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.run(event_label(&event), self.inner.append(event))
            .await
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
        self.run(
            event_label(&event),
            self.inner.append_bound(event, bindings),
        )
        .await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, n).await
    }
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, seq: Seq) -> Stored<()> {
        self.inner.set_cursor(c, o, n, seq).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(&self, c: &CommitteeId, s: Seq, p: &str) -> Stored<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, s, p).await
    }
    async fn mirror_of_message(&self, p: &str, m: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(p, m).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, agent).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, serde_json::Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<serde_json::Value>> {
        let mut value = self
            .run(format!("get {key}"), self.inner.registry_value(key))
            .await?;
        if key.starts_with("personal-grants:")
            && let Some(id) = self.expired.lock().unwrap().as_ref()
            && let Some(serde_json::Value::Array(terms)) = &mut value
        {
            for grant in terms {
                if grant["id"] == serde_json::json!(id) {
                    grant["expires_at"] = serde_json::json!(DateTime::<Utc>::UNIX_EPOCH);
                }
            }
        }
        Ok(value)
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: serde_json::Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, serde_json::Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<serde_json::Value>) -> Stored<()> {
        self.run(format!("put {key}"), self.inner.put_registry(key, value))
            .await
    }
}

fn committee() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn name(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn server_config() -> ServerConfig {
    let alice = Name::new("alice").unwrap();
    let bob = Name::new("bob").unwrap();
    let mut agents = Vec::new();
    for (owner, seats) in [
        (
            &alice,
            &["lead", "worker", "codex-assistant", "claude-assistant"][..],
        ),
        (&bob, &["bob-lead", "codex-bob"][..]),
    ] {
        for seat in seats {
            agents.push(SeatedAgent::new(name(seat), owner.clone()));
        }
    }
    let roster = RosterConfig {
        principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
        agents,
        ..Default::default()
    };
    let mut cfg = ServerConfig::new(
        roster,
        vec![
            TokenConfig::with_token(alice.clone(), "alice-token"),
            TokenConfig::with_token(bob.clone(), "bob-token"),
        ],
    );
    cfg.owners = vec![alice];
    cfg
}

async fn open_host(store: Arc<dyn LogStore>) -> Result<Host> {
    let alice = Name::new("alice")?;
    let bob = Name::new("bob")?;
    Ok(host::launch(
        Server::builder(server_config(), store),
        Some(alice.clone()),
        [alice, bob].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

fn sample_grant() -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new("alice").unwrap(),
        secretary: name("codex-assistant"),
        committee: committee(),
        chair: name("lead"),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests: 3,
        max_children: 2,
    }
}

async fn prepare_committee(h: &Host, g: &SecretaryGrant) -> Result<()> {
    let ctx = &h.requests;
    let person = h.local.as_ref().unwrap().identify(ctx)?;
    for seat in ["lead", "worker", "codex-assistant", "claude-assistant"] {
        let agent = name(seat);
        invoke(
            ctx,
            &person,
            None,
            AppendEvent(NewEvent::new(
                g.committee.clone(),
                Kind::Note,
                Address::senator(&agent),
                "ready",
            )),
        )
        .await?;
        invoke(
            ctx,
            &person,
            None,
            SendHeartbeat(
                g.committee.clone(),
                Heartbeat {
                    agent,
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                },
            ),
        )
        .await?;
    }
    invoke(
        ctx,
        &person,
        None,
        PutChair {
            committee: g.committee.clone(),
            senator: g.chair.clone(),
            acted_by: None,
        },
    )
    .await?;
    put_session(
        ctx.clone(),
        h.local.as_ref().unwrap().identify(ctx)?,
        Ok(g.principal.to_string()),
        Ok(SetSecretarySession {
            senator: g.secretary.clone(),
            appointed: true,
        }),
    )
    .await?;
    Ok(())
}

/// Probe 1 (`list_grants` removal candidates):
/// - `SecretaryWorkOp::Members` and `ListSecretaries` carry no grant data.
/// - `Admin::checkpoints` / `Admin::checkpoint` reject `personal-grants:`,
///   `personal-id:` and `secretary-team:`.
/// - Zero-use grants leave no event in `ReadEvents` and have no `Seq` for
///   `ReadDelegation`; archiving an already-dispatched root makes
///   `ReadDelegation` return `None` even while remaining slots stay live.
/// - Reading raw `LogStore::registry_value` bypasses `personal_gate`, observing
///   stale pre-revocation grants while an abandoned caller's revocation is
///   still finishing.
#[tokio::test]
async fn existing_reads_cannot_replace_list_grants() -> Result<()> {
    // 1. Admin checkpoints refuse every personal-grant registry prefix.
    {
        let store: Arc<dyn LogStore> = Arc::new(MemoryStore::new());
        let (senate, admin) = Server::builder(server_config(), store)
            .start_administered(Administration::ServicesAndGovernance)
            .await?;
        for prefix in [
            "personal-grants:codex-assistant",
            "personal-id:01J0000000000000000000000",
            "secretary-team:alice",
        ] {
            assert!(admin.checkpoints(prefix).await.is_err(), "{prefix}");
            assert!(admin.checkpoint(prefix).await.is_err(), "{prefix}");
        }
        senate.adjourn().await?;
    }

    // 2. Team reads, ListSecretaries, ReadEvents, ReadDelegation, and raw LogStore.
    let probe = Probe::new(Arc::new(MemoryStore::new()));
    let h = open_host(probe.clone()).await?;
    let unused = sample_grant();
    let active = sample_grant();
    prepare_committee(&h, &unused).await?;
    let ctx = &h.requests;
    let owner = || h.local.as_ref().unwrap().identify(ctx).unwrap();

    let team_members = async || -> Result<Vec<SenatorName>> {
        let reply = work(
            ctx.clone(),
            owner(),
            Ok(SecretaryWorkRequest {
                actor: name("alice"),
                principal: None,
                operation: SecretaryWorkOp::Members,
            }),
        )
        .await?;
        match reply {
            SecretaryWorkReply::Members { members, .. } => Ok(members),
            other => panic!("unexpected reply: {other:?}"),
        }
    };
    let before_issue = team_members().await?;
    assert_eq!(before_issue, vec![name("codex-assistant")]);

    issue_grant(ctx, &owner(), unused.clone()).await?;
    issue_grant(ctx, &owner(), active.clone()).await?;

    // Team membership and ListSecretaries are identical before and after issuing grants.
    assert_eq!(team_members().await?, before_issue);
    assert!(
        invoke(ctx, &owner(), None, ListSecretaries)
            .await?
            .is_empty()
    );

    // Zero-use grant leaves zero events in the committee log.
    let page = invoke(
        ctx,
        &owner(),
        None,
        ReadEvents(committee(), EventsQuery::default()),
    )
    .await?;
    assert!(
        !page.events.iter().any(|e| {
            ExecutionAuthPayload::of(e).is_some_and(|a| {
                matches!(
                    a.mode,
                    ExecutionAuthMode::PersonalSecretary { ref grant_id, .. }
                        if grant_id == &unused.id
                )
            })
        }),
        "unused grant must not appear in committee events"
    );

    // Dispatch slot 0 of `active`, then archive that root thread: ReadDelegation
    // on slot 0 drops to None even though slots 1..3 of `active` remain live!
    let root0 = dispatch(
        ctx,
        &owner(),
        &active.secretary,
        &active.id,
        0,
        "first".into(),
    )
    .await?;
    assert!(
        invoke(ctx, &owner(), None, ReadDelegation(committee(), root0.seq))
            .await?
            .is_some()
    );
    let archive_status = NewEvent::new(
        committee(),
        Kind::Status,
        Address::senator(&active.chair),
        "done",
    )
    .in_thread(root0.seq)
    .with_meta(
        meta::STATUS,
        StatusPayload::new(StatusState::Archived).value(),
    );
    invoke(ctx, &owner(), None, AppendEvent(archive_status)).await?;
    assert!(
        invoke(ctx, &owner(), None, ReadDelegation(committee(), root0.seq))
            .await?
            .is_none(),
        "archived root loses its permit while the grant itself still has unused slots"
    );
    let root1 = dispatch(
        ctx,
        &owner(),
        &active.secretary,
        &active.id,
        1,
        "second".into(),
    )
    .await?;
    assert!(
        invoke(ctx, &owner(), None, ReadDelegation(committee(), root1.seq))
            .await?
            .is_some()
    );

    // Raw LogStore::registry_value lacks personal_gate synchronization: pause
    // revoke_grant inside its spawned write task after the caller drops.
    revoke_grant(ctx, &owner(), &active.id).await?;
    let paused = probe.pause("put personal-grants:codex-assistant");
    let revoker = owner();
    let mut revoking = Box::pin(revoke_grant(ctx, &revoker, &unused.id));
    let _ = futures::poll!(&mut revoking);
    drop(revoking);
    paused.reached.await?;

    // Raw store read bypasses personal_gate and still sees the revoked grant as live!
    let raw = probe
        .inner
        .registry_value("personal-grants:codex-assistant")
        .await?
        .unwrap();
    let raw_decoded: Vec<SecretaryGrant> = serde_json::from_value(raw)?;
    assert_eq!(raw_decoded, vec![unused.clone()]);

    // list_grants waits on personal_gate.read() and observes the true empty post-revoke state.
    let reader = owner();
    let mut listed = Box::pin(list_grants(ctx, &reader));
    assert!(futures::poll!(&mut listed).is_pending());
    paused.release.send(()).unwrap();
    assert!(listed.await?.is_empty());

    h.runtime.shutdown().await?;
    Ok(())
}

/// Probe 2 (`issue_tenure_grant` inline-field merge candidate):
/// `SecretaryGrant` carries `#[serde(deny_unknown_fields)]` and is stored in a
/// shared per-session JSON array `personal-grants:<session>`. Any extra field on
/// one entry fails deserialization of the entire session's grant list.
#[test]
fn secretary_grant_deny_unknown_fields_blocks_inline_flag_merge() {
    let plain = sample_grant();
    let mut polluted = serde_json::to_value(&plain).unwrap();
    polluted
        .as_object_mut()
        .unwrap()
        .insert("tenure_bound".into(), serde_json::Value::Bool(true));
    let shared_session_list = serde_json::json!([plain, polluted]);
    let decoded = serde_json::from_value::<Vec<SecretaryGrant>>(shared_session_list);
    assert!(
        decoded.is_err(),
        "an extra serialized field on SecretaryGrant poisons Vec<SecretaryGrant> under 0.4.0"
    );
}

/// Reconstructs `ChairView.since` from public `ReadEvents` + `ChairFold` +
/// `People::as_agent`. Used to test whether a host-side public-read precondition
/// can replace kernel-bound `issue_tenure_grant`.
fn public_chair_since(
    events: &[Event],
    people: &People,
) -> (Option<(SenatorName, ChairSource)>, Seq) {
    let mut fold = ChairFold::new();
    let mut since = Seq::ZERO;
    for event in events {
        let prior = fold.chair().map(|(s, _)| s.clone());
        fold.observe(event);
        if let Some(agent) = people.as_agent(&event.from) {
            fold.observe_agent(agent, event.seq);
        }
        if prior.as_ref() != fold.chair().map(|(s, _)| s) {
            since = event.seq;
        }
    }
    (fold.chair().map(|(s, src)| (s.clone(), src)), since)
}

/// Probe 3 (`issue_tenure_grant` public-marker + precondition candidates):
/// - `GetChair` (`ChairInfo`) exposes no `seq`, `since` or `epoch`: `A -> B -> A`
///   produces an identical `ChairInfo`.
/// - Bare `ChairFold::of(&events)` disagrees with `ChairView` when the first
///   agent's seat came from an ordinary `Note` without `Presence`/`SetSeat`.
/// - Even a full `ReadEvents` + `ChairFold` + `People` tenure check right before
///   `dispatch` loses a deterministic TOCTOU race when `A -> B -> A` commits
///   ahead of `dispatch` in `CommitteeActor`: an unbound `issue_grant` commits a
///   root in tenure 2 whose `ReadDelegation` permit is LIVE (`Some`), whereas
///   `issue_tenure_grant` rejects the dispatch with `403`.
#[tokio::test]
async fn public_chair_reads_plus_precondition_lose_aba_race_to_unbound_grant() -> Result<()> {
    // 1. Bare ChairFold::of misses an agent's ordinary Note that ChairView counts.
    {
        let c = committee();
        let e1 = NewEvent::new(
            c.clone(),
            Kind::Note,
            Address::senator(&name("alice")),
            "open",
        )
        .into_event(Seq(1), Utc::now());
        let e2 = NewEvent::new(c, Kind::Note, Address::senator(&name("lead")), "ready")
            .into_event(Seq(2), Utc::now());
        let bare = ChairFold::of(&[e1.clone(), e2.clone()]);
        assert_eq!(
            bare.chair(),
            Some((&name("alice"), ChairSource::Creator)),
            "ChairFold::of alone does not know `lead` is an agent without People"
        );
        let people = People::new([Name::new("alice")?]);
        let (with_people, since) = public_chair_since(&[e1, e2], &people);
        assert_eq!(with_people, Some((name("lead"), ChairSource::FirstAgent)));
        assert_eq!(since, Seq(2));
    }

    // 2. ChairInfo equality across A -> B -> A, and deterministic TOCTOU race on dispatch.
    let probe = Probe::new(Arc::new(MemoryStore::new()));
    let h = open_host(probe.clone()).await?;
    let plain = sample_grant();
    let bound = sample_grant();
    prepare_committee(&h, &plain).await?;
    let ctx = &h.requests;
    let owner = || h.local.as_ref().unwrap().identify(ctx).unwrap();
    let people = People::new([Name::new("alice")?, Name::new("bob")?]);

    issue_grant(ctx, &owner(), plain.clone()).await?;
    issue_tenure_grant(ctx, &owner(), bound.clone()).await?;

    // Host performs its public-read tenure precondition check right before dispatch:
    // both GetChair and full ReadEvents + ChairFold + People replay show Tenure 1.
    let chair_t1 = invoke(ctx, &owner(), None, GetChair(committee())).await?;
    let precheck_events = invoke(
        ctx,
        &owner(),
        None,
        ReadEvents(
            committee(),
            EventsQuery {
                after: Seq::ZERO,
                limit: Some(200),
            },
        ),
    )
    .await?
    .events;
    let (precheck_chair, since_t1) = public_chair_since(&precheck_events, &people);
    assert_eq!(precheck_chair, Some((name("lead"), ChairSource::Set)));

    // Both dispatch calls enter `secretary_work::dispatch` after the host's
    // precondition check passed, and pause on their initial terms read.
    let p_plain = probe.pause("get personal-grants:codex-assistant");
    let p_bound = probe.pause("get personal-grants:codex-assistant");

    let ctx_d1 = ctx.clone();
    let p_d1 = owner();
    let plain_id = plain.id.clone();
    let plain_sec = plain.secretary.clone();
    let plain_dispatch = tokio::spawn(async move {
        dispatch(&ctx_d1, &p_d1, &plain_sec, &plain_id, 0, "work".into()).await
    });
    p_plain.reached.await?;

    let ctx_d2 = ctx.clone();
    let p_d2 = owner();
    let bound_id = bound.id.clone();
    let bound_sec = bound.secretary.clone();
    let bound_dispatch = tokio::spawn(async move {
        dispatch(&ctx_d2, &p_d2, &bound_sec, &bound_id, 0, "work".into()).await
    });
    p_bound.reached.await?;

    // While both dispatches are in flight, A -> B -> A commits into Tenure 2.
    invoke(
        ctx,
        &owner(),
        None,
        PutChair {
            committee: committee(),
            senator: name("worker"),
            acted_by: None,
        },
    )
    .await?;
    let chair_t2 = invoke(
        ctx,
        &owner(),
        None,
        PutChair {
            committee: committee(),
            senator: name("lead"),
            acted_by: None,
        },
    )
    .await?;

    // ChairInfo after A -> B -> A is indistinguishable from Tenure 1, while `since` advanced.
    assert_eq!(chair_t2, chair_t1);
    let post_events = invoke(
        ctx,
        &owner(),
        None,
        ReadEvents(
            committee(),
            EventsQuery {
                after: Seq::ZERO,
                limit: Some(200),
            },
        ),
    )
    .await?
    .events;
    let (_, since_t2) = public_chair_since(&post_events, &people);
    assert!(since_t2 > since_t1);

    p_plain.release.send(()).unwrap();
    p_bound.release.send(()).unwrap();

    // The unbound grant's dispatch slips into Tenure 2 AND gets a LIVE permit in Tenure 2!
    let leaked_root = plain_dispatch.await??;
    let leaked_permit = invoke(
        ctx,
        &owner(),
        None,
        ReadDelegation(committee(), leaked_root.seq),
    )
    .await?;
    assert!(
        leaked_permit.is_some(),
        "unbound grant root committed after A->B->A acquires a live Tenure 2 permit"
    );

    // The kernel-bound grant's dispatch is serialized by the writer and refused with 403!
    let err = bound_dispatch.await?.unwrap_err();
    assert_eq!(err.status(), 403);

    h.runtime.shutdown().await?;
    Ok(())
}

/// Probe 4 (`issue_tenure_grant` host-side revoke-before-change candidate):
/// - Cross-principal chair change: `bob` can call `PutChair` on shared committee
///   `ios`, yet `bob` (and any non-machine-local identity) gets `403` from
///   `list_grants` and `revoke_grant` for `alice`'s grants.
/// - Pre-revoke hazard: revoking before a failed `PutChair` (e.g. target is
///   unseated) or a same-Chair `PutChair("lead")` permanently destroys the grant
///   and burns its `EventId` even though the tenure never ended.
/// - Non-`PutChair` chair-change paths (`Admin::set_chair`, `Client::join_as_chair`,
///   `SetSeat` unseat succession, and `DuplicateDutyPolicy::ReplaceOwn` triggered
///   by an ordinary `AppendEvent` duty note) bypass any `PutChair` wrapper, while
///   `issue_tenure_grant` catches every one of them.
#[tokio::test]
async fn host_revoke_before_change_misses_paths_and_burns_failed_changes() -> Result<()> {
    // Part A: Cross-principal PutChair & pre-revoke hazard on failed/no-op PutChair.
    {
        let store: Arc<dyn LogStore> = Arc::new(MemoryStore::new());
        let h = open_host(store).await?;
        let g = sample_grant();
        prepare_committee(&h, &g).await?;
        let ctx = &h.requests;
        let alice_local = || h.local.as_ref().unwrap().identify(ctx).unwrap();
        let bob_managed = h.managed[&Name::new("bob")?].identify(ctx)?;

        issue_tenure_grant(ctx, &alice_local(), g.clone()).await?;

        // Bob is a principal and can change the Chair of `ios`, yet cannot read
        // or revoke Alice's personal grants (403 local person required).
        assert_eq!(
            list_grants(ctx, &bob_managed).await.unwrap_err().status(),
            403
        );
        assert_eq!(
            revoke_grant(ctx, &bob_managed, &g.id)
                .await
                .unwrap_err()
                .status(),
            403
        );
        invoke(
            ctx,
            &bob_managed,
            None,
            PutChair {
                committee: committee(),
                senator: name("worker"),
                acted_by: None,
            },
        )
        .await?;
        invoke(
            ctx,
            &bob_managed,
            None,
            PutChair {
                committee: committee(),
                senator: name("lead"),
                acted_by: None,
            },
        )
        .await?;
        // Kernel tenure binding invalidated `g` across Bob's A -> B -> A change!
        assert_eq!(
            dispatch(ctx, &alice_local(), &g.secretary, &g.id, 0, "work".into())
                .await
                .unwrap_err()
                .status(),
            403
        );

        // Pre-revoke hazard: unseat `worker`, then simulate host pre-revoking `g2`
        // before attempting `PutChair("worker")`, which fails (400 unseated)!
        let g2 = sample_grant();
        issue_grant(ctx, &alice_local(), g2.clone()).await?;
        invoke(
            ctx,
            &alice_local(),
            None,
            SetSeat(
                committee(),
                SetCommitteeSeat {
                    senator: name("worker"),
                    action: CommitteeSeatAction::Unseat,
                    id: EventId::new(),
                    acted_by: None,
                    duty: None,
                    keep_alias: false,
                },
            ),
        )
        .await?;
        revoke_grant(ctx, &alice_local(), &g2.id).await?;
        let failed_change = invoke(
            ctx,
            &alice_local(),
            None,
            PutChair {
                committee: committee(),
                senator: name("worker"),
                acted_by: None,
            },
        )
        .await;
        assert!(failed_change.is_err(), "unseated target refuses PutChair");
        // Chair is STILL `lead` in the same tenure, yet `g2` and its ID are permanently burned!
        assert_eq!(
            invoke(ctx, &alice_local(), None, GetChair(committee()))
                .await?
                .chair,
            Some(name("lead"))
        );
        assert_eq!(
            issue_grant(ctx, &alice_local(), g2.clone())
                .await
                .unwrap_err()
                .status(),
            400
        );
        h.runtime.shutdown().await?;
    }

    // Part B: `Admin::set_chair` and `Client::join_as_chair` bypass host `ops` wrappers.
    {
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite:{}", dir.path().join("paths.db").display());
        let g_admin = sample_grant();
        let g_client = sample_grant();
        {
            let h = open_host(sins::storage::connect(&url).await?).await?;
            prepare_committee(&h, &g_admin).await?;
            let ctx = &h.requests;
            let alice = h.local.as_ref().unwrap().identify(ctx)?;
            issue_tenure_grant(ctx, &alice, g_admin.clone()).await?;
            h.runtime.shutdown().await?;
        }
        // Reopen via `start_administered` (SDK `Client` + `Admin`), changing Chair via
        // `Admin::set_chair` and returning via `Client::join_as_chair`.
        {
            let mut cfg = server_config();
            cfg.database_url = url.clone();
            let (senate, admin) = Server::builder(cfg, sins::storage::connect(&url).await?)
                .start_administered(Administration::ServicesAndGovernance)
                .await?;
            admin.set_chair(&committee(), name("worker")).await?;
            let creds = Credentials::bearer("alice-token");
            senate.client().join_as_chair(&creds, "ios", "lead").await?;
            senate.adjourn().await?;
        }
        {
            let h = open_host(sins::storage::connect(&url).await?).await?;
            let ctx = &h.requests;
            let alice = h.local.as_ref().unwrap().identify(ctx)?;
            assert_eq!(
                dispatch(
                    ctx,
                    &alice,
                    &g_admin.secretary,
                    &g_admin.id,
                    0,
                    "after admin+client aba".into()
                )
                .await
                .unwrap_err()
                .status(),
                403
            );

            // Now issue `g_client` and trigger `ReplaceOwn` via an ordinary AppendEvent duty note!
            issue_tenure_grant(ctx, &alice, g_client.clone()).await?;
            invoke(
                ctx,
                &alice,
                None,
                SetSeatPolicy(
                    committee(),
                    SetCommitteeSeatPolicy {
                        policy: Some(CommitteeSeatPolicy {
                            duplicate_duty: Some(DuplicateDutyPolicy::ReplaceOwn),
                            ..Default::default()
                        }),
                        id: EventId::new(),
                    },
                ),
            )
            .await?;
            let shared_duty = "Coordinate release verification for iOS candidate";
            for (agent, mark_left) in [("lead", true), ("worker", false)] {
                let note = NewEvent::new(
                    committee(),
                    Kind::Note,
                    Address::senator(&name(agent)),
                    "duty",
                )
                .with_meta(
                    meta::DUTY,
                    DutyPayload {
                        senator: name(agent),
                        duty: shared_duty.into(),
                    }
                    .value(),
                );
                invoke(ctx, &alice, None, AppendEvent(note)).await?;
                if mark_left {
                    invoke(
                        ctx,
                        &alice,
                        None,
                        SendHeartbeat(
                            committee(),
                            Heartbeat {
                                agent: name(agent),
                                dir: None,
                                branch: None,
                                sessions: 0,
                                cursor: Seq::ZERO,
                                left: true,
                                paused: false,
                                hosted: None,
                            },
                        ),
                    )
                    .await?;
                }
            }
            // Ordinary duty AppendEvent unseated `lead` -> `worker` succeeded as FirstAgent!
            let after_replace = invoke(ctx, &alice, None, GetChair(committee())).await?;
            assert_eq!(after_replace.chair, Some(name("worker")));
            assert_eq!(after_replace.source, Some(ChairSource::FirstAgent));

            // Re-seat and re-appoint `lead`: `g_client` stays permanently ended!
            let clear_conflict = NewEvent::new(
                committee(),
                Kind::Note,
                Address::senator(&name("worker")),
                "new duty",
            )
            .with_meta(
                meta::DUTY,
                DutyPayload {
                    senator: name("worker"),
                    duty: "Inspect crash logs for Android build".into(),
                }
                .value(),
            );
            invoke(ctx, &alice, None, AppendEvent(clear_conflict)).await?;
            invoke(
                ctx,
                &alice,
                None,
                SetSeat(
                    committee(),
                    SetCommitteeSeat {
                        senator: name("lead"),
                        action: CommitteeSeatAction::Join,
                        id: EventId::new(),
                        acted_by: None,
                        duty: None,
                        keep_alias: false,
                    },
                ),
            )
            .await?;
            invoke(
                ctx,
                &alice,
                None,
                PutChair {
                    committee: committee(),
                    senator: name("lead"),
                    acted_by: None,
                },
            )
            .await?;
            assert_eq!(
                dispatch(
                    ctx,
                    &alice,
                    &g_client.secretary,
                    &g_client.id,
                    0,
                    "after replace_own aba".into()
                )
                .await
                .unwrap_err()
                .status(),
                403
            );
            h.runtime.shutdown().await?;
        }
    }
    Ok(())
}

/// Probe 5 (Exact `list_grants` semantics, balances & worker privilege):
/// Verifies listing presence/absence across all 7 grant lifecycle states and
/// proves that a tenure-ended strict grant still blocks its Secretary session
/// from acting as an ordinary delegated worker until explicitly retired.
#[tokio::test]
async fn list_grants_exact_semantics_and_worker_privilege_across_states() -> Result<()> {
    let probe = Probe::new(Arc::new(MemoryStore::new()));
    let h = open_host(probe.clone()).await?;
    let zero_use = SecretaryGrant {
        secretary: name("claude-assistant"),
        max_requests: 2,
        ..sample_grant()
    };
    prepare_committee(&h, &zero_use).await?;
    let ctx = &h.requests;
    let owner = || h.local.as_ref().unwrap().identify(ctx).unwrap();
    put_session(
        ctx.clone(),
        owner(),
        Ok("alice".into()),
        Ok(SetSecretarySession {
            senator: name("codex-assistant"),
            appointed: true,
        }),
    )
    .await?;

    let partly_used = SecretaryGrant {
        secretary: name("claude-assistant"),
        max_requests: 3,
        ..sample_grant()
    };
    let exhausted = SecretaryGrant {
        secretary: name("claude-assistant"),
        max_requests: 1,
        ..sample_grant()
    };
    let revoked = SecretaryGrant {
        secretary: name("claude-assistant"),
        ..sample_grant()
    };
    let interrupted = SecretaryGrant {
        secretary: name("claude-assistant"),
        ..sample_grant()
    };
    let short_lived = SecretaryGrant {
        secretary: name("claude-assistant"),
        ..sample_grant()
    };
    // `codex-assistant` holds ONLY one strict tenure-bound grant whose tenure will end.
    let tenure_ended = SecretaryGrant {
        secretary: name("codex-assistant"),
        max_requests: 2,
        ..sample_grant()
    };

    for g in [&zero_use, &partly_used, &exhausted, &revoked, &short_lived] {
        issue_grant(ctx, &owner(), g.clone()).await?;
    }
    issue_tenure_grant(ctx, &owner(), tenure_ended.clone()).await?;

    // Consume 1 of 3 slots on `partly_used`, 1 of 1 on `exhausted`, revoke `revoked`.
    dispatch(
        ctx,
        &owner(),
        &partly_used.secretary,
        &partly_used.id,
        0,
        "p0".into(),
    )
    .await?;
    dispatch(
        ctx,
        &owner(),
        &exhausted.secretary,
        &exhausted.id,
        0,
        "e0".into(),
    )
    .await?;
    revoke_grant(ctx, &owner(), &revoked.id).await?;

    // Interrupt `interrupted` on its second registry write (leaving a bare reservation).
    probe.fail("put personal-grants:claude-assistant", Fault::Before);
    assert_eq!(
        issue_grant(ctx, &owner(), interrupted.clone())
            .await
            .unwrap_err()
            .status(),
        500
    );

    // End `tenure_ended` via lead -> worker -> lead.
    for chair in ["worker", "lead"] {
        invoke(
            ctx,
            &owner(),
            None,
            PutChair {
                committee: committee(),
                senator: name(chair),
                acted_by: None,
            },
        )
        .await?;
    }
    // Simulate expired terms on read so scheduling cannot expire the grant before issue.
    assert!(list_grants(ctx, &owner()).await?.contains(&short_lived));
    *probe.expired.lock().unwrap() = Some(short_lived.id);
    let mut listed = list_grants(ctx, &owner()).await?;
    let mut expected = vec![zero_use, partly_used, exhausted, tenure_ended.clone()];
    listed.sort_by_key(|g| g.id.clone());
    expected.sort_by_key(|g| g.id.clone());
    assert_eq!(listed, expected);

    // Bare reservation refuses retry (400) and accepts revoke_grant (200), staying inert.
    assert_eq!(
        issue_grant(ctx, &owner(), interrupted.clone())
            .await
            .unwrap_err()
            .status(),
        400
    );
    revoke_grant(ctx, &owner(), &interrupted.id).await?;

    // Issue a fresh grant on `claude-assistant` in the new tenure and dispatch a root
    // so Chair `lead` can try delegating a child task to `codex-assistant`.
    let parent_grant = SecretaryGrant {
        secretary: name("claude-assistant"),
        max_requests: 1,
        max_children: 2,
        ..sample_grant()
    };
    issue_tenure_grant(ctx, &owner(), parent_grant.clone()).await?;
    let parent_root = dispatch(
        ctx,
        &owner(),
        &parent_grant.secretary,
        &parent_grant.id,
        0,
        "coordinate child".into(),
    )
    .await?;

    // While `tenure_ended` remains unexpired & unrevoked on `codex-assistant`,
    // `codex-assistant` is STILL `personal::privileged` and cannot get an ordinary child slot!
    let try_delegate = |id| TaskCommand {
        id,
        committee: committee(),
        from: Address::senator(&name("lead")),
        root: parent_root.seq,
        operation: ThreadOperation::Delegate {
            worker: name("codex-assistant"),
            body: "ordinary worker task".into(),
        },
    };
    let held_child = invoke(ctx, &owner(), None, try_delegate(EventId::new()))
        .await?
        .event;
    let held_link: Delegation =
        serde_json::from_value(held_child.meta.get(meta::DELEGATION).unwrap().clone())?;
    assert_eq!(
        held_link.slot, None,
        "unrevoked tenure-ended grant keeps session privileged, holding ordinary child delegation"
    );
    assert!(
        invoke(
            ctx,
            &owner(),
            None,
            ReadDelegation(committee(), held_child.seq)
        )
        .await?
        .is_none()
    );

    // Revoking the tenure-ended grant clears `personal::privileged` and restores worker eligibility!
    revoke_grant(ctx, &owner(), &tenure_ended.id).await?;
    let admitted_child = invoke(ctx, &owner(), None, try_delegate(EventId::new()))
        .await?
        .event;
    let admitted_link: Delegation =
        serde_json::from_value(admitted_child.meta.get(meta::DELEGATION).unwrap().clone())?;
    assert_eq!(admitted_link.slot, Some(0));
    assert!(
        invoke(
            ctx,
            &owner(),
            None,
            ReadDelegation(committee(), admitted_child.seq)
        )
        .await?
        .is_some()
    );

    // Dismissing `claude-assistant` removes all its grants from `list_grants`,
    // and reappointing does not restore them.
    put_session(
        ctx.clone(),
        owner(),
        Ok("alice".into()),
        Ok(SetSecretarySession {
            senator: name("claude-assistant"),
            appointed: false,
        }),
    )
    .await?;
    assert!(list_grants(ctx, &owner()).await?.is_empty());
    put_session(
        ctx.clone(),
        owner(),
        Ok("alice".into()),
        Ok(SetSecretarySession {
            senator: name("claude-assistant"),
            appointed: true,
        }),
    )
    .await?;
    assert!(list_grants(ctx, &owner()).await?.is_empty());

    h.runtime.shutdown().await?;
    Ok(())
}

/// Probe 6 (`CHANGELOG.md:8` overstatement check):
/// `CHANGELOG.md:8` states "A chair change whose commit result is uncertain now
/// rebuilds the committee writer from the log." Explicit `SetChair` and `SetSeat`
/// do so via `reply_change`, whereas an implicit `Creator -> FirstAgent` chair
/// change via an ordinary `AppendEvent` whose commit ACK is lost (`Fault::After`)
/// uses `reply_or_log` and does NOT rebuild the writer. (No stale permit results,
/// because `issue_tenure_grant` requires `ChairSource::Set` and `dispatch` refuses
/// when the log and writer disagree.)
#[tokio::test]
async fn implicit_first_agent_uncertain_commit_does_not_rebuild_writer() -> Result<()> {
    let probe = Probe::new(Arc::new(MemoryStore::new()));
    let h = open_host(probe.clone()).await?;
    let ctx = &h.requests;
    let owner = || h.local.as_ref().unwrap().identify(ctx).unwrap();

    // 1. Human creator writes event 1 -> Chair is `alice` (`ChairSource::Creator`).
    invoke(
        ctx,
        &owner(),
        None,
        AppendEvent(NewEvent::new(
            committee(),
            Kind::Note,
            Address::senator(&name("alice")),
            "create committee",
        )),
    )
    .await?;
    let initial = invoke(ctx, &owner(), None, GetChair(committee())).await?;
    assert_eq!(
        (initial.chair, initial.source),
        (Some(name("alice")), Some(ChairSource::Creator))
    );

    // 2. First agent `lead` writes event 2 with `Fault::After`: durable in the log
    //    (changing the log's Chair from `alice` to `lead`), ACK lost (`500`).
    probe.fail("append other", Fault::After);
    let err = invoke(
        ctx,
        &owner(),
        None,
        AppendEvent(NewEvent::new(
            committee(),
            Kind::Note,
            Address::senator(&name("lead")),
            "first agent event",
        )),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status(), 500);

    // Log Chair HAS changed to `lead` (`FirstAgent`)...
    let log_chair = invoke(ctx, &owner(), None, GetChair(committee())).await?;
    assert_eq!(
        (log_chair.chair, log_chair.source),
        (Some(name("lead")), Some(ChairSource::FirstAgent))
    );

    // ...yet the writer was NOT rebuilt: after `worker` writes event 3 and both
    // send heartbeats, a default `issue_grant` for `lead` (passes `offered()` from
    // the log) is REFUSED by the writer at `dispatch` (403) because the un-rebuilt
    // writer folded `worker` as its first agent, not `lead`!
    invoke(
        ctx,
        &owner(),
        None,
        AppendEvent(NewEvent::new(
            committee(),
            Kind::Note,
            Address::senator(&name("worker")),
            "second agent event",
        )),
    )
    .await?;
    for seat in ["lead", "worker", "codex-assistant"] {
        invoke(
            ctx,
            &owner(),
            None,
            SendHeartbeat(
                committee(),
                Heartbeat {
                    agent: name(seat),
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                },
            ),
        )
        .await?;
    }
    put_session(
        ctx.clone(),
        owner(),
        Ok("alice".into()),
        Ok(SetSecretarySession {
            senator: name("codex-assistant"),
            appointed: true,
        }),
    )
    .await?;
    let plain = sample_grant();
    issue_grant(ctx, &owner(), plain.clone()).await?;
    assert_eq!(
        dispatch(ctx, &owner(), &plain.secretary, &plain.id, 0, "work".into())
            .await
            .unwrap_err()
            .status(),
        403,
        "writer was not rebuilt on implicit FirstAgent uncertain commit, so writer and log disagree safely"
    );

    h.runtime.shutdown().await?;
    Ok(())
}
