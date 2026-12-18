use chrono::{Duration, TimeZone, Utc};
use serde_json::json;

use super::*;
use crate::NewEvent;

const SHA: &str = "0a6e8a10c0ffee0a6e8a10c0ffee0a6e8a10c0ff";

fn committee() -> CommitteeId {
    "senate".parse().unwrap()
}

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn people() -> People {
    People::new([name("wendell"), name("alice")])
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 10, 9, 0, 0).unwrap()
}

/// The evaluation thread's root, at seq 10.
fn parent() -> Event {
    NewEvent::new(
        committee(),
        Kind::Question,
        Address::senior(&name("wendell")),
        "eval",
    )
    .into_event(Seq(10), t0())
}

fn plan_id() -> EventId {
    EventId::derived(t0().timestamp_millis().cast_unsigned(), "plan-1")
}

fn plan() -> BatchPlan {
    BatchPlan {
        plan_id: plan_id(),
        committee: committee(),
        parent_root: Seq(10),
        evaluation_id: Some("office#483".into()),
        repo: "oops-rs/office".into(),
        base_sha: SHA.into(),
        authorized_by: name("wendell"),
        authorized_caller: seat("claude-caller"),
        execution_seat: seat("codex-runner"),
        allowed_batches: vec!["case-1".into(), "case-2".into()],
        allowed_actions: vec![BatchAction::Test, BatchAction::Verify],
        expires_at: t0() + Duration::hours(4),
    }
}

/// The plan as `from` writes it in the evaluation thread.
fn grant_by(from: Address, plan: &BatchPlan) -> Event {
    let mut e = NewEvent::new(committee(), Kind::Note, from, "plan")
        .in_thread(plan.parent_root)
        .with_meta(meta::BATCH_PLAN, plan.value());
    e.id = plan.plan_id.clone();
    e.into_event(Seq(11), t0())
}

fn grant() -> Event {
    grant_by(Address::senior(&name("wendell")), &plan())
}

fn revoke_by(from: Address, by: &str) -> Event {
    NewEvent::new(committee(), Kind::Note, from, "revoke")
        .in_thread(Seq(10))
        .with_meta(
            meta::BATCH_PLAN_REVOKE,
            BatchPlanRevocation {
                plan_id: plan_id(),
                revoked_by: name(by),
                reason: None,
            }
            .value(),
        )
        .into_event(Seq(12), t0())
}

fn dispatch(batch: &str, action: BatchAction) -> BatchDispatch {
    BatchDispatch {
        plan_id: plan_id(),
        parent_root: Seq(10),
        batch_id: batch.into(),
        action,
        repo: "oops-rs/office".into(),
        base_sha: SHA.into(),
    }
}

fn request_as(from: &str, to: &str, d: &BatchDispatch) -> Event {
    let mut e = NewEvent::new(
        committee(),
        Kind::Request,
        Address::Senator(seat(from)),
        "run case-1 tests",
    )
    .to(Address::Senator(seat(to)))
    .with_meta(meta::BATCH_DISPATCH, d.value());
    e.id = d.event_id();
    e.into_event(Seq(20), t0() + Duration::minutes(5))
}

fn request(d: &BatchDispatch) -> Event {
    request_as("claude-caller", "codex-runner", d)
}

fn seated(s: &SenatorName) -> bool {
    matches!(s.as_str(), "claude-caller" | "codex-runner")
}

fn check(req: &Event, thread: &[Event]) -> Result<BatchGrant, BatchRefusal> {
    authorize_dispatch(req, thread, &people(), seated, t0() + Duration::minutes(6))
}

fn thread() -> Vec<Event> {
    vec![parent(), grant()]
}

#[test]
fn an_in_scope_dispatch_is_granted_with_a_reason_naming_everything() {
    let grant = check(&request(&dispatch("case-1", BatchAction::Test)), &thread()).unwrap();
    assert_eq!(grant.plan_id, plan_id());
    assert_eq!(grant.authorized_by, name("wendell"));
    assert_eq!(grant.batch_id, "case-1");
    assert_eq!(grant.action, BatchAction::Test);
    for l in [Locale::En, Locale::Zh] {
        let reason = grant.reason(l);
        for part in [
            plan_id().to_string().as_str(),
            "wendell",
            "case-1",
            "test",
            "office#483",
            "[senator::codex-runner]",
        ] {
            assert!(reason.contains(part), "{part} in {reason}");
        }
        crate::testing::assert_senate_vocabulary(&reason);
    }
    assert!(
        grant
            .reason(Locale::En)
            .contains("not yet delivered, started or completed")
    );
    assert!(grant.reason(Locale::Zh).contains("尚未送达、开始或完成"));
    let triage = grant.triage(Locale::En);
    assert_eq!(triage.verdict, TriageVerdict::Agent);
    assert_eq!(triage.rule.as_deref(), Some(RULE_BATCH_PLAN));
}

#[test]
fn the_sha_compares_without_case() {
    let mut d = dispatch("case-2", BatchAction::Verify);
    d.base_sha = SHA.to_uppercase();
    assert!(check(&request(&d), &thread()).is_ok());
}

#[test]
fn out_of_scope_dispatches_fail_closed() {
    let t = thread();
    let refused = |req: &Event| check(req, &t).unwrap_err();

    assert!(matches!(
        refused(&request(&dispatch("case-9", BatchAction::Test))),
        BatchRefusal::BatchNotAllowed { .. }
    ));
    assert!(matches!(
        refused(&request(&dispatch("case-1", BatchAction::Diagnose))),
        BatchRefusal::ActionNotAllowed {
            action: BatchAction::Diagnose
        }
    ));
    let mut wrong_repo = dispatch("case-1", BatchAction::Test);
    wrong_repo.repo = "oops-rs/other".into();
    assert!(matches!(
        refused(&request(&wrong_repo)),
        BatchRefusal::WrongRepo { .. }
    ));
    let mut stale = dispatch("case-1", BatchAction::Test);
    stale.base_sha = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".into();
    assert!(matches!(
        refused(&request(&stale)),
        BatchRefusal::StaleBase { .. }
    ));
    let d = dispatch("case-1", BatchAction::Test);
    assert!(matches!(
        refused(&request_as("codex-runner", "codex-runner", &d)),
        BatchRefusal::WrongCaller { .. }
    ));
    assert!(matches!(
        refused(&request_as("claude-caller", "codex-other", &d)),
        BatchRefusal::WrongSeat { .. }
    ));
    // Every refusal reads as needing a person, in both languages.
    for l in [Locale::En, Locale::Zh] {
        let reason = refused(&request(&stale)).reason(l);
        assert!(reason.contains("deadbeef"), "{reason}");
        let triage = refused(&request(&stale)).triage(l);
        assert_eq!(triage.verdict, TriageVerdict::NeedsHuman);
        assert_eq!(triage.rule.as_deref(), Some(RULE_BATCH_REFUSED));
    }
}

#[test]
fn an_alias_never_matches_a_primary_seat() {
    // The plan names the seat by an alias; the dispatch goes to the primary.
    let mut aliased = plan();
    aliased.execution_seat = seat("runner");
    let thread = vec![
        parent(),
        grant_by(Address::senior(&name("wendell")), &aliased),
    ];
    let refusal = check(&request(&dispatch("case-1", BatchAction::Test)), &thread).unwrap_err();
    assert!(
        matches!(&refusal, BatchRefusal::WrongSeat { expected, .. } if expected.as_str() == "runner"),
        "{refusal:?}"
    );
    // And a dispatch to the alias is no match for a plan naming the primary.
    let d = dispatch("case-1", BatchAction::Test);
    assert!(matches!(
        check(&request_as("claude-caller", "runner", &d), &self::thread()).unwrap_err(),
        BatchRefusal::WrongSeat { .. }
    ));
}

#[test]
fn a_replaced_seat_does_not_inherit_the_plan() {
    let d = dispatch("case-1", BatchAction::Test);
    let req = request(&d);
    // The execution seat was replaced: its old name is no longer seated.
    let refusal = authorize_dispatch(
        &req,
        &thread(),
        &people(),
        |s| s.as_str() == "claude-caller" || s.as_str() == "codex-runner-2",
        t0() + Duration::minutes(6),
    )
    .unwrap_err();
    assert!(matches!(refusal, BatchRefusal::SeatGone { .. }));
    let reason = refusal.reason(Locale::En);
    assert!(
        reason.contains("[senator::codex-runner] is no longer seated"),
        "{reason}"
    );
    assert!(reason.contains("does not move to a new seat"), "{reason}");
    // The replacement, by its own new name, is not the plan's seat.
    assert!(matches!(
        check(
            &request_as("claude-caller", "codex-runner-2", &d),
            &thread()
        )
        .unwrap_err(),
        BatchRefusal::WrongSeat { .. }
    ));
    // A replaced caller fails too.
    let refusal = authorize_dispatch(
        &req,
        &thread(),
        &people(),
        |s| s.as_str() == "codex-runner",
        t0() + Duration::minutes(6),
    )
    .unwrap_err();
    assert!(matches!(refusal, BatchRefusal::CallerGone { .. }));
}

#[test]
fn an_expired_plan_grants_nothing() {
    let req = request(&dispatch("case-1", BatchAction::Test));
    let late = authorize_dispatch(
        &req,
        &thread(),
        &people(),
        seated,
        t0() + Duration::hours(5),
    );
    assert!(matches!(late, Err(BatchRefusal::Expired { .. })));
}

#[test]
fn a_persons_revocation_ends_the_plan_and_an_agents_does_not_count() {
    let req = request(&dispatch("case-1", BatchAction::Test));
    let mut t = thread();
    t.push(revoke_by(
        Address::Senator(seat("claude-caller")),
        "wendell",
    ));
    assert!(
        check(&req, &t).is_ok(),
        "an agent cannot revoke as a person"
    );
    t.push(revoke_by(Address::senior(&name("alice")), "alice"));
    assert!(matches!(
        check(&req, &t),
        Err(BatchRefusal::Revoked { by, .. }) if by == name("alice")
    ));
}

#[test]
fn only_a_persons_own_grant_is_a_plan() {
    let req = request(&dispatch("case-1", BatchAction::Test));
    // An agent writing the plan for itself.
    let forged = grant_by(Address::Senator(seat("claude-caller")), &plan());
    assert!(BatchPlan::grant_of(&forged, &people()).is_none());
    assert!(matches!(
        check(&req, &[parent(), forged]),
        Err(BatchRefusal::PlanNotFound { .. })
    ));
    // The Speaker writing it.
    let speaker = grant_by(Address::Speaker, &plan());
    assert!(BatchPlan::grant_of(&speaker, &people()).is_none());
    // A person naming someone else as the authorizer.
    let alice = grant_by(Address::senior(&name("alice")), &plan());
    assert!(BatchPlan::grant_of(&alice, &people()).is_none());
    // Written on someone's behalf.
    let mut proxied = grant();
    proxied.on_behalf_of = Some(Address::senior(&name("wendell")));
    assert!(BatchPlan::grant_of(&proxied, &people()).is_none());
    // An id that is not the plan's.
    let mut other_id = grant();
    other_id.id = EventId::new();
    assert!(BatchPlan::grant_of(&other_id, &people()).is_none());
    // Outside the plan's thread.
    let mut elsewhere = grant();
    elsewhere.thread = Some(Seq(99));
    assert!(BatchPlan::grant_of(&elsewhere, &people()).is_none());
}

#[test]
fn free_text_and_thread_membership_are_never_grants() {
    // A request whose body claims a plan, with no dispatch payload.
    let claims = NewEvent::new(
        committee(),
        Kind::Request,
        Address::Senator(seat("claude-caller")),
        format!("authorized under plan {}", plan_id()),
    )
    .to(Address::Senator(seat("codex-runner")))
    .into_event(Seq(21), t0());
    assert!(matches!(
        check(&claims, &thread()),
        Err(BatchRefusal::Malformed(_))
    ));
    // A dispatch posted as a reply inside the approved thread.
    let mut in_thread = request(&dispatch("case-1", BatchAction::Test));
    in_thread.thread = Some(Seq(10));
    assert!(matches!(
        check(&in_thread, &thread()),
        Err(BatchRefusal::Malformed(_))
    ));
    assert!(is_agent_request_in_thread(&in_thread, &people()));
    // A person's follow-up request is not an agent's.
    let mut persons = in_thread.clone();
    persons.from = Address::senior(&name("wendell"));
    assert!(!is_agent_request_in_thread(&persons, &people()));
}

#[test]
fn a_dispatch_must_carry_its_derived_id() {
    let mut req = request(&dispatch("case-1", BatchAction::Test));
    req.id = EventId::new();
    assert_eq!(check(&req, &thread()), Err(BatchRefusal::IdMismatch));
    // Same (plan, batch, action): same id, so the log stores it once.
    assert_eq!(
        dispatch("case-1", BatchAction::Test).event_id(),
        dispatch("case-1", BatchAction::Test).event_id()
    );
    assert_ne!(
        dispatch("case-1", BatchAction::Test).event_id(),
        dispatch("case-1", BatchAction::Verify).event_id()
    );
}

#[test]
fn plan_shape_is_checked() {
    let mut p = plan();
    assert!(p.check().is_ok());
    p.allowed_batches.clear();
    assert!(p.check().is_err());
    let mut p = plan();
    p.allowed_actions.clear();
    assert!(p.check().is_err());
    let mut p = plan();
    p.base_sha = "main".into();
    assert!(p.check().is_err());
    let mut p = plan();
    p.repo = "a\nb".into();
    assert!(p.check().is_err());
    // An action outside the enum does not parse.
    let mut raw = plan().value();
    raw["allowed_actions"] = json!(["deploy"]);
    assert!(serde_json::from_value::<BatchPlan>(raw).is_err());
}

fn reply(from: Address, kind: Kind, meta_kv: Option<(&str, Value)>, seq: u64) -> Event {
    let mut e = NewEvent::new(committee(), kind, from, "x").in_thread(Seq(20));
    if let Some((k, v)) = meta_kv {
        e = e.with_meta(k, v);
    }
    e.into_event(Seq(seq), t0())
}

fn receipt_from(from: &str, root: &Event, phase: BatchReceiptPhase, seq: u64) -> Event {
    let r =
        BatchReceipt::for_dispatch(root, phase, "run-7".into(), Some("out/case-1".into())).unwrap();
    reply(
        Address::Senator(seat(from)),
        Kind::Status,
        Some((meta::BATCH_RECEIPT, r.value())),
        seq,
    )
}

fn granted_note(root: &Event) -> Event {
    reply(
        Address::Speaker,
        Kind::Note,
        Some((
            meta::TRIAGE,
            check(root, &thread()).unwrap().triage(Locale::En).value(),
        )),
        21,
    )
}

#[test]
fn only_a_full_commit_id_is_a_base_sha() {
    let hex = |n: usize| "a1b2c3d4e5f6".repeat(8)[..n].to_owned();
    for ok in [hex(40), hex(64), hex(40).to_uppercase()] {
        assert!(check_sha(&ok).is_ok(), "{ok}");
    }
    for bad in [
        hex(7),
        hex(12),
        hex(39),
        hex(41),
        hex(63),
        hex(65),
        String::new(),
        format!("{}g", hex(39)),
        format!("{} ", hex(39)),
        "main".into(),
    ] {
        assert!(check_sha(&bad).is_err(), "{bad:?}");
        let mut p = plan();
        p.base_sha = bad.clone();
        assert!(p.check().is_err(), "a plan with {bad:?}");
        let mut d = dispatch("case-1", BatchAction::Test);
        d.base_sha = bad.clone();
        assert!(d.check().is_err(), "a dispatch with {bad:?}");
        // And the scope check refuses it as malformed, never as a match.
        assert!(matches!(
            check(&request(&d), &thread()),
            Err(BatchRefusal::Malformed(_))
        ));
    }
}

#[test]
fn stages_advance_only_on_the_execution_seats_verified_receipts() {
    use BatchDelivery::{Delivered, NotDelivered, Uncertain, Unknown};
    let root = request(&dispatch("case-1", BatchAction::Test));
    let granted = granted_note(&root);
    let started = receipt_from("codex-runner", &root, BatchReceiptPhase::Started, 22);
    let done = receipt_from("codex-runner", &root, BatchReceiptPhase::Completed, 23);
    let failed = receipt_from("codex-runner", &root, BatchReceiptPhase::Failed, 23);
    let stage = |replies: &[&Event], d| batch_stage(&root, replies.iter().copied(), d);

    assert_eq!(stage(&[], Unknown), Some(BatchStage::AwaitingVerification));
    assert_eq!(stage(&[&granted], Unknown), Some(BatchStage::Granted));
    assert_eq!(stage(&[&granted], NotDelivered), Some(BatchStage::Granted));
    assert_eq!(stage(&[&granted], Delivered), Some(BatchStage::Delivered));
    assert_eq!(
        stage(&[&granted, &started], Delivered),
        Some(BatchStage::Started)
    );
    assert_eq!(
        stage(&[&granted, &started], Unknown),
        Some(BatchStage::Started)
    );
    assert_eq!(
        stage(&[&granted, &started, &done], Delivered),
        Some(BatchStage::Completed)
    );
    assert_eq!(
        stage(&[&granted, &started, &failed], Delivered),
        Some(BatchStage::Failed)
    );
    let progress = |replies: &[&Event], d| {
        batch_progress(&root, replies.iter().copied(), d)
            .unwrap()
            .reconcile
    };
    // A receipt on a dispatch never granted, or never handed over here.
    assert_eq!(
        progress(&[&started], Unknown),
        Some(ReconcileReason::ActivityWithoutGrant)
    );
    assert_eq!(
        progress(&[&granted, &done], NotDelivered),
        Some(ReconcileReason::ReceiptWithoutDelivery)
    );
    // A hand-over that began and never finished recorded.
    assert_eq!(
        progress(&[&granted], Uncertain),
        Some(ReconcileReason::DeliveryUncertain)
    );
    assert_eq!(
        progress(&[&granted, &started], Uncertain),
        Some(ReconcileReason::DeliveryUncertain)
    );
    // Closed with no verified completion.
    let closed = reply(
        Address::senior(&name("wendell")),
        Kind::Status,
        Some((
            meta::STATUS,
            StatusPayload::new(StatusState::Archived).value(),
        )),
        25,
    );
    assert_eq!(
        progress(&[&granted, &started, &closed], Delivered),
        Some(ReconcileReason::ArchivedWithoutCompletion)
    );
    assert_eq!(
        progress(&[&granted, &closed], Delivered),
        Some(ReconcileReason::ArchivedWithoutCompletion)
    );
    assert_eq!(
        stage(&[&granted, &started, &done, &closed], Delivered),
        Some(BatchStage::Completed)
    );
    let refused = reply(
        Address::Speaker,
        Kind::Note,
        Some((
            meta::TRIAGE,
            BatchRefusal::IdMismatch.triage(Locale::En).value(),
        )),
        26,
    );
    assert_eq!(stage(&[&refused], Unknown), Some(BatchStage::Refused));
    for stage in [
        BatchStage::Granted,
        BatchStage::Delivered,
        BatchStage::Started,
        BatchStage::Completed,
        BatchStage::Failed,
        BatchStage::ReconcileNeeded,
    ] {
        assert_ne!(stage.label(Locale::En), stage.label(Locale::Zh));
    }
    // Only dispatches have a stage.
    assert_eq!(batch_stage(&parent(), [], Unknown), None);
}

/// The seat's generic `processing` status, its artifacts or its answer is
/// no start and no completion: without a verified receipt it needs
/// reconciling.
#[test]
fn generic_progress_or_an_answer_never_starts_or_completes_a_dispatch() {
    use BatchDelivery::Delivered;
    let root = request(&dispatch("case-1", BatchAction::Test));
    let granted = granted_note(&root);
    let runner = Address::Senator(seat("codex-runner"));
    let mut status = StatusPayload::new(StatusState::Processing);
    let processing = reply(
        runner.clone(),
        Kind::Status,
        Some((meta::STATUS, status.value())),
        22,
    );
    status.artifacts = vec![crate::ArtifactRef {
        label: "log".into(),
        value: "out/case-1.log".into(),
    }];
    let evidence = reply(
        runner.clone(),
        Kind::Status,
        Some((meta::STATUS, status.value())),
        23,
    );
    let answer = reply(runner.clone(), Kind::Answer, None, 24);
    for generic in [&processing, &evidence, &answer] {
        let p = batch_progress(&root, [&granted, generic], Delivered).unwrap();
        assert_eq!(p.stage, BatchStage::ReconcileNeeded, "{generic:?}");
        assert_eq!(p.reconcile, Some(ReconcileReason::UnverifiedActivity));
        assert_ne!(
            ReconcileReason::UnverifiedActivity.label(Locale::En),
            ReconcileReason::UnverifiedActivity.label(Locale::Zh)
        );
        // Without a grant it is activity on an ungranted dispatch.
        assert_eq!(
            batch_progress(&root, [generic], Delivered)
                .unwrap()
                .reconcile,
            Some(ReconcileReason::ActivityWithoutGrant)
        );
    }
    // After a verified start, the seat's answer is no completion.
    let started = receipt_from("codex-runner", &root, BatchReceiptPhase::Started, 25);
    assert_eq!(
        batch_stage(&root, [&granted, &started, &answer], Delivered),
        Some(BatchStage::Started)
    );
}

#[test]
fn a_receipt_counts_only_from_the_execution_seat_for_exactly_its_dispatch() {
    let root = request(&dispatch("case-1", BatchAction::Test));
    let granted = granted_note(&root);
    let good = receipt_from("codex-runner", &root, BatchReceiptPhase::Completed, 22);
    assert!(BatchReceipt::verified(&good, &root).is_some());
    // From the caller, or a stranger.
    for from in ["claude-caller", "intruder"] {
        let e = receipt_from(from, &root, BatchReceiptPhase::Completed, 22);
        assert!(BatchReceipt::verified(&e, &root).is_none(), "{from}");
        assert_eq!(
            batch_progress(&root, [&granted, &e], BatchDelivery::Delivered)
                .unwrap()
                .reconcile,
            Some(ReconcileReason::UnverifiedReceipt)
        );
    }
    // On someone's behalf.
    let mut proxied = good.clone();
    proxied.on_behalf_of = Some(Address::Senator(seat("codex-runner")));
    assert!(BatchReceipt::verified(&proxied, &root).is_none());
    // Naming another dispatch, plan, batch or action.
    let other = request(&dispatch("case-2", BatchAction::Test));
    let r = BatchReceipt::of(&good).unwrap();
    for wrong in [
        BatchReceipt {
            dispatch_id: other.id.clone(),
            ..r.clone()
        },
        BatchReceipt {
            plan_id: EventId::new(),
            ..r.clone()
        },
        BatchReceipt {
            batch_id: "case-2".into(),
            ..r.clone()
        },
        BatchReceipt {
            action: BatchAction::Verify,
            ..r.clone()
        },
        BatchReceipt {
            run_id: "a\nb".into(),
            ..r.clone()
        },
    ] {
        let mut e = good.clone();
        e.meta.insert(meta::BATCH_RECEIPT.into(), wrong.value());
        assert!(BatchReceipt::verified(&e, &root).is_none(), "{wrong:?}");
    }
    // In another thread.
    let mut elsewhere = good.clone();
    elsewhere.thread = Some(Seq(99));
    assert!(BatchReceipt::verified(&elsewhere, &root).is_none());
}

fn context(plan_thread: Vec<Event>, dispatch_thread: Vec<Event>) -> BatchContext {
    BatchContext {
        plan_thread,
        dispatch_thread,
        people: people(),
        agents: vec![seat("claude-caller"), seat("codex-runner")],
    }
}

/// The delivery-time re-check: what changed since the Speaker's grant
/// refuses the hand-over.
#[test]
fn the_delivery_check_refuses_what_changed_since_the_grant() {
    let root = request(&dispatch("case-1", BatchAction::Test));
    let soon = t0() + Duration::minutes(6);
    assert!(matches!(
        delivery_check(&root, &context(thread(), vec![]), soon),
        DeliveryCheck::Deliver(_)
    ));
    // Expired since.
    assert!(matches!(
        delivery_check(&root, &context(thread(), vec![]), t0() + Duration::hours(5)),
        DeliveryCheck::Refused(BatchRefusal::Expired { .. })
    ));
    // Revoked since.
    let revoked = vec![
        parent(),
        grant(),
        revoke_by(Address::senior(&name("wendell")), "wendell"),
    ];
    assert!(matches!(
        delivery_check(&root, &context(revoked, vec![]), soon),
        DeliveryCheck::Refused(BatchRefusal::Revoked { .. })
    ));
    // A seat unseated or replaced since.
    for (gone, keep) in [
        ("codex-runner", "claude-caller"),
        ("claude-caller", "codex-runner"),
    ] {
        let mut ctx = context(thread(), vec![]);
        ctx.agents = vec![seat(keep), seat(&format!("{gone}-2"))];
        let got = delivery_check(&root, &ctx, soon);
        assert!(
            matches!(
                got,
                DeliveryCheck::Refused(
                    BatchRefusal::SeatGone { .. } | BatchRefusal::CallerGone { .. }
                )
            ),
            "{gone}: {got:?}"
        );
    }
    // The plan gone from its thread.
    assert!(matches!(
        delivery_check(&root, &context(vec![parent()], vec![]), soon),
        DeliveryCheck::Refused(BatchRefusal::PlanNotFound { .. })
    ));
    // Something already ran on it: reconcile, never again.
    let started = receipt_from("codex-runner", &root, BatchReceiptPhase::Started, 22);
    assert_eq!(
        delivery_check(&root, &context(thread(), vec![started]), soon),
        DeliveryCheck::Reconcile(ReconcileReason::ReceiptWithoutDelivery)
    );
    let mut status = StatusPayload::new(StatusState::Processing);
    status.artifacts.clear();
    let processing = reply(
        Address::Senator(seat("codex-runner")),
        Kind::Status,
        Some((meta::STATUS, status.value())),
        22,
    );
    assert_eq!(
        delivery_check(&root, &context(thread(), vec![processing]), soon),
        DeliveryCheck::Reconcile(ReconcileReason::UnverifiedActivity)
    );
}
