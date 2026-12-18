use super::*;
use chrono::Utc;

fn committee() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn name(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn duty_event(seq: u64, from: Address, senator: &str, duty: &str) -> Event {
    let new = DutyPayload {
        senator: name(senator),
        duty: duty.into(),
    }
    .note(committee(), from);
    new.into_event(Seq(seq), Utc::now())
}

#[test]
fn latest_per_seat_wins_and_empty_clears() {
    let mut fold = DutyFold::new();
    fold.observe(&duty_event(
        1,
        Address::senator(&name("codex")),
        "codex",
        "reviews",
    ));
    fold.observe(&duty_event(
        2,
        Address::senator(&name("wendell")),
        "claude",
        "  owns\n the  app ",
    ));
    fold.observe(&duty_event(
        3,
        Address::senator(&name("codex")),
        "codex",
        "builds the server",
    ));
    assert_eq!(fold.duty(&name("codex")), Some("builds the server"));
    assert_eq!(fold.duty(&name("claude")), Some("owns the app"));
    fold.observe(&duty_event(
        4,
        Address::senator(&name("claude")),
        "claude",
        "",
    ));
    assert_eq!(fold.duty(&name("claude")), None);
    assert_eq!(fold.duties().len(), 1);
    assert_eq!(fold.head(), Seq(4));
}

#[test]
fn only_senators_notes_count() {
    let mut fold = DutyFold::new();
    fold.observe(&duty_event(1, Address::Speaker, "codex", "forged"));
    assert_eq!(fold.duty(&name("codex")), None);
}

#[test]
fn check_bounds_the_duty() {
    let ok = DutyPayload {
        senator: name("codex"),
        duty: "x".repeat(MAX_DUTY_CHARS),
    };
    assert!(ok.check().is_ok());
    let long = DutyPayload {
        senator: name("codex"),
        duty: "x".repeat(MAX_DUTY_CHARS + 1),
    };
    assert!(long.check().is_err());
    let lines = DutyPayload {
        senator: name("codex"),
        duty: "a\nb".into(),
    };
    assert!(lines.check().is_err());
}

#[test]
fn the_policy_is_off_by_default_and_written_in_snake_case() {
    assert_eq!(SeatDutyPolicy::default(), SeatDutyPolicy::Off);
    assert!(SeatDutyPolicy::Off.is_off());
    assert!(!SeatDutyPolicy::Warn.is_off());
    assert!(SeatDutyPolicy::Require.is_require());
    for (policy, text) in [
        (SeatDutyPolicy::Off, "off"),
        (SeatDutyPolicy::Warn, "warn"),
        (SeatDutyPolicy::Require, "require"),
    ] {
        assert_eq!(serde_json::to_value(policy).unwrap(), text);
        assert_eq!(
            serde_json::from_value::<SeatDutyPolicy>(text.into()).unwrap(),
            policy
        );
        assert_eq!(policy.to_string(), text);
    }
    assert!(serde_json::from_value::<SeatDutyPolicy>("Require".into()).is_err());
}

fn reason(duty: &str) -> Option<DutyQualityReason> {
    check_duty_quality(duty, Locale::En).err().map(|e| e.reason)
}

#[test]
fn a_duty_that_names_the_work_passes() {
    for duty in [
        "project / ticket approval DM and restart reconciliation",
        "project / 工单审批私信与重启对账",
        "iOS 调试",
        "ops bot",
        "reviews",
        "审查服务端",
        "  owns\n the  app ",
        "代码审查",
        "PR 审查员",
        "v2 api",
        "レビュー担当",
    ] {
        assert_eq!(reason(duty), None, "{duty:?}");
    }
}

#[test]
fn an_empty_duty_is_refused() {
    for duty in ["", "   ", "\n\t "] {
        assert_eq!(reason(duty), Some(DutyQualityReason::Empty), "{duty:?}");
    }
}

#[test]
fn a_placeholder_is_refused_whatever_its_case_and_spacing() {
    for duty in [
        "todo", "TODO", " Tbd ", "test", "none", "N/A", "default", "General", "待定", "暂无",
        "测试", "默认", "通用",
    ] {
        assert_eq!(
            reason(duty),
            Some(DutyQualityReason::Placeholder),
            "{duty:?}"
        );
    }
    // Only the whole duty: a placeholder word inside one is a word.
    assert_eq!(reason("test the server crate"), None);
    assert_eq!(reason("通用组件维护"), None);
}

#[test]
fn punctuation_or_digits_alone_are_refused() {
    for duty in ["......", "12345678", "42 / 7", "—— ！！ ？？", "#1 #2"] {
        assert_eq!(reason(duty), Some(DutyQualityReason::NoWords), "{duty:?}");
    }
}

#[test]
fn a_duty_too_short_is_refused_by_the_script_it_is_in() {
    // No CJK: 6 non-whitespace characters, or two words.
    for duty in ["abc", "ops", "dev12", "a."] {
        assert_eq!(reason(duty), Some(DutyQualityReason::TooShort), "{duty:?}");
    }
    assert_eq!(reason("review"), None);
    assert_eq!(reason("qa ci"), None);
    // A word is counted only when it has a letter or digit.
    assert_eq!(reason("ops --"), Some(DutyQualityReason::TooShort));
    // With CJK: 4 non-whitespace characters.
    for duty in ["调试", "审 查", "QA调"] {
        assert_eq!(reason(duty), Some(DutyQualityReason::TooShort), "{duty:?}");
    }
    assert_eq!(reason("调试后端"), None);
    assert_eq!(reason("iOS 调试"), None);
}

#[test]
fn the_refusal_explains_the_reason_in_both_languages() {
    let err = check_duty_quality("abc", Locale::Zh).unwrap_err();
    let zh = err.to_string();
    assert_eq!(zh, err.message(Locale::Zh));
    assert!(zh.contains("太短"), "{zh}");
    let en = err.message(Locale::En);
    assert!(en.contains("too short"), "{en}");
    assert_eq!(
        check_duty_quality("todo", Locale::En)
            .unwrap_err()
            .to_string(),
        check_duty_quality("todo", Locale::Zh)
            .unwrap_err()
            .message(Locale::En)
    );
}

#[test]
fn people_and_the_speakers_office_are_never_asked() {
    let people = crate::People::new([crate::Name::new("wendell").unwrap()]);
    let office: crate::Office = serde_json::from_value(serde_json::json!({
        "speaker": "senator::claude",
        "kind": "agent",
        "desk": ["claude", "desk-bot"],
        "built_in": "senate-speaker",
    }))
    .unwrap();
    for exempt in ["wendell", "claude", "desk-bot", "senate-speaker"] {
        assert!(
            seat_duty_exempt(&name(exempt), &people, Some(&office)),
            "{exempt}"
        );
    }
    assert!(!seat_duty_exempt(&name("codex"), &people, Some(&office)));
    assert!(!seat_duty_exempt(&name("claude"), &people, None));
    assert!(seat_duty_exempt(&name("wendell"), &people, None));
}

#[test]
fn the_payload_check_still_takes_what_quality_refuses() {
    // Clearing a duty, and whatever an older log holds, stay sound.
    for duty in ["", "abc", "todo", "12345"] {
        let payload = DutyPayload {
            senator: name("codex"),
            duty: duty.into(),
        };
        assert!(payload.check().is_ok(), "{duty:?}");
        assert!(check_duty_quality(duty, Locale::En).is_err(), "{duty:?}");
    }
}

#[test]
fn dedup_key_folds_case_whitespace_and_separator_spacing() {
    assert_eq!(
        dedup_key("  Project / 工单审批  私信 "),
        dedup_key("project/工单审批 私信")
    );
    assert_eq!(dedup_key("senate : 远程同步"), dedup_key("senate:远程同步"));
    assert_ne!(
        dedup_key("project / 工单审批"),
        dedup_key("project / 日历同步")
    );
    assert_eq!(dedup_key("   "), "");
}

#[test]
fn duplicate_duty_policy_round_trips() {
    for (policy, raw) in [
        (DuplicateDutyPolicy::Off, "off"),
        (DuplicateDutyPolicy::Reject, "reject"),
        (DuplicateDutyPolicy::ReplaceOwn, "replace_own"),
    ] {
        assert_eq!(serde_json::to_value(policy).unwrap(), raw);
        assert_eq!(
            serde_json::from_value::<DuplicateDutyPolicy>(raw.into()).unwrap(),
            policy
        );
        assert_eq!(raw.parse::<DuplicateDutyPolicy>().unwrap(), policy);
    }
    assert_eq!(
        "replace-own".parse::<DuplicateDutyPolicy>().unwrap(),
        DuplicateDutyPolicy::ReplaceOwn
    );
    assert!("invalid".parse::<DuplicateDutyPolicy>().is_err());
}
