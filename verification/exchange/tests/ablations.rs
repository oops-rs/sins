//! The ablation table in docs/compatibility.md. Each test changes one factor of
//! the passing exchange. Hosts are reached only through HOST.md.
mod support;

use serde_json::{Value, json};
use support::*;

/// One receiver with one exported route.
fn receiver(name: &str) -> (Org, String) {
    let (org, token) = (Org::new(name), token());
    org.grant(&token, "sender", "review");
    (org, token)
}

/// Run the passing exchange and describe what a peer can observe. Epochs and
/// tickets are opaque, so only their relations are kept.
fn normalized_exchange(host_command: Vec<String>, flags: &[&str]) -> Value {
    let org = Org::with_host("alpha", host_command);
    let token = token();
    org.grant(&token, "sender", "review");
    let ((task, receipt, mut outcome), committed) = org.session(flags, |host| {
        let peer = host.peer(&token);
        let offer = peer.discover();
        assert_eq!(offer["epoch"], host.epoch);
        let profile = negotiate(&offer, &[DURABLE]).expect("durable profile");
        let task = intent(&offer, &profile, "case-19");
        let outcome = json!({
            "offers": offer["offers"],
            "resolve_before": peer.resolve(&task).get("result").expect("resolve must succeed"),
        });
        let receipt = ticket(&peer.submit(&task), &task);
        (task, receipt, outcome)
    });
    outcome["roots"] = json!(committed.roots);
    let changed = |field: &str, value: &str| {
        let mut other = task.clone();
        other[field] = json!(value);
        other
    };
    let repeated = org.quiet(flags, |host| {
        let peer = host.peer(&token);
        let same = |reply: Value| ticket(&reply, &task) == receipt;
        json!({
            "replay_same_ticket": same(peer.submit(&task)),
            "resolve_same_ticket": same(peer.resolve(&task)),
            "read_same_ticket": same(peer.read(&task, &receipt)),
            "changed_text": code(&peer.submit(&changed("text", "Something else."))),
            "other_epoch": code(&peer.submit(&changed("epoch", "another-log"))),
            "other_profile": code(&peer.submit(&changed("profile", "task-exchange/99"))),
            "unknown_ticket": code(&peer.read(&task, &"0".repeat(64))),
            "unknown_method": code(&peer.call("task.cancel", &json!({}))),
            "extra_field": code(&peer.submit(&changed("priority", "high"))),
            "unknown_token": host.peer("unknown").call("sins.discover", &json!({})),
        })
    });
    outcome["repeated"] = repeated;
    outcome
}

fn expected_exchange() -> Value {
    json!({
        "offers": [{"profile": DURABLE, "role": "receive"}],
        "resolve_before": null,
        "roots": 1,
        "repeated": {
            "replay_same_ticket": true,
            "resolve_same_ticket": true,
            "read_same_ticket": true,
            "changed_text": -32002,
            "other_epoch": -32003,
            "other_profile": -32004,
            "unknown_ticket": -32001,
            "unknown_method": -32601,
            "extra_field": -32602,
            "unknown_token": refusal(),
        },
    })
}

/// Submit one task and stop the host.
fn admit(org: &Org, token: &str) -> (Value, String) {
    let (admitted, stored) = org.session(&[], |host| {
        let peer = host.peer(token);
        let task = intent(&peer.discover(), DURABLE, "case-19");
        let receipt = ticket(&peer.submit(&task), &task);
        (task, receipt)
    });
    assert_eq!(stored.roots, 1);
    admitted
}

#[test]
fn product_version_strings_change_nothing() {
    let host = || configured_host().unwrap_or_else(default_host);
    for version in ["0.0.1", "99.0.0-task-exchange/2"] {
        assert_eq!(
            normalized_exchange(host(), &["--product-version", version]),
            expected_exchange(),
            "{version}"
        );
    }
    assert_eq!(normalized_exchange(host(), &[]), expected_exchange());
}

#[test]
fn different_kernel_behind_the_same_contract_has_the_same_outcome() {
    let baseline = normalized_exchange(default_host(), &[]);
    assert_eq!(baseline, expected_exchange());
    match configured_host() {
        Some(other) => assert_eq!(normalized_exchange(other, &[]), baseline),
        None => println!("SKIPPED cross-kernel comparison: SINS_EXCHANGE_HOST_CMD is unset"),
    }
}

#[test]
fn removed_receiver_support_is_detected_before_any_write() {
    let (org, token) = receiver("alpha");
    let ((), created) = org.session(&[], |_| ());
    assert_eq!(created.roots, 0);
    org.quiet(&["--no-offer"], |host| {
        let peer = host.peer(&token);
        let offer = peer.discover();
        assert_eq!(offer, json!({"epoch": host.epoch, "offers": []}));
        assert_eq!(negotiate(&offer, &[DURABLE, SESSION]), None);
        // The receiver enforces it too, for a sender that ignores the offer.
        let forced = intent(&offer, DURABLE, "case-19");
        for reply in [
            peer.submit(&forced),
            peer.resolve(&forced),
            peer.read(&forced, &"0".repeat(64)),
        ] {
            assert!(code(&reply).is_some(), "{reply}");
        }
    });
}

#[test]
fn without_a_durable_mapping_recovery_fails_and_is_never_claimed() {
    let (org, token) = receiver("alpha");
    let session_only = json!([{"profile": SESSION, "role": "receive"}]);
    let host = org.start(&["--memory", "--crash-after-commit"]);
    let peer = host.peer(&token);
    let offer = peer.discover();
    assert_eq!(offer["offers"], session_only);
    assert_eq!(negotiate(&offer, &[DURABLE]), None);
    let durable = intent(&offer, DURABLE, "case-19");
    assert_eq!(code(&peer.submit(&durable)), Some(-32004));

    // A sender that opts in to the session profile loses the receipt.
    let task = intent(&offer, SESSION, "case-19");
    let submit = json!({"jsonrpc":"2.0","id":"lost","method":"task.submit","params":task});
    assert_eq!(peer.lost_reply(&submit), b"");
    assert_eq!(host.exit_code(), Some(42));

    let host = org.start(&["--memory"]);
    let peer = host.peer(&token);
    let restarted = peer.discover();
    assert_eq!(restarted["offers"], session_only);
    assert_ne!(restarted["epoch"], offer["epoch"]);
    assert_eq!(code(&peer.resolve(&task)), Some(-32003));
    // The key is gone from the new log as well, not only its epoch.
    let mut rebound = task;
    rebound["epoch"] = restarted["epoch"].clone();
    assert_eq!(peer.resolve(&rebound).get("result"), Some(&Value::Null));
}

#[test]
fn epoch_change_between_discovery_and_commit_leaves_the_new_log_empty() {
    let (mut org, token) = receiver("alpha");
    let (offer, old) = org.session(&[], |host| host.peer(&token).discover());
    let profile = negotiate(&offer, &[DURABLE]).unwrap();
    let task = intent(&offer, &profile, "case-19");

    org.replace_store();
    let ((), created) = org.session(&[], |_| ());
    assert_ne!(created.epoch, old.epoch);
    assert_eq!(created.roots, 0);
    org.quiet(&[], |host| {
        let peer = host.peer(&token);
        assert_eq!(code(&peer.submit(&task)), Some(-32003));
        assert_eq!(code(&peer.resolve(&task)), Some(-32003));
    });
}

#[test]
fn access_withdrawn_between_submit_and_read_discloses_nothing() {
    let (org, token) = receiver("alpha");
    let ((), stored) = org.session(&[], |host| {
        let peer = host.peer(&token);
        let task = intent(&peer.discover(), DURABLE, "case-19");
        let receipt = ticket(&peer.submit(&task), &task);

        org.revoke(&token);
        assert_eq!(peer.read(&task, &receipt), refusal());

        // Another admitted peer cannot use the ticket either.
        let other = support::token();
        org.grant(&other, "someone-else", "review");
        let reply = host.peer(&other).read(&task, &receipt);
        assert_eq!(code(&reply), Some(-32001));
        assert!(!reply.to_string().contains(&receipt));

        // The refusal came from the route. The record itself is still there.
        org.grant(&token, "sender", "review");
        assert_eq!(ticket(&peer.read(&task, &receipt), &task), receipt);
    });
    assert_eq!(stored.roots, 1);
}

#[test]
fn reused_request_id_with_a_changed_body_conflicts() {
    let (org, token) = receiver("alpha");
    let (task, receipt) = admit(&org, &token);
    let mut changed = task.clone();
    changed["text"] = json!("A different request.");
    org.quiet(&[], |host| {
        let peer = host.peer(&token);
        assert_eq!(code(&peer.submit(&changed)), Some(-32002));
        assert_eq!(ticket(&peer.resolve(&task), &task), receipt);
    });
}

#[test]
fn reused_request_id_with_a_changed_destination_conflicts() {
    let (org, token) = receiver("alpha");
    let (task, receipt) = admit(&org, &token);
    let mut changed = task.clone();
    changed["destination"] = json!("triage");
    org.quiet(&[], |host| {
        let peer = host.peer(&token);
        // Not exported to this peer. The wire contract does not say whether the
        // route or the key is checked first, so accept either refusal.
        let refused = code(&peer.submit(&changed));
        if configured_host().is_none() {
            assert_eq!(refused, Some(-32001));
        } else {
            assert!(matches!(refused, Some(-32001 | -32002)), "{refused:?}");
        }
        // Exported, but the key already belongs to the first destination.
        org.grant(&token, "sender", "triage");
        assert_eq!(code(&peer.submit(&changed)), Some(-32002));
        org.grant(&token, "sender", "review");
        assert_eq!(ticket(&peer.resolve(&task), &task), receipt);
    });
}

#[test]
fn killed_remote_process_does_not_affect_the_other_host() {
    let (alpha, alpha_token) = receiver("alpha");
    let (beta, beta_token) = receiver("beta");
    let remote = alpha.start(&[]);
    let ((), stored) = beta.session(&[], |local| {
        let peer = local.peer(&beta_token);
        let offer = peer.discover();
        let task = intent(&offer, DURABLE, "case-19");
        let receipt = ticket(&peer.submit(&task), &task);

        remote.peer(&alpha_token).discover();
        let address = remote.address;
        remote.kill();
        assert!(std::net::TcpStream::connect(address).is_err());

        // The same process keeps its old work and still admits new work.
        assert_eq!(ticket(&peer.read(&task, &receipt), &task), receipt);
        let next = intent(&offer, DURABLE, "case-20");
        assert_ne!(ticket(&peer.submit(&next), &next), receipt);
    });
    assert_eq!(stored.roots, 2);
    assert_eq!(alpha.audit().roots, 0);
}
