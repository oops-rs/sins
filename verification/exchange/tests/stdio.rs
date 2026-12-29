//! Each call starts a fresh host. The receiver retains only its own store.
use serde_json::{Value, json};
use sins::rpc::{Discovery, TASK_EXCHANGE};
use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

fn run(dir: &Path, receiver: &str, peer: &str, mode: &str, frame: Value) -> Value {
    let mut host = Command::new(env!("CARGO_BIN_EXE_exchange-host"))
        .current_dir(dir)
        .arg(dir.join(format!("{receiver}.db")))
        .args([receiver, peer, mode])
        .env("HOME", dir)
        .env("SENATE_HOME", dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    host.stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&frame).unwrap())
        .unwrap();
    let out = host.wait_with_output().unwrap();
    if mode == "lose-reply" {
        assert_eq!(out.status.code(), Some(42));
        assert!(out.stdout.is_empty());
        return Value::Null;
    }
    assert!(out.status.success(), "{:?}", out.status);
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    if mode != "audit" {
        assert_eq!(result["jsonrpc"], "2.0");
        assert_eq!(result["id"], frame["id"]);
    }
    result
}

#[test]
fn durable_exchange_in_both_directions() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap();
    let mut tickets = Vec::new();
    for (receiver, sender) in [("alpha", "beta"), ("beta", "alpha")] {
        let call = |mode, id, method: &str, params: Value| {
            run(
                &dir,
                receiver,
                sender,
                mode,
                json!({
                    "jsonrpc":"2.0","id":id,"method":method,"params":params
                }),
            )
        };
        let discover = || {
            serde_json::from_value::<Discovery>(
                call("normal", 1, "sins.discover", json!({}))["result"].clone(),
            )
            .unwrap()
        };
        let offer = discover();
        assert!(offer.negotiate(&["task-exchange/99"]).is_none());
        let profile = offer.negotiate(&[TASK_EXCHANGE]).unwrap();
        let submit = json!({"profile":profile.profile,"epoch":profile.epoch,"request_id":"bug-123","destination":"review","text":"Check issue\n回归"});
        let mut bad = submit.clone();
        bad["profile"] = json!("task-exchange/99");
        assert!(call("normal", 2, "task.submit", bad)["error"].is_object());
        let audit = || run(&dir, receiver, sender, "audit", Value::Null);
        let before = audit();
        assert!(before["senate"].is_string());
        assert_eq!(before["roots"], 0);
        // The sender records its intent first. A different transport ID is
        // used for every retry, while the original business ID stays pinned.
        let intent = dir.join(format!("{sender}.json"));
        std::fs::write(&intent, serde_json::to_vec(&submit).unwrap()).unwrap();
        call("lose-reply", 3, "task.submit", submit);
        if let Some(old) = std::env::var_os("SINS_LEGACY_HOST") {
            let old = Command::new(old)
                .current_dir(&dir)
                .env("HOME", &dir)
                .env("SENATE_HOME", &dir)
                .args(["legacy-event", receiver])
                .status()
                .unwrap();
            assert!(old.success());
        }
        assert_eq!(discover().epoch, profile.epoch);
        let submit: Value = serde_json::from_slice(&std::fs::read(intent).unwrap()).unwrap();
        let key = json!({"profile":submit["profile"],"epoch":submit["epoch"],"request_id":submit["request_id"]});
        let ack = call("normal", 4, "task.resolve", key.clone());
        let ticket = ack["result"]["ticket"].as_str().expect("recover receipt");
        assert!(!ticket.is_empty());
        assert_eq!(ack["result"]["request_id"], "bug-123");
        assert_eq!(ack["result"]["epoch"], profile.epoch);
        let replay = call("normal", 5, "task.submit", submit.clone());
        assert_eq!(replay["result"]["ticket"], ticket);
        let read = json!({"profile":profile.profile,"epoch":profile.epoch,"ticket":ticket});
        let status = call("normal", 6, "task.read", read.clone());
        assert_eq!(status["result"]["status"], "accepted");
        assert_eq!(status["result"]["ticket"], ticket);
        assert!(!status.to_string().contains("internal"));
        let other = run(
            &dir,
            receiver,
            "gamma",
            "normal",
            json!({"jsonrpc":"2.0","id":7,"method":"task.read","params":read}),
        );
        assert!(other["error"].is_object() || other.get("result") == Some(&Value::Null));
        let mut conflict = submit;
        conflict["text"] = json!("Different intent");
        assert!(call("normal", 8, "task.submit", conflict)["error"].is_object());
        let after = audit();
        assert_eq!(after["senate"], before["senate"]);
        assert_eq!(after["roots"], 1);
        assert_eq!(
            after["legacy_replies"],
            usize::from(std::env::var_os("SINS_LEGACY_HOST").is_some())
        );
        tickets.push(ticket.to_owned());
    }
    assert_ne!(tickets[0], tickets[1]);
}

#[test]
fn product_version_is_not_an_offer() {
    // Without the compatibility lab this tests the minimal legacy shape.
    // Pass the lab's captured Me to check the frozen release response as well.
    let mut values = vec![json!({"version":"0.1.0","epoch":"demo"})];
    if let Some(path) = std::env::var_os("SINS_LEGACY_ME") {
        let old: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let expected = std::env::var("SINS_LEGACY_VERSION").unwrap_or_else(|_| "0.1.0".into());
        assert!(matches!(
            expected.as_str(),
            "0.1.0"
                | "0.2.0"
                | "0.3.0"
                | "0.4.0"
                | "0.5.0"
                | "0.6.0"
                | "0.6.1"
                | "0.6.2"
                | "0.7.0"
                | "0.7.1"
                | "0.8.0"
                | "0.8.1"
                | "0.9.0"
                | "0.9.1"
        ));
        assert_eq!(old["version"], expected);
        values.push(old);
    }
    for value in values {
        assert!(!value["epoch"].as_str().unwrap().is_empty());
        assert!(serde_json::from_value::<Discovery>(value).is_err());
    }
}
