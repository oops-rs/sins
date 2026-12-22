//! Test host. Each private pipe carries one JSON frame delimited by EOF.
//! Only the harness supplies the trusted endpoint configuration and crash mode.
use sins::{
    Credentials, Kind, Senate,
    rpc::{Dispatcher, Route},
};
use std::{
    io::{Read, Write},
    path::PathBuf,
};

// Debug builds of the SDK's futures outgrow the 1 MiB main-thread stack on
// Windows (STATUS_STACK_OVERFLOW). Run the host on a thread with room to spare.
fn main() {
    let outcome = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(run())
                .map_err(|error| error.to_string())
        })
        .expect("host thread")
        .join()
        .expect("host thread panicked");
    if let Err(error) = outcome {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let database = PathBuf::from(args.next().unwrap());
    let receiver = args.next().unwrap();
    let peer = args.next().unwrap();
    let mode = args.next().unwrap();
    let local = Credentials::generate()?;
    let senate = Senate::charter(&receiver)
        .service("operator", &local)
        .agent("lead", "operator")
        .appoint_speaker("operator")
        .authorize_dispatch("internal", "lead")
        .sqlite(database)
        .convene()
        .await?;
    let client = senate.client();
    let route = Route {
        peer,
        destination: "review".into(),
        committee: "internal".parse()?,
        agent: "lead".parse()?,
    };
    client.join_as_chair(&local, "internal", "lead").await?;
    // Count actual local task roots independently of any transport responses.
    if mode == "audit" {
        let page = client
            .events(&local, &route.committee, Default::default())
            .await?;
        assert!(!page.has_more);
        let roots: Vec<_> = page
            .events
            .iter()
            .filter(|e| e.kind == Kind::Request && e.thread.is_none())
            .map(|e| e.seq)
            .collect();
        let replies = page
            .events
            .iter()
            .filter(|e| {
                e.kind == Kind::Note
                    && e.body == "Legacy observer"
                    && e.thread.is_some_and(|root| roots.contains(&root))
            })
            .count();
        println!(
            "{}",
            serde_json::json!({
                "senate": senate.id(),
                "roots": roots.len(),
                "legacy_replies": replies,
            })
        );
    } else {
        let mut input = Vec::new();
        std::io::stdin().take(65_537).read_to_end(&mut input)?;
        assert!(input.len() <= 65_536);
        let server = Dispatcher::new(client, receiver);
        let reply = server
            .dispatch(&local, &route, &input)
            .await
            .expect("request needs a reply");
        if mode == "lose-reply" {
            let ack: serde_json::Value = serde_json::from_slice(&reply)?;
            assert_eq!(ack["result"]["status"], "accepted");
            // Deliberately exit without flushing a response or gracefully closing SQLite.
            std::process::exit(42)
        }
        std::io::stdout().write_all(&reply)?;
    }
    senate.adjourn().await?;
    Ok(())
}
