use futures::{StreamExt, stream};
use kernel_consumer::{ALICE, BOB, Directory, start};
use sins::{
    Address, Client, CommitteeId, EventId, Kind, NewEvent,
    api::*,
    engine::{ApiFailure, Credentials, procedure::*},
};
use std::{hint::black_box, sync::Arc, time::Instant};
fn addr(s: &str) -> Address {
    Address::Senator(s.parse().unwrap())
}
fn committee() -> CommitteeId {
    CommitteeId::new("platform").unwrap()
}
fn note() -> NewEvent {
    NewEvent::new(committee(), Kind::Note, addr("alice"), "example note")
}
fn task() -> RequestTask {
    RequestTask {
        id: EventId::new(),
        committee: committee(),
        from: addr("alice"),
        to: addr("codex"),
        body: "check example".into(),
    }
}
async fn measure<O: Procedure + 'static>(
    c: &Client,
    w: &Credentials,
    mode: &str,
    ops: Vec<O>,
    direct: impl AsyncFn(O) -> Result<O::Output, ApiFailure>,
) {
    match mode {
        "direct" => {
            for op in ops {
                drop(black_box(direct(op).await.unwrap()));
            }
        }
        "typed" => {
            for op in ops {
                drop(black_box(c.invoke(w, op).await.unwrap()));
            }
        }
        "spawn" => {
            for op in ops {
                let (c, w) = (c.clone(), w.clone());
                drop(black_box(
                    tokio::spawn(async move { c.invoke(&w, op).await })
                        .await
                        .unwrap()
                        .unwrap(),
                ));
            }
        }
        "direct8" => {
            let mut s = stream::iter(ops).map(|o| direct(o)).buffer_unordered(8);
            while let Some(x) = s.next().await {
                drop(black_box(x.unwrap()));
            }
        }
        "submit1" | "submit8" => {
            let s = c.submit(
                w,
                ops,
                if mode == "submit1" { 1 } else { 8 }.try_into().unwrap(),
            );
            futures::pin_mut!(s);
            while let Some(x) = s.next().await {
                drop(black_box(x.result.unwrap()));
            }
        }
        _ => unreachable!(),
    }
}
#[tokio::main(worker_threads = 2)]
async fn main() {
    let modes = ["direct", "typed", "submit1", "spawn", "direct8", "submit8"];
    let n = std::env::var("N")
        .unwrap_or("48".into())
        .parse::<usize>()
        .unwrap();
    println!("op,mode,round,block,count,ns");
    for round in 0..6 {
        for name in ["read", "append", "request", "subscribe"] {
            for i in 0..6 {
                let mode = modes[(i + round) % 6];
                let dir = tempfile::tempdir().unwrap();
                let k = start(dir.path(), Arc::new(Directory::default()))
                    .await
                    .unwrap();
                let c = &k.client();
                let w = &Credentials::bearer(ALICE);
                c.append(w, note()).await.unwrap();
                c.append(
                    &Credentials::bearer(BOB),
                    NewEvent::new(committee(), Kind::Note, addr("codex"), "here"),
                )
                .await
                .unwrap();
                for block in 0..n + 4 {
                    macro_rules! run {
                        ($make:expr,$direct:expr) => {{
                            let ops = (0..8).map(|_| $make).collect::<Vec<_>>();
                            let now = Instant::now();
                            measure(c, w, mode, ops, $direct).await;
                            now.elapsed().as_nanos()
                        }};
                    }
                    let ns = match name {
                        "read" => run!(
                            ReadEvents(committee(), EventsQuery::default()),
                            async |o: ReadEvents| c.events(w, &o.0, o.1).await
                        ),
                        "append" => run!(AppendEvent(note()), async |o: AppendEvent| c
                            .append(w, o.0)
                            .await),
                        "request" => {
                            run!(task(), async |o: RequestTask| c.append(w, o.into()).await)
                        }
                        _ => run!(
                            Subscribe(committee(), StreamQuery::default(), false),
                            async |o: Subscribe| c.subscribe(w, &o.0, o.1, o.2).await
                        ),
                    };
                    if block >= 4 {
                        println!("{name},{mode},{round},{block},8,{ns}");
                    }
                }
                k.shutdown().await.unwrap();
            }
        }
    }
}
