//! Convene an isolated Senate for the lifetime of this function.
use sins::prelude::*;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let alice = Credentials::generate()?;
    let charter: Charter = Senate::charter("demo").person("alice", &alice);
    let senate = charter.convene().await?;
    assert_eq!(senate.client().identify(&alice).await?.as_str(), "alice");
    println!("embedded ok");
    Ok(())
}
