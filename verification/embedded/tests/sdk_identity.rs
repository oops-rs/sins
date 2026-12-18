//! A host can register principals without exporting generated tokens.
use sins::{Credentials, Organization, PrincipalKind};

#[tokio::test]
async fn generated_credentials_are_distinct_and_registration_is_local()
-> Result<(), Box<dyn std::error::Error>> {
    let alice = Credentials::generate()?;
    let ci = Credentials::generate()?;
    let kernel = Organization::new("demo")
        .person("alice", &alice)
        .service("ci", &ci)
        .agent("lead", "ci")
        .speaker("ci")
        .start()
        .await?;
    let client = kernel.client();
    let human = client.me(&alice).await?;
    assert_eq!(human.person.as_str(), "alice");
    assert_eq!(human.person_kind, PrincipalKind::Person);
    let bot = client.me(&ci).await?;
    assert_eq!(bot.person.as_str(), "ci");
    assert_eq!(bot.person_kind, PrincipalKind::Service);
    assert_eq!(
        client
            .identify(&Credentials::generate()?)
            .await
            .unwrap_err()
            .status(),
        401
    );
    kernel.shutdown().await?;

    let other = Organization::new("other")
        .person("alice", &alice)
        .start()
        .await?;
    assert_eq!(
        other.client().identify(&ci).await.unwrap_err().status(),
        401
    );
    other.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn registration_rejects_ambiguous_credentials_without_disclosing_them() {
    let marker = "sdk-identity-fixture";
    let who = Credentials::bearer(marker);
    assert!(!format!("{who:?}").contains(marker));
    for invalid in [
        Credentials::bearer(""),
        Credentials::bearer(" \t"),
        Credentials::bearer(format!(" {marker}")),
        Credentials::bearer(format!("{marker}\n")),
        who.clone().from_committee("ios".parse().unwrap()),
    ] {
        let result = Organization::new("demo")
            .service("ci", &invalid)
            .start()
            .await;
        let error = result.err().expect("invalid registration accepted");
        assert!(!format!("{error:?} {error}").contains(marker));
    }
    let result = Organization::new("demo")
        .person("alice", &who)
        .service("ci", &who)
        .start()
        .await;
    let error = result.err().expect("shared credential accepted");
    assert!(!format!("{error:?} {error}").contains(marker));
}
