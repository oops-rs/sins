use kernel_consumer::{ALICE, BOB, CI, Directory, start};
use sins::api::{ProposalAction, ResolveProposalRequest};
use sins::engine::{Credentials, procedure::*};
use sins::{
    Address, CommitteeId, Kind, NewEvent, ProposalEffect, ProposalPayload, ProposalState,
    SenatorName, meta,
};
use std::sync::Arc;

#[tokio::test]
async fn office_and_proposal_authority_are_checked_separately() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = start(dir.path(), Arc::new(Directory::default()))
        .await
        .unwrap();
    let client = kernel.client();
    let alice = Credentials::bearer(ALICE);
    let committee: CommitteeId = "platform".parse().unwrap();
    let codex: SenatorName = "codex".parse().unwrap();
    let proposal = ProposalPayload {
        v: 1,
        title: "Adopt policy".into(),
        resolution: "Adopt the reviewed changes.".into(),
        effect: ProposalEffect::Decision,
        origin_order: None,
        origin_order_rev: None,
        matters: vec![],
        supersedes: None,
    };
    let event = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::Senator(codex.clone()),
        "review",
    )
    .with_meta(meta::PROPOSAL, proposal.value());
    let root = client
        .invoke(&Credentials::bearer(BOB), AppendEvent(event))
        .await
        .unwrap()
        .event;
    let assign = |acted_by| PutChair {
        committee: committee.clone(),
        senator: codex.clone(),
        acted_by,
    };
    assert_eq!(
        client
            .invoke(&alice, assign(Some(codex.clone())))
            .await
            .unwrap_err()
            .status(),
        403
    );
    client.invoke(&alice, assign(None)).await.unwrap();
    assert_eq!(
        client
            .invoke(&alice, GetChair(committee.clone()))
            .await
            .unwrap()
            .chair,
        Some(codex.clone())
    );
    let resolve = || {
        ResolveProposal(
            committee.clone(),
            root.seq,
            ResolveProposalRequest {
                action: ProposalAction::Approve,
                expected_revision: root.id.clone(),
            },
        )
    };
    assert_eq!(
        client
            .invoke(&Credentials::bearer(CI), resolve())
            .await
            .unwrap_err()
            .status(),
        403
    );
    client.invoke(&alice, resolve()).await.unwrap();
    let detail = client
        .invoke(&alice, GetProposal(committee.clone(), root.seq))
        .await
        .unwrap();
    assert_eq!(detail.state, ProposalState::Approved);
    kernel.shutdown().await.unwrap();
}
