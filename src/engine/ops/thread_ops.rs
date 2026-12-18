//! Server-authored links, receipts and execution decisions for mailbox threads.

use crate::api::{AppendResponse, Resolved, ThreadOperation};
use crate::{
    Address, Appended, CommitteeId, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind,
    Locator, NewEvent, Origin, Roster, SenatorName, StatusPayload, StatusState, meta,
};

use super::append::{asked_it, is_current_chair};
use super::{ApiFailure, Context, Person};
use crate::engine::hub::AppendReceipt;

pub(crate) async fn execute(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    mut command: NewEvent,
) -> Result<AppendResponse, ApiFailure> {
    state.running()?;
    let operation: ThreadOperation =
        serde_json::from_value(command.meta[ThreadOperation::META_KEY].clone())
            .map_err(|e| ApiFailure::bad_request(format!("invalid thread operation: {e}")))?;
    // Bind the typed operation, including its defaults, before converting
    // it to an event whose shape can be identical to a plain append.
    command.meta.insert(
        ThreadOperation::META_KEY.into(),
        serde_json::json!(operation),
    );
    AppendReceipt::new(&person.0, &command)?
        .scope(apply(state, person, caller, command, operation))
        .await
}

async fn apply(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    command: NewEvent,
    operation: ThreadOperation,
) -> Result<AppendResponse, ApiFailure> {
    let actor = command
        .from
        .as_senator()
        .ok_or_else(|| ApiFailure::forbidden("thread operations require a senator"))?;
    let seq = command
        .thread
        .filter(|_| {
            command.kind == Kind::Status
                && command.meta.keys().all(|key| {
                    matches!(key.as_str(), ThreadOperation::META_KEY | "verified_origin")
                })
                && command.on_behalf_of.is_none()
                && command.to.is_empty()
                && command.refs.is_none()
                && command.source.is_none()
                && command.mirror.is_none()
                && command.body.is_empty()
        })
        .ok_or_else(|| ApiFailure::bad_request("invalid thread operation envelope"))?;
    state
        .require_committee_access(person, &command.committee, caller)
        .await?;
    state.act_as(person, actor).await?;
    let roster = state.hub.roster().await?;
    let human = actor.name() == &person.0
        && roster
            .principal(&person.0)
            .is_some_and(|p| p.kind.is_person());
    let auth = operation
        .requires_execution_authority()
        .then(|| execution_authority(&roster, person, actor, human))
        .transpose()?;
    let root = state
        .hub
        .get(&command.committee, seq)
        .await?
        .ok_or_else(|| ApiFailure::bad_request(format!("no thread at #{}", seq)))?;
    let root = match root.thread {
        Some(seq) => state
            .hub
            .get(&root.committee, seq)
            .await?
            .filter(|event| event.thread.is_none())
            .ok_or_else(|| ApiFailure::bad_request("thread root does not exist"))?,
        None => root,
    };
    if matches!(
        operation,
        ThreadOperation::Delegate { .. } | ThreadOperation::RevokeDelegation
    ) && (caller.is_some_and(|c| c != &root.committee) || seq != root.seq)
    {
        return Err(ApiFailure::forbidden("delegation requires a local root"));
    }
    check_mandate_decision(state, &roster, person, caller, &root, &operation, human).await?;
    let from = command.from;
    let result = match operation {
        ThreadOperation::Forward { to, note, .. } => {
            if let Some(there) = to.committee() {
                state
                    .require_committee_access(person, there, caller)
                    .await?;
                state
                    .check_cross_committee_privacy(&root.committee, there)
                    .await?;
            }
            let (there, to) = resolve_forward(state, &root.committee, &to).await?;
            state
                .require_committee_access(person, &there, caller)
                .await?;
            state
                .check_cross_committee_privacy(&root.committee, &there)
                .await?;
            forward(state, &root, command.id, from, (there, to), auth, note).await?
        }
        ThreadOperation::Authorize { .. } | ThreadOperation::ConfirmAuthorization { .. } => {
            let auth = auth.ok_or_else(|| ApiFailure::forbidden("execution authority required"))?;
            let local = caller.is_none_or(|c| c == &root.committee);
            decide_execution(state, &roster, &root, from, auth, operation, human && local).await?
        }
        ThreadOperation::Delegate { worker, body } => {
            if body.trim().is_empty() {
                return Err(ApiFailure::bad_request("empty child request"));
            }
            let history = state.hub.thread(&root.committee, root.seq).await?;
            let mandate = crate::engine::delegation::Mandate::read(&history)
                .ok_or_else(|| ApiFailure::forbidden(crate::engine::delegation::LAPSED))?;
            // Admit a request under the parent. Only the serialized
            // writer can decide whether this worker may use a slot.
            let authority = mandate.authority(None);
            if from != Address::senator(mandate.chair)
                || &worker == mandate.chair
                || roster.owner_of(&worker) != Some(&mandate.owner)
                || !authority.holds(&roster, &person.0)
                || !mandate.active(&history, &roster)
                || !is_current_chair(state, &root.committee, &from).await?
            {
                return Err(ApiFailure::forbidden(crate::engine::delegation::LAPSED));
            }
            crate::engine::auth::rely(authority);
            state
                .hub
                .append(
                    NewEvent::new(root.committee.clone(), Kind::Request, from, body)
                        .with_id(command.id)
                        .to(Address::senator(&worker))
                        .with_meta(meta::DELEGATION_PENDING, serde_json::json!(root.seq)),
                )
                .await?
        }
        ThreadOperation::RevokeDelegation => {
            let history = state.hub.thread(&root.committee, root.seq).await?;
            let mandate = crate::engine::delegation::Mandate::read(&history)
                .filter(|m| human && m.owner == person.0)
                .ok_or_else(|| ApiFailure::forbidden("only the grantor may revoke delegation"))?;
            let id = command.id;
            let event = NewEvent::new(
                root.committee.clone(),
                Kind::Note,
                from,
                "Delegation revoked.",
            )
            .in_thread(root.seq)
            .with_id(id)
            .with_meta(
                meta::DELEGATION_REVOKED,
                serde_json::json!(mandate.grant.id),
            );
            state.hub.append(event).await?
        }
        ThreadOperation::ReplyTo { to, body } => {
            if body.trim().is_empty() {
                return Err(ApiFailure::bad_request("reply body is empty"));
            }
            let (there, to) = resolve(state, &root.committee, &to).await?;
            if there != root.committee {
                return Err(ApiFailure::bad_request("a reply stays in its committee"));
            }
            let kind = if human { Kind::Note } else { Kind::Answer };
            let event = NewEvent::new(root.committee.clone(), kind, from, body)
                .in_thread(root.seq)
                .with_id(command.id)
                .to(to);
            super::routing::append_routed(state, &roster, super::Sender::Senator, event).await?
        }
        ThreadOperation::Assign { to } => {
            require_thread_editor(state, &roster, &root, &from, human).await?;
            let (there, to) = resolve(state, &root.committee, &to).await?;
            if there != root.committee || to.as_senator().is_none() {
                return Err(ApiFailure::bad_request(
                    "assign to a senator on this committee",
                ));
            }
            let mut status = StatusPayload::new(StatusState::Processing);
            status.next_owner = Some(to.clone());
            state
                .hub
                .append(
                    status_event(&root, from, command.id, &status)
                        .with_meta(meta::THREAD_ASSIGNEE, serde_json::json!(to))
                        .to(to),
                )
                .await?
        }
        ThreadOperation::Close {
            hold,
            decision,
            reason,
        } => {
            // A plain close (no hold, no decision) is also the committee's
            // current chair's to make: it inherits what a former chair left
            // open. The envelope already rules out a proxy or a source.
            let chair = !hold
                && decision.is_none()
                && is_current_chair(state, &root.committee, &from).await?;
            if !chair {
                require_thread_editor(state, &roster, &root, &from, human).await?;
            } else if root.is_hosted_approval(&roster.people()) {
                return Err(ApiFailure::forbidden(
                    "use the hosted approval workflow for this thread",
                ));
            }
            let mut status = StatusPayload::new(if hold {
                StatusState::Suspended
            } else {
                StatusState::Archived
            });
            status.reason = reason;
            let decision_id = derived_id(&root, "thread-close-decision", &command.id);
            let status = status_event(&root, from.clone(), command.id, &status);
            // A legacy close has no separate command fingerprint. Check
            // both parts before allowing a retry to record a new decision.
            let prior = state.hub.get_by_id(&root.committee, &status.id).await?;
            let decided = state
                .hub
                .get_by_id(&root.committee, &decision_id)
                .await?
                .is_some();
            if (decided && decision.is_none())
                || prior.is_some_and(|stored| {
                    !AppendReceipt::matches(status.clone(), &stored)
                        || decided != decision.is_some()
                })
            {
                return Err(ApiFailure::conflict(
                    crate::engine::actors::committee::APPEND_CONFLICT,
                ));
            }
            if let Some(summary) = decision {
                if !human {
                    return Err(ApiFailure::forbidden("only people record decisions"));
                }
                if summary.trim().is_empty() {
                    return Err(ApiFailure::bad_request("decision summary is empty"));
                }
                let decision = NewEvent::new(
                    root.committee.clone(),
                    Kind::Decision,
                    from.clone(),
                    summary,
                )
                .in_thread(root.seq)
                .with_id(decision_id);
                state.hub.append(decision).await?;
            }
            state.hub.append(status).await?
        }
    };
    Ok(AppendResponse {
        event: result.event,
        duplicate: result.duplicate,
    })
}

async fn require_thread_editor(
    state: &Context,
    roster: &Roster,
    root: &Event,
    from: &Address,
    human: bool,
) -> Result<(), ApiFailure> {
    if root.is_hosted_approval(&roster.people()) {
        return Err(ApiFailure::forbidden(
            "use the hosted approval workflow for this thread",
        ));
    }
    if human || asked_it(root, from) || root.to.contains(from) {
        return Ok(());
    }
    if state
        .hub
        .thread(&root.committee, root.seq)
        .await?
        .iter()
        .rev()
        .find_map(crate::task::mailbox_assignee)
        .as_ref()
        == Some(from)
    {
        return Ok(());
    }
    Err(ApiFailure::forbidden(
        "only a participant or a person can update this thread",
    ))
}

/// A chair's request to itself is the mandate its person authorizes before
/// it delegates. Only that person, in person and locally, decides it: no
/// Desk Secretary proxy or Speaker forward authorizes it. Approval also
/// needs the sender to chair the committee still.
async fn check_mandate_decision(
    state: &Context,
    roster: &Roster,
    person: &Person,
    caller: Option<&CommitteeId>,
    root: &Event,
    operation: &ThreadOperation,
    human: bool,
) -> Result<(), ApiFailure> {
    if !crate::delegation::is_self_request(&root.kind, &root.from, &root.to)
        || !operation.requires_execution_authority()
        || matches!(operation, ThreadOperation::RevokeDelegation)
    {
        return Ok(());
    }
    let owner = root
        .from
        .as_senator()
        .and_then(|chair| roster.owner_of(chair));
    if !matches!(
        operation,
        ThreadOperation::Authorize { .. } | ThreadOperation::ConfirmAuthorization { .. }
    ) || !human
        || caller.is_some_and(|c| c != &root.committee)
        || owner != Some(&person.0)
    {
        return Err(ApiFailure::forbidden(
            "only the chair's own person decides its mandate request",
        ));
    }
    if !matches!(operation, ThreadOperation::Authorize { refuse: true })
        && !is_current_chair(state, &root.committee, &root.from).await?
    {
        return Err(ApiFailure::forbidden(crate::engine::delegation::LAPSED));
    }
    Ok(())
}

fn execution_authority(
    roster: &Roster,
    person: &Person,
    actor: &SenatorName,
    human: bool,
) -> Result<ExecutionAuthPayload, ApiFailure> {
    let (authorized_by, mode) = if human {
        (person.0.clone(), ExecutionAuthMode::Direct)
    } else {
        let owner = roster
            .office()
            .and_then(|office| office.desk_owner().cloned())
            .filter(|owner| {
                roster
                    .principal(owner.name())
                    .is_some_and(|p| p.kind.is_person())
            })
            .filter(|_| roster.is_active_execution_proxy(actor, chrono::Utc::now()));
        let owner = owner.ok_or_else(|| {
            ApiFailure::forbidden(
                "execution authority requires a person or an active Desk Secretary proxy",
            )
        })?;
        (
            owner.name().clone(),
            ExecutionAuthMode::SecretaryProxy {
                secretary: actor.clone(),
            },
        )
    };
    Ok(ExecutionAuthPayload {
        authorized_by,
        mode,
        note: None,
        target_event_id: None,
    })
}

/// Recheck proxy authority after routing and thread reads, before writing.
fn require_current_proxy(state: &Context, auth: &ExecutionAuthPayload) -> Result<(), ApiFailure> {
    let ExecutionAuthMode::SecretaryProxy { secretary } = &auth.mode else {
        return Ok(());
    };
    let roster = state.hub.roster_now();
    let owner = roster
        .office()
        .and_then(|office| office.desk_owner().cloned());
    if owner
        .as_ref()
        .is_some_and(|owner| owner.name() == &auth.authorized_by)
        && roster.is_active_execution_proxy(secretary, chrono::Utc::now())
    {
        // Approving or refusing, the write stands on this proxy: the writer
        // checks it again after the bearer.
        crate::engine::auth::rely(crate::engine::auth::Grant::Proxy {
            secretary: secretary.clone(),
            authorized_by: auth.authorized_by.clone(),
        });
        return Ok(());
    }
    Err(ApiFailure::forbidden(
        "the Desk Secretary execution proxy is no longer active",
    ))
}

async fn resolve_forward(
    state: &Context,
    from: &CommitteeId,
    target: &Locator,
) -> Result<(CommitteeId, Address), ApiFailure> {
    match state.hub.resolve(target, Some(from)).await? {
        Resolved::Unknown { .. } if target.is_here() && target.address().as_senator().is_some() => {
            let name = target
                .address()
                .as_senator()
                .ok_or_else(|| ApiFailure::bad_request("name a destination"))?;
            let committee: CommitteeId = name
                .as_str()
                .parse()
                .map_err(|_| ApiFailure::bad_request("name a destination committee or seat"))?;
            resolve(state, from, &Locator::on(committee, Address::Chair)).await
        }
        result => resolved_seat(state, target, result).await,
    }
}

async fn resolve(
    state: &Context,
    from: &CommitteeId,
    target: &Locator,
) -> Result<(CommitteeId, Address), ApiFailure> {
    let result = state.hub.resolve(target, Some(from)).await?;
    resolved_seat(state, target, result).await
}

async fn resolved_seat(
    state: &Context,
    target: &Locator,
    result: Resolved,
) -> Result<(CommitteeId, Address), ApiFailure> {
    match result {
        Resolved::Here {
            committee,
            address: Address::Chair,
            ..
        } => {
            let chair = state.hub.chair(&committee).await?.chair.ok_or_else(|| {
                ApiFailure::bad_request(format!(
                    "{committee} has no chair; name a destination seat"
                ))
            })?;
            Ok((committee, Address::senator(&chair)))
        }
        Resolved::Here {
            committee, address, ..
        } if matches!(address, Address::Senator(_) | Address::Speaker) => Ok((committee, address)),
        Resolved::Ambiguous { candidates } => Err(ApiFailure::ambiguous_name(
            format!("{} names several seats", target.in_text()),
            candidates,
        )),
        Resolved::Unknown { reason } => Err(ApiFailure::bad_request(reason)),
        _ => Err(ApiFailure::bad_request(format!(
            "{} does not resolve to one seat in this Senate",
            target.in_text()
        ))),
    }
}

fn derived_id(root: &Event, purpose: &str, key: &EventId) -> EventId {
    EventId::derived(
        root.ts.timestamp_millis().cast_unsigned(),
        &format!("{purpose}:{}:{key}", root.id),
    )
}

async fn forward(
    state: &Context,
    root: &Event,
    id: EventId,
    from: Address,
    (committee, to): (CommitteeId, Address),
    auth: Option<ExecutionAuthPayload>,
    note: Option<String>,
) -> Result<Appended, ApiFailure> {
    if auth.is_some() && to.as_senator().is_none() {
        return Err(ApiFailure::bad_request(
            "authorize execution for one named senator",
        ));
    }
    let path = state.hub.senate_path();
    let origin = Origin {
        locator: Locator::at(path.clone(), root.committee.clone(), root.from.clone()),
        thread: root.seq,
    };
    let summary: String = crate::task::summarize_line(&root.body)
        .chars()
        .filter(|ch| !ch.is_control())
        .collect();
    let mut body = format!(
        "Forwarded from {} #{}\n\n{summary}",
        root.committee, root.seq
    );
    let note = note
        .as_deref()
        .map(str::trim)
        .filter(|note| !note.is_empty());
    if let Some(note) = note {
        body.push_str("\n\n");
        body.push_str(note);
    }
    let kind = if auth.is_some() {
        Kind::Request
    } else {
        Kind::Question
    };
    let mut event = NewEvent::new(committee, kind, from.clone(), body)
        .with_id(id)
        .to(to.clone())
        .with_meta(meta::ORIGIN, origin.value())
        .with_meta(meta::THREAD_FORWARD, serde_json::Value::Bool(true));
    let auth = auth.map(|mut auth| {
        auth.note = note.map(str::to_owned);
        auth
    });
    if let Some(auth) = &auth {
        event = event.with_meta(meta::EXECUTION_AUTH, auth.value());
    }
    let receipt_id = derived_id(root, "thread-forward-receipt", &event.id);
    // Older forwards used the command ID only at the destination. If the
    // source already has a receipt, a retry must not create a second root
    // elsewhere before discovering that the receipt belongs to another send.
    if state
        .hub
        .get_by_id(&root.committee, &receipt_id)
        .await?
        .is_some()
        && state
            .hub
            .get_by_id(&event.committee, &event.id)
            .await?
            .is_none()
    {
        return Err(ApiFailure::conflict(
            crate::engine::actors::committee::APPEND_CONFLICT,
        ));
    }
    let expected = event.clone();
    if let Some(auth) = &auth {
        require_current_proxy(state, auth)?;
    }
    let delivered = state.hub.append(event).await?;
    let stored = &delivered.event;
    if stored.thread.is_some()
        || stored.from != expected.from
        || stored.to != expected.to
        || stored.kind != expected.kind
        || stored.body != expected.body
        || Origin::of(stored).as_ref() != Some(&origin)
        || stored.meta.get(meta::THREAD_FORWARD) != Some(&serde_json::Value::Bool(true))
        || ExecutionAuthPayload::of(stored) != auth
    {
        return Err(ApiFailure::conflict(
            "forward id already names a different event",
        ));
    }

    let destination = Locator::at(path, stored.committee.clone(), to);
    let mut receipt = NewEvent::new(
        root.committee.clone(),
        Kind::Note,
        from.clone(),
        format!("Forwarded to {} #{}.", destination.in_text(), stored.seq),
    )
    .with_id(receipt_id)
    .in_thread(root.seq)
    .with_meta(
        meta::FORWARDED_TO,
        serde_json::json!(destination.to_string()),
    );
    if root.from.as_senator().is_some() && root.from != from {
        receipt.to.push(root.from.clone());
    }
    let audit = state.hub.append(receipt.clone()).await.map_err(|error| {
        ApiFailure::conflict(format!(
            "Delivered to {destination} #{}, but the receipt could not be written: {error}",
            stored.seq
        ))
    })?;
    if audit.event.thread != receipt.thread
        || audit.event.kind != receipt.kind
        || audit.event.from != receipt.from
        || audit.event.body != receipt.body
        || audit.event.meta.get(meta::FORWARDED_TO) != receipt.meta.get(meta::FORWARDED_TO)
    {
        return Err(ApiFailure::conflict(format!(
            "Delivered to {destination} #{}, but the receipt id already names another event",
            stored.seq
        )));
    }
    Ok(delivered)
}

async fn decide_execution(
    state: &Context,
    roster: &Roster,
    root: &Event,
    from: Address,
    mut auth: ExecutionAuthPayload,
    operation: ThreadOperation,
    local_person: bool,
) -> Result<Appended, ApiFailure> {
    let refuse = matches!(operation, ThreadOperation::Authorize { refuse: true });
    let confirmation = if let ThreadOperation::ConfirmAuthorization { preview } = operation {
        if !local_person || preview.root_id != root.id {
            return Err(ApiFailure::forbidden(
                "authorization preview no longer matches",
            ));
        }
        Some(preview)
    } else {
        None
    };

    let pending = root.kind == Kind::Request
        || (root.kind == Kind::Question && root.meta.contains_key(meta::THREAD_FORWARD));
    if !pending
        || root.is_hosted_approval(&roster.people())
        || root.to.len() != 1
        || root.to[0].as_senator().is_none()
    {
        return Err(ApiFailure::bad_request(
            "execution decisions require a request or forward to one named senator",
        ));
    }
    if ExecutionAuthPayload::of(root).is_some() {
        return Err(ApiFailure::conflict(
            "the request already carries execution authorization",
        ));
    }
    let id = EventId::new();
    let history = state.hub.thread(&root.committee, root.seq).await?;
    let prior = history.iter().find(|event| {
        ExecutionAuthPayload::grant_of(event).is_some()
            || event.meta.contains_key(meta::EXECUTION_REFUSED)
    });
    if let Some(prior) = prior {
        if !matches_decision(prior, root, refuse) {
            return Err(ApiFailure::conflict(
                "the request already has a different execution decision",
            ));
        }
        // A summoned secretary signs as Speaker with ACTED_BY. The writer
        // compares the issuer and full command after that transformation
        // and the current grant checks, including on retries.
    } else if history
        .iter()
        .filter(|event| crate::task::mailbox_assignee(event).is_none())
        .filter_map(StatusPayload::of)
        .next_back()
        .is_some_and(|status| status.state == StatusState::Archived)
    {
        return Err(ApiFailure::conflict("the thread is closed"));
    }
    let mut event = NewEvent::new(
        root.committee.clone(),
        Kind::Note,
        from,
        if refuse {
            "Execution authorization refused."
        } else {
            "Execution authorized for this request."
        },
    )
    .with_id(prior.map_or(id, |p| p.id.clone()))
    .in_thread(root.seq)
    .with_to(root.to.clone());
    if refuse {
        event = event.with_meta(meta::EXECUTION_REFUSED, serde_json::json!(root.id));
    } else {
        auth.target_event_id = Some(root.id.clone());
        event = event.with_meta(meta::EXECUTION_AUTH, auth.value());
    }
    if let Some(prior) = prior {
        // Even a caller who cannot issue a new budget must replay the
        // original stamp (or its absence). The writer checks the issuer.
        if let Some(budget) = prior.meta.get(meta::DELEGATION_BUDGET) {
            event = event.with_meta(meta::DELEGATION_BUDGET, budget.clone());
        }
    } else if !refuse && local_person && auth.mode == ExecutionAuthMode::Direct {
        let offered = crate::engine::delegation::offered_budget(
            &state.hub,
            root,
            roster,
            &auth.authorized_by,
        )
        .await?;
        let budget = if let Some(preview) = confirmation {
            match (offered, preview.budget) {
                (Some(max), Some(shown))
                    if max.limit == shown.limit
                        && shown.expires_at <= max.expires_at
                        && shown.expires_at > chrono::Utc::now() =>
                {
                    Some(shown)
                }
                (None, None) => None,
                _ => {
                    return Err(ApiFailure::conflict(
                        "delegation terms changed, confirm again",
                    ));
                }
            }
        } else {
            offered
        };
        if let Some(budget) = budget {
            let chair = root.to[0]
                .as_senator()
                .ok_or_else(|| ApiFailure::bad_request("name a chair"))?;
            crate::engine::auth::rely(crate::engine::auth::Grant::Delegation {
                chair: chair.clone(),
                owner: auth.authorized_by.clone(),
                worker: None,
                expires_at: budget.expires_at,
            });
            event = event.with_meta(meta::DELEGATION_BUDGET, serde_json::json!(budget));
        }
    }
    require_current_proxy(state, &auth)?;
    let result = state.hub.append(event).await?;
    if !matches_decision(&result.event, root, refuse) {
        return Err(ApiFailure::conflict(
            "the request already has a different execution decision",
        ));
    }
    Ok(result)
}

fn matches_decision(event: &Event, root: &Event, refuse: bool) -> bool {
    if event.thread != Some(root.seq) {
        return false;
    }
    if refuse {
        return event.meta.get(meta::EXECUTION_REFUSED) == Some(&serde_json::json!(root.id));
    }
    ExecutionAuthPayload::grant_of(event)
        .is_some_and(|auth| auth.target_event_id.as_ref() == Some(&root.id))
}

fn status_event(root: &Event, from: Address, id: EventId, status: &StatusPayload) -> NewEvent {
    NewEvent::new(root.committee.clone(), Kind::Status, from, "")
        .in_thread(root.seq)
        .with_id(id)
        .with_meta(meta::STATUS, status.value())
}
