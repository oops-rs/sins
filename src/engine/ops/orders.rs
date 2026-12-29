use super::require_person;
use super::{ApiFailure, Context, Person, committee_id};

use crate::api::{
    ClaimOrderRunRequest, ClaimOrderRunResponse, CompleteOrderRunRequest, CompleteOrderRunResponse,
    OrderStateChange, OrderTokenAdmin, OrderTokenResponse, OrdersPage, PendingMattersPage,
    PutOrderStateRequest, RunOrderRequest, RunOrderResponse, code,
};
use crate::{
    Address, CommitteeId, EventId, Kind, Name, NewEvent, OrderState, StandingOrderRecord, meta,
};

use crate::engine::hub::orders::OrderError;

impl From<OrderError> for ApiFailure {
    fn from(error: OrderError) -> Self {
        match error {
            OrderError::NotFound(m) => Self::not_found(m),
            OrderError::Conflict(m) => Self::conflict(m),
            OrderError::BadRequest(m) => Self::bad_request(m),
            OrderError::Forbidden(m) => Self::forbidden(m),
            OrderError::Unauthorized => Self::new(
                401u16,
                code::UNAUTHORIZED,
                "missing or unknown order intake token",
            ),
            OrderError::TooMany(m, _) => Self::new(429u16, code::RATE_LIMITED, m),
            OrderError::Hub(e) => e.into(),
        }
    }
}

fn order_path(
    path: Result<(String, String), ApiFailure>,
) -> Result<(CommitteeId, Name), ApiFailure> {
    let (committee, name) = path?;
    Ok((
        committee_id(&committee)?,
        Name::new(name).map_err(|e| ApiFailure::bad_request(e.to_string()))?,
    ))
}

pub async fn list(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<OrdersPage, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let raw = path?;
    let committee = committee_id(&raw)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(orders.page(&committee).await?)
}
pub async fn run(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    body: Result<RunOrderRequest, ApiFailure>,
) -> Result<RunOrderResponse, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name) = order_path(path)?;
    let request = body?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    require_person(&state, &person)?;
    state.decides(&person)?;
    Ok(orders
        .run_now(&committee, &name, &person.0, request.matters)
        .await?)
}
pub async fn put_state(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    body: Result<PutOrderStateRequest, ApiFailure>,
) -> Result<StandingOrderRecord, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name) = order_path(path)?;
    let request = body?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    require_person(&state, &person)?;
    // The others only take away.
    let how = match request.change {
        OrderStateChange::Resume => state.decides(&person)?,
        OrderStateChange::Pause | OrderStateChange::Revoke => state.in_person(&person),
    };
    let _gate = state.hub.governance_lock(&committee).await?;
    if !state.hub.may_enact_rules(&person.0, &committee).await? {
        return Err(ApiFailure::forbidden(format!(
            "{} may not change standing orders on {committee}",
            person.0
        )));
    }
    let current = state
        .hub
        .with_governance(&committee, |g| g.orders().get(&name).cloned())
        .await?
        .ok_or_else(|| ApiFailure::not_found(format!("no standing order {name} on {committee}")))?;
    let next = match (current.spec.state, request.change) {
        (OrderState::Revoked, _) => {
            return Err(ApiFailure::conflict(format!(
                "standing order {name} is revoked; a new proposal enacts it again"
            )));
        }
        (_, OrderStateChange::Pause) => OrderState::Paused,
        (_, OrderStateChange::Resume) => OrderState::Active,
        (_, OrderStateChange::Revoke) => OrderState::Revoked,
    };
    if next == current.spec.state {
        return Ok(current);
    }
    let mut record = current.clone();
    record.spec.state = next;
    record.state_changed_by = Some(person.0.clone());
    let event = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::senior(&person.0),
        format!("Standing order {name}: {next:?}"),
    )
    .in_thread(current.proposal)
    .with_meta(meta::STANDING_ORDER, record.value())
    .decided(how);
    let appended = state.hub.commit_server(event).await?;
    drop(_gate);
    orders.wake();
    StandingOrderRecord::of(&appended.event)
        .ok_or_else(|| ApiFailure::bad_request("the order did not read back"))
}
pub async fn matters(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
) -> Result<PendingMattersPage, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name) = order_path(path)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(orders.matters(&committee, &name).await?)
}
pub async fn dismiss(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String, String), ApiFailure>,
) -> Result<(), ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name, matter) = path?;
    let committee = committee_id(&committee)?;
    let name = Name::new(name).map_err(|e| ApiFailure::bad_request(e.to_string()))?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    require_person(&state, &person)?;
    orders.dismiss(&committee, &name, &matter).await?;
    Ok(())
}
pub async fn tokens(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    body: Result<OrderTokenAdmin, ApiFailure>,
) -> Result<OrderTokenResponse, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name) = order_path(path)?;
    let admin = body?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    require_person(&state, &person)?;
    if let OrderTokenAdmin::Issue { .. } | OrderTokenAdmin::Rotate { .. } = &admin {
        state.decides(&person)?;
    }
    Ok(orders.tokens(&committee, &name, &person.0, admin).await?)
}
pub async fn claim(
    state: Context,
    person: Person,
    body: Result<ClaimOrderRunRequest, ApiFailure>,
) -> Result<ClaimOrderRunResponse, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let request = body?;
    let run = orders.claim(&request.machine, &person.0).await?;
    Ok(ClaimOrderRunResponse { run })
}
pub async fn complete(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String, String), ApiFailure>,
    body: Result<CompleteOrderRunRequest, ApiFailure>,
) -> Result<CompleteOrderRunResponse, ApiFailure> {
    person.check(&state)?;
    let orders = &state.resources()?.orders;
    let (committee, name, run_id) = path?;
    let committee = committee_id(&committee)?;
    let name = Name::new(name).map_err(|e| ApiFailure::bad_request(e.to_string()))?;
    let run_id: EventId = run_id
        .parse()
        .map_err(|_| ApiFailure::bad_request("run_id is not an event id"))?;
    let request = body?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(orders
        .complete(&committee, &name, &run_id, &person.0, request)
        .await?)
}
