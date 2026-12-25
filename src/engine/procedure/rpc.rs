//! Optional, transport-free task exchange. See the S6 compatibility guide.
//!
//! Each invocation requires a host-authenticated peer and a locally configured
//! service Speaker. A host must select a current route from trusted state.
//! Never construct it or the credentials from untrusted JSON.
mod json;
mod profile;
mod sender;
pub use profile::{Discovery, Negotiated, Offer, SESSION_EXCHANGE, TASK_EXCHANGE};
pub use sender::{Intent, Ticket};

use super::{
    ApiFailure, Client, Credentials, GetTask, Procedure, RequestTask, ResolveTask, Run, SubmitTask,
    TaskRef, ops,
};
use crate::{Address, CommitteeId, EventId, PrincipalKind, SenatorName, storage::ReceiptSupport};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) const MAX_BYTES: usize = 256 * 1024;

pub(crate) fn exchange_profile(support: ReceiptSupport) -> Option<&'static str> {
    match support {
        ReceiptSupport::Durable => Some(TASK_EXCHANGE),
        ReceiptSupport::Session => Some(SESSION_EXCHANGE),
        ReceiptSupport::Unsupported => None,
    }
}

/// A single explicit export. Use a stable peer ID across reconnects and token
/// rotation. The committee and target are local and never included in replies.
#[derive(Clone, Debug)]
pub struct Route {
    pub peer: String,
    pub destination: String,
    pub committee: CommitteeId,
    pub agent: SenatorName,
}

/// A product decision about an admitted request. Only report a terminal
/// status after persisting that decision. This callback does not execute work.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Accepted,
    InProgress,
    Completed,
    Failed,
    #[serde(other)]
    Unknown,
}
type Projection = Arc<dyn Fn(&TaskRef) -> Status + Send + Sync>;

/// An authenticated, single-peer-per-document JSON-RPC endpoint. Owns
/// neither a listener nor the runtime. Drop the owning Senate to stop it.
#[derive(Clone)]
pub struct Dispatcher {
    client: Client,
    receiver: String,
    status: Projection,
    #[cfg(feature = "federation")]
    pub(crate) permit: Option<std::sync::Arc<crate::federation::Permit>>,
}

impl Dispatcher {
    /// The host assigns a stable identity to this receiver. A change of
    /// identity starts a distinct idempotency namespace.
    pub fn new(client: Client, receiver: impl Into<String>) -> Self {
        Self {
            client,
            receiver: receiver.into(),
            status: Arc::new(|_| Status::Accepted),
            #[cfg(feature = "federation")]
            permit: None,
        }
    }

    /// Supply a read-only, nonblocking projection of host-approved status.
    /// Without this projection only receipt of the request is reported.
    pub fn with_status(mut self, f: impl Fn(&TaskRef) -> Status + Send + Sync + 'static) -> Self {
        self.status = Arc::new(f);
        self
    }

    /// Process one bounded document. Notifications never start work. Each
    /// batch item authenticates independently. None means no response.
    pub async fn dispatch(
        &self,
        credentials: &Credentials,
        route: &Route,
        bytes: &[u8],
    ) -> Option<Vec<u8>> {
        json::dispatch(bytes, |method, params| async move {
            let call = Call {
                endpoint: self.clone(),
                route: route.clone(),
                method,
                params,
            };
            self.client
                .invoke(credentials, call)
                .await
                .map_err(Fault::from)?
        })
        .await
    }
}

#[derive(Debug)]
struct Fault {
    code: i32,
    message: &'static str,
}
const INVALID: Fault = Fault {
    code: -32602,
    message: "Invalid params",
};
const DENIED: Fault = Fault {
    code: -32001,
    message: "Unavailable or not permitted",
};
const CONFLICT: Fault = Fault {
    code: -32002,
    message: "Request conflict",
};
const STALE: Fault = Fault {
    code: -32003,
    message: "Stale epoch",
};
const UNSUPPORTED: Fault = Fault {
    code: -32004,
    message: "Unsupported profile",
};
const UNKNOWN: Fault = Fault {
    code: -32005,
    message: "Indeterminate outcome",
};
impl From<ApiFailure> for Fault {
    fn from(e: ApiFailure) -> Self {
        match e.status() {
            401 | 403 | 404 => DENIED,
            409 => CONFLICT,
            // Includes a 400. Bad parameters are INVALID before they get here.
            // What is left is a store that stops, before or after a commit.
            _ => UNKNOWN,
        }
    }
}
impl From<crate::HubError> for Fault {
    fn from(e: crate::HubError) -> Self {
        ApiFailure::from(e).into()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Resolve {
    profile: String,
    epoch: String,
    request_id: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    profile: String,
    epoch: String,
    ticket: String,
}

#[derive(Serialize, Deserialize)]
struct Binding {
    request_id: String,
    event: EventId,
    route: String,
    intent: String,
}

struct Call {
    endpoint: Dispatcher,
    route: Route,
    method: String,
    params: Value,
}
type Reply = Result<Value, Fault>;

// Keep authentication, request-scoped proof and write-time admission on the
// standard client path. This private operation is never itself exported.
procedure!(Call => Reply, |call,ctx,p,caller| Box::pin(async move {
    let committee = call.route.committee.clone();
    let result = call.run_exchange(ctx,p,caller).await;
    if result.is_ok() {
        crate::engine::auth::admit(&ctx.hub).await?;
        p.check(ctx)?;
        ctx.require_committee_access(p, &committee, caller).await?;
    }
    Ok(result)
}));

fn hash(fields: &[&str]) -> String {
    let mut digest = Sha256::new();
    for field in fields {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field.as_bytes());
    }
    hex::encode(digest.finalize())
}

fn valid(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.trim() == s && !s.chars().any(char::is_control)
}

fn valid_ticket(ticket: &str) -> bool {
    ticket.len() == 64 && ticket.bytes().all(|x| x.is_ascii_hexdigit())
}

fn method<P: Procedure>() -> Option<&'static str> {
    P::DESCRIPTOR.map(|d| d.method)
}

impl Call {
    async fn run_exchange(
        self,
        ctx: &ops::Context,
        p: &ops::Person,
        caller: Option<&CommitteeId>,
    ) -> Reply {
        p.check(ctx)?;
        let r = &self.route;
        if !valid(&self.endpoint.receiver)
            || !valid(&r.peer)
            || !valid(&r.destination)
            || !ctx.permits_dispatch(&p.0, caller, &r.committee, &r.agent)
        {
            return Err(DENIED);
        }
        ops::require_committee(&r.committee)?;
        ctx.require_committee_access(p, &r.committee, caller)
            .await?;
        let roster = ctx.hub.roster_now();
        if !roster
            .principal(&p.0)
            .is_some_and(|x| x.kind == PrincipalKind::Service)
            || !roster
                .named_speaker()
                .is_some_and(|actor| actor.name() == &p.0)
        {
            return Err(DENIED);
        }
        let epoch = ctx.hub.epoch().await?;
        if !self.params.is_object() {
            return Err(INVALID);
        }
        let profile = exchange_profile(ctx.hub.receipt_support());
        #[cfg(feature = "federation")]
        if let Some(permit) = &self.endpoint.permit
            && !permit.allows(&self.method, profile.ok_or(UNSUPPORTED)?)
        {
            return Err(DENIED);
        }
        if self.method == "sins.discover" {
            if self.params != json!({}) {
                return Err(INVALID);
            }
            return Ok(json!(Discovery {
                epoch,
                offers: profile
                    .into_iter()
                    .map(|profile| Offer {
                        profile: profile.into(),
                        role: "receive".into()
                    })
                    .collect()
            }));
        }
        let profile = profile.ok_or(UNSUPPORTED)?;
        let validate = |version: &str, expected: &str| {
            if version != profile {
                Err(UNSUPPORTED)
            } else if expected != epoch {
                Err(STALE)
            } else {
                Ok(())
            }
        };
        let ticket_for =
            |id: &str| hash(&["sins:task:1", &self.endpoint.receiver, &epoch, &r.peer, id]);
        let route = hash(&[
            profile,
            &r.destination,
            r.committee.as_str(),
            r.agent.as_str(),
            p.0.as_str(),
        ]);
        // Keep the ticket key stable, even across an explicitly recovered pin.
        // A new trust lineage cannot adopt or duplicate older work.
        #[cfg(feature = "federation")]
        let route = match &self.endpoint.permit {
            Some(permit) => hash(&[
                "sins:federation-route:1",
                &route,
                &permit.lineage.to_string(),
            ]),
            None => route,
        };
        let name = Some(self.method.as_str());
        let (ticket, submit, missing) = if name == method::<SubmitTask>() {
            let req: Intent = serde_json::from_value(self.params).map_err(|_| INVALID)?;
            validate(&req.profile, &req.epoch)?;
            if !req.valid() {
                return Err(INVALID);
            }
            if req.destination != r.destination {
                return Err(DENIED);
            }
            (ticket_for(&req.request_id), Some(req), Err(UNKNOWN))
        } else if name == method::<ResolveTask>() {
            let req: Resolve = serde_json::from_value(self.params).map_err(|_| INVALID)?;
            validate(&req.profile, &req.epoch)?;
            if !valid(&req.request_id) {
                return Err(INVALID);
            }
            (ticket_for(&req.request_id), None, Ok(Value::Null))
        } else if name == method::<GetTask>() {
            let req: Read = serde_json::from_value(self.params).map_err(|_| INVALID)?;
            validate(&req.profile, &req.epoch)?;
            if !valid_ticket(&req.ticket) {
                return Err(INVALID);
            }
            (req.ticket, None, Err(DENIED))
        } else {
            return Err(Fault {
                code: -32601,
                message: "Method not found",
            });
        };

        let key = format!("append-receipt:rpc:v1:{ticket}");
        let get = || ctx.hub.exchange_binding(&key);
        let mut saved = get().await?;
        let submitted = if let Some(req) = submit {
            let intent = hash(&[&req.text]);
            if saved.is_none() {
                let binding = Binding {
                    request_id: req.request_id.clone(),
                    event: EventId::new(),
                    route: route.clone(),
                    intent: intent.clone(),
                };
                let task = RequestTask {
                    id: binding.event.clone(),
                    committee: r.committee.clone(),
                    from: Address::Speaker,
                    to: Address::senator(&r.agent),
                    body: req.text,
                };
                let result = ops::append_inner(
                    ctx,
                    p,
                    caller,
                    r.committee.clone(),
                    task.into(),
                    Some((key.clone(), json!(binding))),
                    #[cfg(feature = "federation")]
                    self.endpoint.permit.clone(),
                )
                .await;
                // A simultaneous submission may have won, or this one failed
                // after its commit. Recover its ID only after comparing the
                // immutable route and original request.
                saved = get().await?;
                match result {
                    // Nothing is stored: this receiver refused, for example
                    // because the committee is archived.
                    Err(e) if e.status() == 400 && saved.is_none() => return Err(DENIED),
                    Err(e) if !matches!(e.status(), 400 | 409) => return Err(e.into()),
                    _ => {}
                }
            }
            Some((req.request_id, intent))
        } else {
            None
        };
        let Some(saved) = saved else {
            return missing;
        };
        let record: Binding = serde_json::from_value(saved).map_err(|_| UNKNOWN)?;
        if ticket_for(&record.request_id) != ticket {
            return Err(DENIED);
        }
        if let Some((id, intent)) = submitted {
            if record.route != route || id != record.request_id || intent != record.intent {
                return Err(CONFLICT);
            }
        } else if record.route != route {
            return Err(DENIED);
        }
        let reference = ResolveTask {
            epoch: epoch.clone(),
            committee: r.committee.clone(),
            id: record.event,
        }
        .run(ctx, p, caller)
        .await?
        .ok_or(UNKNOWN)?;
        let status = (self.endpoint.status)(&reference);
        Ok(json!(Ticket {
            epoch,
            ticket,
            request_id: record.request_id,
            status
        }))
    }
}
