//! Privileged transport host. For trusted server adapters only.
//! Ordinary callers use EmbeddedClient and never receive this host's state.
pub use super::hub::orders::OrderError;
/// Procedures shared with the embedded client, taking a request-scoped identity.
pub mod procedure {
    pub use super::super::procedure::adapter::{Open, Page, Subscribe, Write, invoke};
}
/// Transport operations. All Principal-bearing calls use request-scoped identities.
pub mod ops {
    pub use super::super::ops::{
        Context, Frame, Person, authorize_simulation, committee_id, committee_seat, common,
        conference, decisions, discovery, identify, mandates, me, memory, orders, roles,
        secretary_work, threads, worker,
    };
}

use super::{ApiFailure, ServerError, hub::ServerHub, server::Core};
use tokio::sync::watch;
pub mod auth {
    pub use super::super::auth::{bearer_token, request};
}
use crate::Name;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
};

/// A host-local identity is valid only for its own running engine.
/// The owner of a managed seat does not receive local administrator privileges.
#[derive(Clone)]
pub struct LocalIdentity {
    issuer: Weak<ServerHub>,
    name: Name,
    machine: bool,
}
impl LocalIdentity {
    pub fn identify(&self, ctx: &ops::Context) -> Result<ops::Person, super::ApiFailure> {
        if !Weak::ptr_eq(&self.issuer, &Arc::downgrade(&ctx.hub)) {
            return Err(super::ApiFailure::unauthorized());
        }
        ctx.running()?;
        Ok(ops::Person::local(self.name.clone(), self.machine, ctx))
    }
}

/// All resources used by a request belong to the engine that issued its context.
pub(super) struct Services {
    pub(super) orders: Arc<super::hub::orders::OrderEngine>,
    pub(super) triggers: Arc<super::hub::triggers::Triggers>,
    pub(super) workers: Option<ops::worker::Book>,
}

impl ops::Context {
    pub(super) fn resources(&self) -> Result<&Services, ApiFailure> {
        self.running()?;
        self.services.as_deref().ok_or_else(ApiFailure::stopped)
    }
    pub fn has_hooks(&self) -> bool {
        self.resources().is_ok_and(|s| s.triggers.has_hooks())
    }
    pub async fn webhook(
        &self,
        name: &str,
        fields: &[(&str, &[u8])],
        body: &[u8],
    ) -> Result<serde_json::Value, ApiFailure> {
        self.resources()?.triggers.receive(name, fields, body).await
    }
    pub async fn manage_trigger(
        &self,
        command: crate::trigger::Admin,
        person: &ops::Person,
    ) -> Result<serde_json::Value, ApiFailure> {
        person.check(self)?;
        self.resources()?.triggers.manage(command, person).await
    }
    pub async fn intake(
        &self,
        token: &str,
        committee: &crate::CommitteeId,
        name: &Name,
        payload: crate::api::OrderIntakePayload,
    ) -> Result<(bool, crate::api::OrderIntakeReceipt), OrderError> {
        let services = self.resources().map_err(|_| OrderError::Unauthorized)?;
        services
            .orders
            .intake(token, committee, name, payload)
            .await
    }
}

/// The transport owns the stop signal and drain future. Only SINS controls
/// writer shutdown and releasing the database lease.
pub struct Runtime {
    core: Core,
    stopped: watch::Sender<bool>,
}
impl Drop for Runtime {
    fn drop(&mut self) {
        self.stopped.send_replace(true);
    }
}
impl Runtime {
    pub fn writers(&self) -> Vec<String> {
        self.core
            .supervisor
            .get_children()
            .iter()
            .map(|c| format!("{:?}", c.get_id()))
            .collect()
    }
    pub fn tree_stopped(&self) -> impl Future<Output = ()> + Send + 'static {
        let tree = self.core.supervisor.clone();
        async move {
            let _ = tree.wait(None).await;
        }
    }
    pub async fn tick_standing_orders(&self, now: chrono::DateTime<chrono::Utc>) {
        self.core.tick_standing_orders(now).await
    }
    /// Write now what every adjourned conference and dissolved joint mandate
    /// still owes to committee logs. The server does this by itself at start,
    /// after each such end, and every 15 s while a write's result is unknown.
    pub async fn settle_closings(&self) {
        self.core.settle_closings().await
    }
    pub async fn shutdown(self) -> Result<(), ServerError> {
        self.shutdown_with(|| {}, async { Ok(()) }).await
    }
    pub async fn shutdown_with(
        mut self,
        stop: impl FnOnce(),
        drain: impl Future<Output = Result<(), ServerError>>,
    ) -> Result<(), ServerError> {
        self.stopped.send_replace(true);
        self.core.stop_schedules().await;
        stop();
        self.core.stop_tree().await?;
        drain.await?;
        self.core.release().await
    }
}

pub struct Hosted<E, T> {
    pub runtime: Runtime,
    pub observer: Observation,
    pub requests: ops::Context,
    pub local: Option<LocalIdentity>,
    pub managed: BTreeMap<Name, LocalIdentity>,
    pub health: crate::managed::Health,
    pub epoch: E,
    pub bound: T,
}
/// Establish trusted identities at assembly. No bearer can request one later.
pub async fn launch<E, T>(
    builder: super::ServerBuilder,
    local: Option<Name>,
    managed: BTreeSet<Name>,
    check_epoch: impl FnOnce(&str) -> Result<E, super::ServerError>,
    bind: impl Future<Output = Result<T, super::ServerError>>,
) -> Result<Hosted<E, T>, super::ServerError> {
    let runtime = builder.launch(local.is_some(), check_epoch, bind).await?;
    let grant = |name, machine| LocalIdentity {
        issuer: Arc::downgrade(&runtime.ops.hub),
        name,
        machine,
    };
    let local = local.map(|name| grant(name, true));
    let managed = managed
        .into_iter()
        .map(|name| (name.clone(), grant(name, false)))
        .collect();
    let mut requests = runtime.ops;
    let (stopped, receiver) = watch::channel(false);
    requests.stopped = Some(receiver);
    requests.services = Some(Arc::new(Services {
        orders: runtime.core.orders.clone(),
        triggers: runtime.triggers,
        workers: local
            .as_ref()
            .map(|_| ops::worker::Book::new(runtime.store)),
    }));
    Ok(Hosted {
        observer: Observation::new(&requests.hub, stopped.subscribe()),
        runtime: Runtime {
            core: runtime.core,
            stopped,
        },
        health: requests.managed.clone(),
        local,
        managed,
        requests,
        epoch: runtime.epoch,
        bound: runtime.bound,
    })
}

/// Start a private host without a listener, preserving machine rejection semantics.
pub async fn start_embedded(
    builder: super::ServerBuilder,
    machine: bool,
) -> Result<super::Embedded, super::ServerError> {
    let launched = builder
        .launch(machine, |_| Ok(()), async { Ok(()) })
        .await?;
    Ok(super::Embedded::new(launched.core, launched.ops))
}

pub use super::hub::{BROADCAST_CAPACITY, NewIntelligentTask, STREAM_BUFFER};
pub use super::observation::{Observation, Reader};
