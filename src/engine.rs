//! Start a listener-free [Senate] with [Senate::charter] and [Charter::convene].
//! Keep the owner in scope while using its clients. [Senate::adjourn] waits
//! for shutdown when deterministic resource release is needed.

// Keep the original actor, hub and registry operations available internally
// while only the transport-independent entry points are exposed.
mod actors;
mod admin;
#[cfg(feature = "assembly")]
pub mod assembly;
pub use admin::{Admin, Administration};
pub use embedded::{Embedded as Kernel, Embedded as Senate, EmbeddedClient as Client};
mod maintenance;
mod mandates;
pub use mandates::{MandateRegistry, RegisteredMandate};
mod observation;
pub use observation::Reader as Observer;
mod auth;
mod authority;
mod budget;
pub use budget::{BudgetSchedule, BudgetWindow};
mod chairs;
mod config;
mod delegation;
pub mod embedded;
mod handoffs;
#[cfg(feature = "host")]
pub mod host;
mod hub;
mod office;
mod ops;
pub(crate) mod personal;
pub mod procedure;
mod registry;
mod rules;
mod sdk;
mod seats;
use hub::server;
pub use sdk::{Charter, Charter as Organization};
mod service;
pub use service::{
    DelegatedWork, ServiceExecutionPolicy, ServiceSpeakerPolicy, ServiceWork, TaskWork,
};
mod views;
mod watchdog;

pub use auth::{Authenticate, StaticTokens, bearer_token};
pub use config::{
    ConfigError, DEFAULT_PRESENCE_GRACE_SECS, DelegationPolicy, SeatPolicyConfig, ServerConfig,
    TokenConfig, WatchdogConfig, redact_url,
};
pub use embedded::{Credentials, Embedded, EmbeddedClient, Subscription};
pub(crate) use hub::ServerHub;
pub use office::{DEFAULT_BUILT_IN_NAME, default_built_in_name};
pub use ops::{ApiFailure, Frame, SeatRemedy};
pub use server::{Server, ServerBuilder, ServerError};
