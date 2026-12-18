//! Common names for addressing a committee and constructing events.
//!
//! ```
//! use sins::prelude::*;
//!
//! let committee: CommitteeId = "ios".parse()?;
//! let sender: SenatorName = "alice".parse()?;
//! let message = NewEvent::new(committee, Kind::Chat, Address::Senator(sender), "Ready");
//! assert_eq!(message.body, "Ready");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! With the `log` feature the prelude also brings the `LogStore`
//! trait into scope. Choose a backend explicitly from `sins::storage`.
pub use crate::{
    Address, CommitteeId, Event, EventId, Kind, NewEvent, SenateId, SenatePath, SenatorName, Seq,
};

#[cfg(any(feature = "memory", feature = "log"))]
pub use crate::storage::LogStore;

#[cfg(feature = "memory")]
pub use crate::engine::{Credentials, Embedded, EmbeddedClient};

#[cfg(feature = "memory")]
pub use crate::{
    Admin, Administration, BudgetSchedule, BudgetWindow, Charter, Client, DelegatedWork, Kernel,
    MandateRegistry, Observer, Organization, RegisteredMandate, Senate, ServiceExecutionPolicy,
    ServiceWork, TaskWork, procedure,
};
