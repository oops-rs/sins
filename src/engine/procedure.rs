//! Typed procedures over the authenticated client and trusted transport paths.
//! A request is an append with a stable ID, not a second writer.
//!
//! Supply credentials on every call. Operations use the same engine rules
//! as the transport handlers. A request receipt records a task, while an
//! execution permit is checked separately and can expire or be withdrawn.
//!
//! ```no_run
//! use sins::{Client, engine::{Credentials, ApiFailure}, procedure::*};
//! async fn board(client: &Client, who: &Credentials) -> Result<(), ApiFailure> {
//!     let me = client.invoke(who, WhoAmI).await?;
//!     for id in me.committees {
//!         let page = client.invoke(who, ReadThreads(id, Default::default())).await?;
//!         println!("{} threads", page.threads.len());
//!     }
//!     Ok(())
//! }
//! ```
//!
//! Use [SendHeartbeat] or an agent subscription to establish participation.
//! Writing a note alone is not evidence that an agent has joined.
//! [PreviewDelegation] reports the offered terms. [TaskCommand] submits a
//! decision or assignment and [ReadDelegation] checks a recorded permit.
use super::ops;
use super::{ApiFailure, Client, Credentials, Subscription};
use crate::api::{AppendResponse, EventsPage, EventsQuery, StreamQuery};
use crate::{Address, CommitteeId, EventId, Kind, NewEvent};
use futures::{Stream, StreamExt, stream};
use std::num::NonZeroUsize;

mod sealed {
    use super::*;
    pub trait Run<T>: Sized {
        fn run<'a>(
            self,
            ctx: &'a ops::Context,
            p: &'a ops::Person,
            caller: Option<&'a CommitteeId>,
        ) -> impl Future<Output = Result<T, ApiFailure>> + Send + 'a;
    }
}
use sealed::Run;

/// Whether invoking the operation may commit a change. A write can still
/// commit after cancellation, even if its caller received no response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Read,
    Write,
}

/// Stable contract metadata. The host chooses which profiles to expose
/// and the kernel still checks authority for each call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Descriptor {
    pub profile: &'static str,
    pub method: &'static str,
    pub effect: Effect,
}

/// A closed set of calls. Only the engine supplies an admitted identity.
pub trait Procedure: Run<Self::Output> + Send + 'static {
    type Output: Send;

    /// Only explicitly described procedures participate in a profile.
    /// A descriptor alone neither registers a handler nor grants access.
    const DESCRIPTOR: Option<Descriptor> = None;
}

// Define an optional contract and the conversion to the existing authenticated handler. Return
// its future directly to avoid nesting large write futures on the stack.
macro_rules! procedure {
    ($name:ident => $out:ty,
        $(profile = $profile:expr, method = $method:literal, effect = $effect:ident,)?
        |$input:ident,$ctx:ident,$person:ident,$caller:ident| $body:expr $(,)?
    ) => {
        impl $crate::engine::procedure::Procedure for $name {
            type Output = $out;
            $(
                const DESCRIPTOR: Option<$crate::engine::procedure::Descriptor> =
                    Some($crate::engine::procedure::Descriptor {
                        profile: $profile,
                        method: $method,
                        effect: $crate::engine::procedure::Effect::$effect,
                    });
            )?
        }
        impl $crate::engine::procedure::Run<$out> for $name {
            fn run<'a>(
                self,
                $ctx: &'a $crate::engine::ops::Context,
                $person: &'a $crate::engine::ops::Person,
                $caller: Option<&'a $crate::CommitteeId>,
            ) -> impl Future<Output = Result<$out, $crate::engine::ApiFailure>> + Send + 'a {
                let $input = self;
                $body
            }
        }
    };
}

mod autonomous;
mod execution;
mod governance;
mod identity;
mod memory;
mod seats;
mod task_ref;
mod tasks;
pub use autonomous::*;
pub use execution::*;
pub use governance::*;
pub use identity::*;
pub use memory::*;
pub use seats::*;
pub use task_ref::*;
pub use tasks::*;

pub struct ReadEvents(pub CommitteeId, pub EventsQuery);
pub struct AppendEvent(pub NewEvent);
pub struct Subscribe(pub CommitteeId, pub StreamQuery, pub bool);
/// A single addressee. Use the same event id on retry. Success records a
/// request, without promising execution, delivery or a worker's answer.
#[derive(Clone)]
pub struct RequestTask {
    pub id: EventId,
    pub committee: CommitteeId,
    pub from: Address,
    pub to: Address,
    pub body: String,
}
impl From<RequestTask> for NewEvent {
    fn from(task: RequestTask) -> Self {
        let mut event =
            NewEvent::new(task.committee, Kind::Request, task.from, task.body).to(task.to);
        event.id = task.id;
        event
    }
}

// The transport can supply a separate path and deferred parse errors. Keep
// them intact until the engine has checked access, including on reconnect.
pub(super) mod adapter {
    use super::*;
    #[cfg(feature = "host")]
    pub use ops::Subscribe;
    pub struct Page(pub CommitteeId, pub Result<EventsQuery, ApiFailure>);
    pub struct Write(pub CommitteeId, pub NewEvent);
    pub struct Open(pub CommitteeId, pub ops::Subscribe);

    procedure!(Page => EventsPage, |input, ctx, p, caller|
        ops::events(ctx, p, caller, input.0, input.1)
    );
    procedure!(Write => AppendResponse, |input, ctx, p, caller|
        ops::append(ctx, p, caller, input.0, input.1)
    );
    procedure!(Open => Subscription, |input, ctx, p, caller| async move {
        let feed = ops::subscribe(ctx, p, caller, input.0, input.1).await?;
        Ok(Subscription::new(feed, ctx.stopped.clone()))
    });

    /// Invoke with the original, request-scoped principal. The engine checks
    /// it against this context and its writer rechecks queued mutations.
    pub fn invoke<'a, P: Procedure>(
        ctx: &'a ops::Context,
        person: &'a ops::Person,
        caller: Option<&'a CommitteeId>,
        input: P,
    ) -> impl Future<Output = Result<P::Output, ApiFailure>> + Send + 'a {
        input.run(ctx, person, caller)
    }
}

procedure!(ReadEvents => EventsPage, |input, ctx, p, caller|
    adapter::Page(input.0, Ok(input.1)).run(ctx, p, caller)
);
procedure!(AppendEvent => AppendResponse, |input, ctx, p, caller|
    adapter::Write(input.0.committee.clone(), input.0).run(ctx, p, caller)
);
procedure!(RequestTask => AppendResponse, |input, ctx, p, caller|
    AppendEvent(input.into()).run(ctx, p, caller)
);
procedure!(Subscribe => Subscription, |input, ctx, p, caller|
    adapter::Open(input.0, ops::Subscribe {
        params: Ok(input.1),
        last_event_id: Ok(None),
        watch_conferences: input.2,
    }).run(ctx, p, caller)
);

/// Index is zero-based within this submission, never a durable event id.
pub struct Completion<T> {
    pub index: usize,
    pub result: Result<T, ApiFailure>,
}
impl Client {
    /// Pull-driven, bounded, homogeneous operations in completion order.
    /// No work before polling. Drop stops polling and discards pending inputs.
    /// Dispatched writes may still commit. No ordering or atomicity across calls.
    /// For streams the completion is opening, not consuming, the subscription.
    pub fn submit<'a, O: Procedure + 'a>(
        &'a self,
        who: &'a Credentials,
        ops: impl IntoIterator<Item = O> + 'a,
        width: NonZeroUsize,
    ) -> impl Stream<Item = Completion<O::Output>> + 'a {
        stream::iter(ops.into_iter().enumerate())
            .map(move |(index, op)| async move {
                Completion {
                    index,
                    result: self.invoke(who, op).await,
                }
            })
            .buffer_unordered(width.get())
    }
}

#[cfg(feature = "rpc")]
pub mod rpc;
