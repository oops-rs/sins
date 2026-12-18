//! Authenticated identity, directory lookup and presence.
use super::ops;
use crate::{CommitteeId, Name, SenatorName, alias::CommitteeAliases, api};

/// Return the authenticated principal without a second token lookup.
pub struct Identify;
procedure!(Identify => Name, |_input, ctx, p, _caller|
    std::future::ready(p.check(ctx).map(|()| p.0.clone()))
);

pub struct WhoAmI;
procedure!(WhoAmI => api::Me, |_input, ctx, p, caller|
    ops::me(ctx, p, caller)
);

/// Directory visible to the caller. An embedded client has no host-supplied cards.
pub struct ReadDirectory(pub api::DirectoryQuery);
procedure!(ReadDirectory => api::DirectoryReply, |input, ctx, p, caller|
    ops::discovery::directory(
        ctx.clone(), p.for_call(), caller.cloned(), input.0,
        #[cfg(feature = "host")]
        |_| None,
    )
);

pub struct ReadFederationMemory(pub api::FederationMemoryQuery);
procedure!(ReadFederationMemory => api::FederationMemoryReply, |input, ctx, p, caller|
    ops::discovery::memory(ctx.clone(), p.for_call(), caller.cloned(), input.0)
);

pub struct ReadPresence(pub CommitteeId);
procedure!(ReadPresence => api::PresencePage, |input, ctx, p, caller|
    ops::common::read_presence(ctx, p, caller, ops::common::Path::Id(input.0))
);

pub struct SendHeartbeat(pub CommitteeId, pub api::Heartbeat);
procedure!(SendHeartbeat => (), |input, ctx, p, caller|
    ops::common::heartbeat(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);

pub struct ListAliases;
procedure!(ListAliases => api::SenatorAliases, |_input, ctx, p, caller|
    ops::common::list_aliases(ctx.clone(), p.for_call(), caller.cloned())
);

pub struct ListCommitteeAliases;
procedure!(ListCommitteeAliases => CommitteeAliases, |_input, ctx, p, caller|
    ops::common::committee_aliases(ctx.clone(), p.for_call(), caller.cloned())
);

pub struct AssignAlias(pub SenatorName, pub api::SetAlias);
procedure!(AssignAlias => SenatorName, |input, ctx, p, _caller|
    ops::common::set_alias(ctx.clone(), p.for_call(), input.0, Ok(input.1))
);

pub struct DeleteAlias {
    pub primary: SenatorName,
    pub alias: SenatorName,
    pub params: api::RemoveAlias,
}
procedure!(DeleteAlias => (), |input, ctx, p, _caller|
    ops::common::remove_alias(
        ctx.clone(),
        p.for_call(),
        input.primary,
        input.alias,
        Ok(input.params),
    )
);

pub struct ResolveName(pub api::ResolveQuery);
procedure!(ResolveName => api::Resolved, |input, ctx, p, caller|
    ops::common::resolve(ctx.clone(), p.for_call(), caller.cloned(), Ok(input.0))
);
