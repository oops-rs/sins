//! Committee projections and per-owner positions reuse the ordinary engine checks.
use super::ops;
use crate::api::{
    CheckpointQuery, Cursor, CursorQuery, MemoryQuery, MemoryResults, SearchQuery, SearchResults,
};
use crate::{Brief, CheckpointRecord, CommitteeId, SenatorName};

/// Query folded memory points, including retired points only when requested.
pub struct ReadMemory(pub CommitteeId, pub MemoryQuery);
procedure!(ReadMemory => MemoryResults, |input, ctx, p, caller|
    ops::memory(ctx, p, caller, input.0, Ok(input.1))
);

/// Search log text, newest first.
pub struct SearchEvents(pub CommitteeId, pub SearchQuery);
procedure!(SearchEvents => SearchResults, |input, ctx, p, caller|
    ops::common::search(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);

pub struct ReadBrief(pub CommitteeId);
procedure!(ReadBrief => Brief, |input, ctx, p, caller|
    ops::common::brief(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
    )
);

pub struct LatestCheckpoint(pub CommitteeId, pub CheckpointQuery);
procedure!(LatestCheckpoint => CheckpointRecord, |input, ctx, p, caller|
    ops::common::latest_checkpoint(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);

/// Set query.peek to inspect a cursor without taking a seat.
pub struct GetCursor {
    pub committee: CommitteeId,
    pub name: String,
    pub query: CursorQuery,
}
procedure!(GetCursor => Cursor, |input, ctx, p, caller|
    ops::common::get_cursor(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok((input.committee.to_string(), input.name)),
        Ok(input.query),
    )
);

/// Store a cursor as the caller or an agent the caller runs.
pub struct PutCursor {
    pub committee: CommitteeId,
    pub name: String,
    pub senator: Option<SenatorName>,
    pub cursor: Cursor,
}
procedure!(PutCursor => Cursor, |input, ctx, p, caller|
    ops::common::put_cursor(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok((input.committee.to_string(), input.name)),
        Ok(CursorQuery {
            senator: input.senator,
            peek: false,
        }),
        Ok(input.cursor),
    )
);
