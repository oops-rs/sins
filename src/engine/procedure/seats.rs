//! Committee access, explicit seats, and their policies.
use super::ops::{self, committee_seat as seat};
use crate::api;
use crate::{CommitteeId, SenatorName};
use ops::common::Path::Id;

/// Read whether an explicit unseat currently bars this senator.
pub struct GetSeat(pub CommitteeId, pub SenatorName);
procedure!(GetSeat => api::CommitteeSeatStatus, |input, ctx, p, caller|
    seat::read_seat(ctx, p, caller, Id(input.0), Ok(seat::SeatQuery { senator: input.1 }))
);

pub struct SetSeat(pub CommitteeId, pub api::SetCommitteeSeat);
procedure!(SetSeat => api::CommitteeSeatInfo, |input, ctx, p, caller|
    seat::change_seat(ctx, p, caller, Id(input.0), Ok(input.1))
);

pub struct GetSeatPolicy(pub CommitteeId);
procedure!(GetSeatPolicy => api::CommitteeSeatPolicyInfo, |input, ctx, p, caller|
    seat::read_seat_policy(ctx, p, caller, Id(input.0))
);

pub struct SetSeatPolicy(pub CommitteeId, pub api::SetCommitteeSeatPolicy);
procedure!(SetSeatPolicy => api::CommitteeSeatPolicyInfo, |input, ctx, p, caller|
    seat::change_seat_policy(ctx, p, caller, Id(input.0), Ok(input.1))
);

pub struct ListBotSeats(pub CommitteeId);
procedure!(ListBotSeats => api::ExternalBotSeatsPage, |input, ctx, p, caller|
    seat::read_bot_seats(ctx, p, caller, Id(input.0))
);

pub struct SetBotSeat(pub CommitteeId, pub api::SetExternalBotSeat);
procedure!(SetBotSeat => api::ExternalBotSeatInfo, |input, ctx, p, caller|
    seat::change_bot_seat(ctx, p, caller, Id(input.0), Ok(input.1))
);

/// Only the Speaker in person may archive or restore a committee.
pub struct SetArchive(pub CommitteeId, pub api::SetCommitteeArchive);
procedure!(SetArchive => api::CommitteeArchiveInfo, |input, ctx, p, _caller|
    seat::change_archive(ctx, p, Id(input.0), Ok(input.1))
);

pub struct GetVisibility(pub CommitteeId);
procedure!(GetVisibility => api::CommitteeVisibilityInfo, |input, ctx, p, caller|
    seat::read_visibility(ctx, p, caller, Id(input.0))
);

/// Create a private committee or change visibility and membership.
pub struct SetVisibility(pub CommitteeId, pub api::SetCommitteeVisibility);
procedure!(SetVisibility => api::CommitteeVisibilityInfo, |input, ctx, p, caller|
    seat::change_visibility(ctx, p, caller, Id(input.0), Ok(input.1))
);

pub struct ListSeatGrants(pub CommitteeId);
procedure!(ListSeatGrants => crate::SeatGrantsPage, |input, ctx, p, caller|
    ops::common::read_seat_grants(ctx, p, caller, Id(input.0))
);
