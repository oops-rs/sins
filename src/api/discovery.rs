//! Authenticated, read-only discovery across the committees of one Senate.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::ChildSenate;
use crate::{Address, CommitteeId, Name, Retired, SenatePath, SenatorName, Seq};

pub const DIRECTORY_PATH: &str = "/v1/directory";
pub const FEDERATION_MEMORY_PATH: &str = "/v1/memory/search";

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct DirectoryQuery {
    pub query: Option<String>,
    pub committee: Option<CommitteeId>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DirectoryReply {
    pub senate: Name,
    pub committees: Vec<DirectoryCommittee>,
    pub parent: Option<SenatePath>,
    pub children: Vec<ChildSenate>,
}

/// If the committee's writer does not answer, `members` are only the chair and
/// the agents that were heard from since the server started, with what their
/// streams and heartbeats tell of their presence.
#[derive(Debug, Serialize, Deserialize)]
pub struct DirectoryCommittee {
    pub id: CommitteeId,
    pub chair: Option<SenatorName>,
    pub card: Option<Map<String, Value>>,
    pub active_members: usize,
    pub head: Seq,
    pub last_activity: Option<DateTime<Utc>>,
    pub members: Vec<DirectoryMember>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DirectoryMember {
    pub address: Address,
    pub alias: Option<SenatorName>,
    /// What people call a principal member where it is not its handle
    /// ([`crate::Principal::display_name`]): shown beside the address,
    /// which stays how to reach them. An older server says none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub role: DirectoryRole,
    pub duty: Option<String>,
    pub card: Option<Map<String, Value>>,
    pub presence: DirectoryPresence,
    /// Push-capable or manual pull ([`crate::PresencePayload::hosted`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DirectoryRole {
    Chair,
    Member,
    Secretary,
}

/// Idle identifies a paused, resumable seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DirectoryPresence {
    Online,
    Idle,
    Disconnected,
    Absent,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FederationMemoryQuery {
    #[serde(default)]
    pub q: String,
    pub limit: Option<usize>,
    #[serde(default)]
    pub all: bool,
    /// Comma-separated committee ids. Absent searches every open committee.
    pub committees: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FederationMemoryReply {
    pub points: Vec<FederationPoint>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FederationPoint {
    pub committee: CommitteeId,
    pub seq: Seq,
    pub text: String,
    pub sources: Vec<MemorySource>,
    pub ts: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retired: Option<Retired>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MemorySource {
    pub seq: Seq,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread: Option<Seq>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
}
