//! Deterministic identities, so every append and post Senate or its workers
//! make is idempotent across retries and restarts.

use sha2::{Digest, Sha256};

use crate::ids::{CommitteeId, EventId, Seq};

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// The longest `operation_id` a chat gateway is held to, in bytes. The
/// strictest gateway in use caps it at 64.
pub const OPERATION_ID_MAX: usize = 64;
const OPERATION_PREFIX: &str = "senate:";
/// Hex digits of the hashed form: 192 bits.
const OPERATION_HASH_HEX: usize = 48;

/// An [`EventId`] that is a pure function of `parts`: the first 128 bits of
/// a SHA-256 over the NUL-separated parts, rendered as a ULID. Re-deciding
/// the same thing after a crash re-appends the same id, which the log stores
/// once.
///
/// The `"senate-speaker\0"` domain prefix is preserved verbatim so replay and
/// upgraded deployments deduce the exact same ULIDs as earlier releases.
pub fn derived_event_id(parts: &[&str]) -> EventId {
    let mut hasher = Sha256::new();
    hasher.update(b"senate-speaker\0");
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0u8]);
    }
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    let value = u128::from_be_bytes(bytes);
    let text: String = (0..26)
        .map(|i| CROCKFORD[((value >> (125 - 5 * i)) & 0x1f) as usize] as char)
        .collect();
    // Cannot fail: a ULID's alphabet and length by construction (tested).
    text.parse().unwrap_or_default()
}

/// The gateway's idempotency key for the copy of log event `seq` posted to
/// `target` (the group posted into; see [`crate::MirrorRef`]):
/// `senate:<epoch>:<committee>:<seq>:<target>`.
pub fn operation_id(epoch: &str, committee: &CommitteeId, seq: Seq, target: &str) -> String {
    capped(format!(
        "{OPERATION_PREFIX}{epoch}:{committee}:{seq}:{target}"
    ))
}

fn capped(full: String) -> String {
    if full.len() <= OPERATION_ID_MAX {
        return full;
    }
    let digest = hex::encode(Sha256::digest(full.as_bytes()));
    format!("{OPERATION_PREFIX}{}", &digest[..OPERATION_HASH_HEX])
}

/// The key for a mirror group's presence card:
/// - post of generation `g`: `senate:presence-card:<committee>:<group>:g<g>`
/// - update `r` carrying content `hash`: `:r<r>:<hash>`
pub fn presence_card_operation_id(
    committee: &CommitteeId,
    group: &str,
    generation: u64,
    update: Option<(u64, &str)>,
) -> String {
    let mut full = format!("{OPERATION_PREFIX}presence-card:{committee}:{group}:g{generation}");
    if let Some((revision, hash)) = update {
        full.push_str(&format!(":r{revision}:{hash}"));
    }
    capped(full)
}

/// The key for an update that can repeat at the same `seq` (a card refreshed
/// in place, an announcement set again).
pub fn content_operation_id<T: serde::Serialize>(
    epoch: &str,
    committee: &CommitteeId,
    seq: Seq,
    target: &str,
    payload: &T,
) -> String {
    let bytes = serde_json::to_vec(payload).unwrap_or_default();
    let digest = hex::encode(Sha256::digest(&bytes));
    operation_id(
        epoch,
        committee,
        seq,
        &format!("{target}~{}", &digest[..12]),
    )
}

/// The key for a reply in a group bound to no committee.
pub fn unbound_operation_id(group_id: &str, message_ref: &str) -> String {
    let digest = hex::encode(Sha256::digest(
        format!("{group_id}\0{message_ref}").as_bytes(),
    ));
    format!("senate:unbound:{}", &digest[..20])
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_content_key_follows_what_is_sent() {
        let committee: CommitteeId = "refund-v2".parse().expect("id");
        let key = |text: &str| content_operation_id("e1", &committee, Seq(9), "g#waiting", &text);
        assert_eq!(key("a"), key("a"), "a retry reuses its id");
        assert_ne!(key("a"), key("b"), "new content, new id");
        assert_ne!(
            key("a"),
            content_operation_id("e1", &committee, Seq(10), "g#waiting", &"a"),
            "the same content at a later seq is another update"
        );
        assert!(key("a").len() <= OPERATION_ID_MAX);
    }

    #[test]
    fn a_presence_card_key_names_its_generation_and_each_update() {
        let committee: CommitteeId = "refund-v2".parse().expect("id");
        let post = |generation| presence_card_operation_id(&committee, "agents", generation, None);
        assert_eq!(post(0), "senate:presence-card:refund-v2:agents:g0");
        assert_ne!(post(0), post(1), "a fresh card is another post");
        let update = |revision, hash| {
            presence_card_operation_id(&committee, "agents", 0, Some((revision, hash)))
        };
        assert_eq!(
            update(1, "aa"),
            "senate:presence-card:refund-v2:agents:g0:r1:aa"
        );
        assert_ne!(
            update(1, "aa"),
            update(3, "aa"),
            "content the card showed before is a new update"
        );
        let long = "oc_0123456789abcdef0123456789abcdef";
        let key = |generation| presence_card_operation_id(&committee, long, generation, None);
        assert!(key(0).len() <= OPERATION_ID_MAX);
        assert_eq!(key(0), key(0));
        assert_ne!(key(0), key(1));
    }

    #[test]
    fn derived_ids_are_stable_valid_ulids() {
        let a = derived_event_id(&["relay", "refund-v2", "7"]);
        assert_eq!(a, derived_event_id(&["relay", "refund-v2", "7"]));
        assert_ne!(a, derived_event_id(&["relay", "refund-v2", "8"]));
        let text = a.to_string();
        assert_eq!(text.len(), 26);
        assert_eq!(text.parse::<EventId>().ok(), Some(a));
    }

    #[test]
    fn operation_ids_name_the_epoch_and_the_target_and_fit_the_gateway() {
        let committee = CommitteeId::new("refund-v2").expect("committee");
        assert_eq!(
            operation_id("e1", &committee, Seq(120), "backend"),
            "senate:e1:refund-v2:120:backend"
        );
        assert_ne!(
            operation_id("e1", &committee, Seq(1), "backend"),
            operation_id("e2", &committee, Seq(1), "backend")
        );
        assert_ne!(
            operation_id("e1", &committee, Seq(1), "backend"),
            operation_id("e1", &committee, Seq(1), "backend#ack")
        );
        let epoch = "01JBZ6V3K8X5Q2W9R7T4Y1M0N6";
        let alias = format!("g-{}", "f".repeat(60));
        let long = operation_id(epoch, &committee, Seq(118), &alias);
        assert!(long.len() <= OPERATION_ID_MAX, "{long}");
        assert!(long.starts_with("senate:"));
        assert_eq!(long, operation_id(epoch, &committee, Seq(118), &alias));
        assert_ne!(long, operation_id(epoch, &committee, Seq(119), &alias));
        assert_ne!(
            unbound_operation_id("backend", "m-1"),
            unbound_operation_id("backend", "m-2")
        );
    }
}
