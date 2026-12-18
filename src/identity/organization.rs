//! A stable public label, independent of the Senate name, log epoch and keys.
use std::{fmt, str::FromStr};

/// The identity of one organization. Possession of this ID proves no authority.
/// A copied database carries the same ID. Do not admit a clone as a new peer.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SenateId([u8; 16]);

impl SenateId {
    /// Draw 128 random bits without generating or persisting any key material.
    #[cfg(feature = "memory")]
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes)?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for SenateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::encode(self.0))
    }
}

impl FromStr for SenateId {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        const INVALID: &str = "expected a Senate ID (32 lowercase hex digits)";
        let mut bytes = [0; 16];
        if s.bytes().any(|b| b.is_ascii_uppercase()) {
            return Err(INVALID);
        }
        hex::decode_to_slice(s, &mut bytes).map_err(|_| INVALID)?;
        Ok(Self(bytes))
    }
}

impl serde::Serialize for SenateId {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for SenateId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = <String as serde::Deserialize>::deserialize(d)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}
