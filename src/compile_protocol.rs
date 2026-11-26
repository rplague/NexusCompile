//! Application protocol carried inside NexusNet backend service requests.

use serde::de::{Deserializer, Error as DeError};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Application protocol version.
pub const APP_PROTOCOL_VERSION: u16 = 4;

/// A NexusNet peer identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PeerId(String);

impl PeerId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for PeerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A 32-byte hash. Encoded as CBOR bstr.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Hash32(pub [u8; 32]);

impl Serialize for Hash32 {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for Hash32 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let bytes = serde_bytes::ByteBuf::deserialize(deserializer)?.into_vec();
        let hash: [u8; 32] = bytes
            .try_into()
            .map_err(|bytes: Vec<u8>| D::Error::invalid_length(bytes.len(), &"32-byte hash"))?;
        Ok(Self(hash))
    }
}

/// Unit identity: `sha256(CBOR(ActionManifest))`.
///
/// This is the only key any cache in the crate uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UnitHash(pub Hash32);

impl UnitHash {
    pub fn hex(&self) -> String {
        let mut text = String::with_capacity(64);
        for byte in self.0.0 {
            text.push_str(&format!("{byte:02x}"));
        }
        text
    }
}

/// Reservation identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeaseId(pub Uuid);

impl LeaseId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for LeaseId {
    fn default() -> Self {
        Self::new()
    }
}

/// A stored artifact: bytes plus their checksum, never used as a key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedArtifact {
    pub checksum: Hash32,
    pub size: u64,
}

/// One toolchain advertised by a provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolchainCapability {
    pub id: String,
    pub target: String,
}

/// One artifact of a unit, addressed by its path inside the unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub path: String,
    pub size: u64,
    pub mode: u32,
    pub checksum: Hash32,
}

/// Application-level error code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    BadRequest,
    UnsupportedVersion,
    NotFound,
    Busy,
    Rejected,
    NotImplemented,
    InvalidState,
    Compile,
    Internal,
}

/// Unit state returned by Status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum UnitState {
    Queued,
    Running,
    Done {
        artifacts: Vec<ArtifactRef>,
    },
    Failed {
        code: ErrorCode,
        message: String,
        #[serde(default, with = "serde_bytes")]
        stdout: Vec<u8>,
        #[serde(default, with = "serde_bytes")]
        stderr: Vec<u8>,
    },
    Cancelled,
}

/// Envelope shared by all application messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope<T> {
    pub v: u16,
    pub body: T,
}

impl<T> Envelope<T> {
    pub fn new(body: T) -> Self {
        Self {
            v: APP_PROTOCOL_VERSION,
            body,
        }
    }
}

/// Requests sent to a node's `rustc-pool` service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum AppRequest {
    Subscribe {
        consumer: PeerId,
        toolchain: String,
        target: String,
    },
    Unsubscribe {
        consumer: PeerId,
    },
    CapacityUpdate {
        provider: PeerId,
        seq: u64,
        free_slots: u32,
        queue_len: u32,
        accepting: bool,
    },
    Reserve {
        consumer: PeerId,
        unit: UnitHash,
        slots: u32,
        plan_hash: Hash32,
        #[serde(default)]
        toolchain_id: String,
        #[serde(default)]
        target: String,
    },
    PlanPut {
        unit: UnitHash,
        plan_hash: Hash32,
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    ArtifactFetch {
        unit: UnitHash,
        path: String,
        offset: u64,
        len: u32,
    },
    UnitReady {
        unit: UnitHash,
        lease_id: LeaseId,
    },
    UnitStatus {
        unit: UnitHash,
    },
    Cancel {
        unit: UnitHash,
    },
    UnitFetch {
        unit: UnitHash,
    },
    Ack {
        lease_id: LeaseId,
    },
}

/// Replies returned by a node's `rustc-pool` service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum AppResponse {
    Subscribed {
        provider: PeerId,
        toolchain: String,
        target: String,
        max_slots: u32,
        #[serde(default)]
        capabilities: Vec<ToolchainCapability>,
    },
    Ack,
    Hit {
        unit: UnitHash,
        artifacts: Vec<ArtifactRef>,
        lease_id: LeaseId,
    },
    Granted {
        unit: UnitHash,
        lease_id: LeaseId,
    },
    Busy {
        retry_after_ms: u64,
    },
    Rejected {
        code: ErrorCode,
        message: String,
    },
    ArtifactChunk {
        unit: UnitHash,
        path: String,
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    UnitStatus {
        state: UnitState,
    },
    Error {
        code: ErrorCode,
        message: String,
    },
}

impl AppResponse {
    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code,
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip_request(request: AppRequest) {
        let envelope = Envelope::new(request);
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&envelope, &mut bytes).unwrap();
        let decoded: Envelope<AppRequest> = ciborium::de::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded, envelope);
    }

    fn roundtrip_response(response: AppResponse) {
        let envelope = Envelope::new(response);
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&envelope, &mut bytes).unwrap();
        let decoded: Envelope<AppResponse> = ciborium::de::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded, envelope);
    }

    #[test]
    fn all_messages_and_hash32_roundtrip() {
        let consumer = PeerId::new("12D3KooWtest");
        let unit = UnitHash(Hash32([7; 32]));
        let lease_id = LeaseId::new();

        roundtrip_request(AppRequest::Subscribe {
            consumer: consumer.clone(),
            toolchain: "rustc-1".into(),
            target: "x86_64-unknown-linux-gnu".into(),
        });
        roundtrip_request(AppRequest::Unsubscribe {
            consumer: consumer.clone(),
        });
        roundtrip_request(AppRequest::CapacityUpdate {
            provider: consumer.clone(),
            seq: 1,
            free_slots: 3,
            queue_len: 0,
            accepting: true,
        });
        roundtrip_request(AppRequest::Reserve {
            consumer: consumer.clone(),
            unit,
            slots: 1,
            plan_hash: Hash32([8; 32]),
            toolchain_id: "toolchain-id".into(),
            target: "x86_64-unknown-linux-gnu".into(),
        });
        roundtrip_request(AppRequest::PlanPut {
            unit,
            plan_hash: Hash32([9; 32]),
            offset: 0,
            data: vec![1, 2, 3],
        });
        roundtrip_request(AppRequest::ArtifactFetch {
            unit,
            path: "libdemo.rlib".into(),
            offset: 0,
            len: 3,
        });
        roundtrip_request(AppRequest::UnitReady { unit, lease_id });
        roundtrip_request(AppRequest::UnitStatus { unit });
        roundtrip_request(AppRequest::Cancel { unit });
        roundtrip_request(AppRequest::UnitFetch { unit });
        roundtrip_request(AppRequest::Ack { lease_id });

        let provider = PeerId::new("12D3KooWprovider");
        roundtrip_response(AppResponse::Subscribed {
            provider,
            toolchain: "rustc-1".into(),
            target: "x86_64-unknown-linux-gnu".into(),
            max_slots: 4,
            capabilities: vec![ToolchainCapability {
                id: "rustc-1".into(),
                target: "x86_64-unknown-linux-gnu".into(),
            }],
        });
        roundtrip_response(AppResponse::Ack);
        roundtrip_response(AppResponse::Hit {
            unit,
            artifacts: vec![ArtifactRef {
                path: "libdemo.rlib".into(),
                size: 3,
                mode: 0o644,
                checksum: Hash32([2; 32]),
            }],
            lease_id,
        });
        roundtrip_response(AppResponse::Granted { unit, lease_id });
        roundtrip_response(AppResponse::Busy { retry_after_ms: 6 });
        roundtrip_response(AppResponse::Rejected {
            code: ErrorCode::Rejected,
            message: "no".into(),
        });
        roundtrip_response(AppResponse::ArtifactChunk {
            unit,
            path: "libdemo.rlib".into(),
            offset: 0,
            data: vec![1, 2, 3],
        });
        roundtrip_response(AppResponse::UnitStatus {
            state: UnitState::Queued,
        });
        roundtrip_response(AppResponse::Error {
            code: ErrorCode::NotFound,
            message: "missing".into(),
        });

        let hash = Hash32([0xAB; 32]);
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&hash, &mut bytes).unwrap();
        assert_eq!(&bytes[..2], &[0x58, 0x20], "case: hash32 wire format");
        let decoded: Hash32 = ciborium::de::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded, hash);
    }
}
