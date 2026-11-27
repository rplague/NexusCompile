//! Local wrapper ↔ daemon unit protocol.
//!
//! Every message is addressed by the unit hash (`sha256(CBOR(Unit))`);
//! artifacts are selected by their path inside the unit.

use std::io::{self, Read, Write};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::compile_protocol::{ArtifactRef, Hash32, UnitHash};

pub const UNIT_SOCKET_PROTOCOL_VERSION: u16 = 5;
pub const PLAN_CHUNK_SIZE: usize = 1024 * 1024;
pub const MAX_FRAME: usize = 16 << 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SocketRequest {
    pub v: u16,
    pub body: SocketRequestBody,
}

impl SocketRequest {
    pub fn new(body: SocketRequestBody) -> Self {
        Self {
            v: UNIT_SOCKET_PROTOCOL_VERSION,
            body,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum SocketRequestBody {
    /// Does this node already hold the unit?
    UnitLookup {
        unit: UnitHash,
    },
    /// Begin a unit plan upload.
    PlanStart {
        unit: UnitHash,
        plan_hash: Hash32,
        plan_len: u64,
        toolchain_id: String,
        target: String,
    },
    PlanChunk {
        unit: UnitHash,
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    /// Run the uploaded plan.
    UnitReady {
        unit: UnitHash,
    },
    /// Read one artifact of a unit the daemon produced.
    ArtifactFetch {
        unit: UnitHash,
        path: String,
        offset: u64,
        len: u32,
    },
    Ack {
        unit: UnitHash,
    },
    /// Put one locally produced artifact into this node's unit store.
    ArtifactPut {
        unit: UnitHash,
        path: String,
        offset: u64,
        done: bool,
        mode: u32,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SocketResponse {
    pub v: u16,
    pub body: SocketResponseBody,
}

impl SocketResponse {
    pub fn new(body: SocketResponseBody) -> Self {
        Self {
            v: UNIT_SOCKET_PROTOCOL_VERSION,
            body,
        }
    }

    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(SocketResponseBody::Error {
            code: code.into(),
            message: message.into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum SocketResponseBody {
    Hit {
        artifacts: Vec<ArtifactRef>,
    },
    Miss,
    Ack,
    Done {
        artifacts: Vec<ArtifactRef>,
    },
    Failed {
        exit_code: i32,
        #[serde(with = "serde_bytes")]
        stdout: Vec<u8>,
        #[serde(with = "serde_bytes")]
        stderr: Vec<u8>,
    },
    ArtifactChunk {
        unit: UnitHash,
        path: String,
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    Error {
        code: String,
        message: String,
    },
}

pub fn write_message<W: Write, T: Serialize>(writer: &mut W, value: &T) -> io::Result<()> {
    let mut body = Vec::new();
    ciborium::ser::into_writer(value, &mut body)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    if body.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame too large: {}", body.len()),
        ));
    }
    writer.write_all(&(body.len() as u32).to_be_bytes())?;
    writer.write_all(&body)?;
    writer.flush()
}

/// Read the four-byte length prefix, or `None` when the peer closed the
/// stream at a frame boundary. A prefix that stops half-way is a truncated
/// message, not a closed stream.
fn read_frame_len<R: Read>(reader: &mut R) -> io::Result<Option<u32>> {
    let mut len_buf = [0u8; 4];
    let mut filled = 0;
    while filled < len_buf.len() {
        match reader.read(&mut len_buf[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("truncated frame header: {filled} of 4 bytes"),
                ));
            }
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(Some(u32::from_be_bytes(len_buf)))
}

/// Read exactly `len` body bytes. Stopping early means the peer died in the
/// middle of a message, which is an error and not a closed stream.
fn read_frame_body<R: Read>(reader: &mut R, len: usize) -> io::Result<Vec<u8>> {
    let mut body = vec![0u8; len];
    let mut filled = 0;
    while filled < len {
        match reader.read(&mut body[filled..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("truncated frame body: {filled} of {len} bytes"),
                ));
            }
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(body)
}

/// Read one frame, or `None` when the peer closed the stream before the next
/// frame started.
pub fn read_message_opt<R: Read, T: DeserializeOwned>(reader: &mut R) -> io::Result<Option<T>> {
    let Some(len) = read_frame_len(reader)? else {
        return Ok(None);
    };
    let len = len as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame too large: {len}"),
        ));
    }
    let body = read_frame_body(reader, len)?;
    let value = ciborium::de::from_reader(body.as_slice())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Some(value))
}

pub fn read_message<R: Read, T: DeserializeOwned>(reader: &mut R) -> io::Result<T> {
    match read_message_opt(reader)? {
        Some(value) => Ok(value),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed before a frame",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::{MAX_FRAME, read_message, write_message};
    use std::io::Cursor;

    #[test]
    fn artifact_put_round_trip() {
        let request = SocketRequest::new(SocketRequestBody::ArtifactPut {
            unit: UnitHash(Hash32([3; 32])),
            path: "libdemo.rlib".into(),
            offset: 7,
            done: true,
            mode: 0o644,
            data: b"artifact".to_vec(),
        });
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&request, &mut bytes).unwrap();
        let decoded: SocketRequest = ciborium::de::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded, request);
    }

    #[test]
    fn request_and_response_roundtrip() {
        let request = SocketRequest::new(SocketRequestBody::PlanStart {
            unit: UnitHash(Hash32([1; 32])),
            plan_hash: Hash32([2; 32]),
            plan_len: 3,
            toolchain_id: "1.99.0".into(),
            target: "x86_64-unknown-linux-gnu".into(),
        });
        let mut bytes = Vec::new();
        write_message(&mut bytes, &request).unwrap();
        let decoded: SocketRequest = read_message(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(decoded, request);

        let response = SocketResponse::new(SocketResponseBody::Miss);
        let mut bytes = Vec::new();
        write_message(&mut bytes, &response).unwrap();
        let decoded: SocketResponse = read_message(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(decoded, response);
    }
    #[test]
    fn oversized_frame_is_rejected() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&((MAX_FRAME + 1) as u32).to_be_bytes());
        let result: std::io::Result<SocketRequest> = read_message(&mut Cursor::new(bytes));
        assert!(result.is_err());
    }
}
