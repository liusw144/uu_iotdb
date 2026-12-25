// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/common/Peer.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/consensus/ConsensusGroupId.java

use std::fmt;

use iotdb_common::TSStatusCode;
use serde::{Deserialize, Serialize};

/// Type of a consensus group (`TConsensusGroupType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum ConsensusGroupType {
    ConfigRegion = 0,
    SchemaRegion = 1,
    DataRegion = 2,
}

/// Unique identifier for a consensus group (`ConsensusGroupId.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ConsensusGroupId {
    pub group_type: ConsensusGroupType,
    pub id: i32,
}

impl ConsensusGroupId {
    pub const fn new(group_type: ConsensusGroupType, id: i32) -> Self {
        Self { group_type, id }
    }

    pub const fn config_region(id: i32) -> Self {
        Self::new(ConsensusGroupType::ConfigRegion, id)
    }

    pub const fn schema_region(id: i32) -> Self {
        Self::new(ConsensusGroupType::SchemaRegion, id)
    }

    pub const fn data_region(id: i32) -> Self {
        Self::new(ConsensusGroupType::DataRegion, id)
    }

    pub fn dir_name(&self) -> String {
        let prefix = match self.group_type {
            ConsensusGroupType::ConfigRegion => "config_region",
            ConsensusGroupType::SchemaRegion => "schema_region",
            ConsensusGroupType::DataRegion => "data_region",
        };
        format!("{prefix}_{}", self.id)
    }
}

impl fmt::Display for ConsensusGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}[{}]", self.group_type, self.id)
    }
}

/// Network endpoint of a peer (`TEndPoint`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EndPoint {
    pub ip: String,
    pub port: u16,
}

impl EndPoint {
    pub fn new(ip: impl Into<String>, port: u16) -> Self {
        Self {
            ip: ip.into(),
            port,
        }
    }

    /// Formats this endpoint as an IPv4/IPv6/hostname `host:port` string (`[::1]:10720` for IPv6).
    pub fn to_host_port(&self) -> String {
        iotdb_common::format_host_port(&self.ip, self.port)
    }
}

/// One replica peer belonging to a consensus group (`Peer.java`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Peer {
    pub group_id: ConsensusGroupId,
    pub node_id: i32,
    pub endpoint: EndPoint,
}

impl Peer {
    pub fn new(group_id: ConsensusGroupId, node_id: i32, endpoint: EndPoint) -> Self {
        Self {
            group_id,
            node_id,
            endpoint,
        }
    }
}

/// Opaque serialized consensus request payload (`IConsensusRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsensusRequest(pub Vec<u8>);

impl ConsensusRequest {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Result returned by a state machine execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsensusResponse {
    pub code: i32,
    pub message: Option<String>,
    pub payload: Option<Vec<u8>>,
}

impl ConsensusResponse {
    pub fn ok(payload: Option<Vec<u8>>) -> Self {
        Self {
            code: TSStatusCode::SuccessStatus.code(),
            message: None,
            payload,
        }
    }

    pub fn err(code: TSStatusCode, message: impl Into<String>) -> Self {
        Self {
            code: code.code(),
            message: Some(message.into()),
            payload: None,
        }
    }

    pub fn is_ok(&self) -> bool {
        self.code == TSStatusCode::SuccessStatus.code()
    }
}
