// Ported from: iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/
//! Apache IoTDB 2.0.12 consensus layer (`SimpleConsensus`, Raft, `IoTConsensus`).

pub mod iot;
pub mod raft;
pub mod simple;
pub mod traits;
pub mod types;

pub use iot::{
    GroupScopedIoTTransport, InMemoryIoTRouter, IoTConsensusNode, IoTGroupResolver,
    IoTGroupRpcRequest, IoTLogEntry, IoTRpcRequest, IoTRpcResponse, IoTTransport,
    MultiGroupTcpIoTServer, TcpIoTServer, TcpIoTTransport,
};
pub use raft::{
    InMemoryRaftRouter, RaftLogEntry, RaftLogPayload, RaftNode, RaftRole, RaftRpcRequest,
    RaftRpcResponse, RaftTransport, TcpRaftServer, TcpRaftTransport,
};
pub use simple::SimpleConsensus;
pub use traits::{Consensus, StateMachine, StateMachineRegistry};
pub use types::{
    ConsensusGroupId, ConsensusGroupType, ConsensusRequest, ConsensusResponse, EndPoint, Peer,
};
