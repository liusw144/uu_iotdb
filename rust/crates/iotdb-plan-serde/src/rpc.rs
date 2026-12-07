// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/InsertRowNode.java#serializeAttributes
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/InsertTabletNode.java#serializeAttributes
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/DeleteDataNode.java#serializeAttributes

use iotdb_common::Result;
use tsfile::utils::io::{read_opt_string_slice, write_i32, write_opt_string};

use crate::types::WritePlanNode;
use crate::wal::{deserialize_from_wal, serialize_to_wal};

/// Serializes a `WritePlanNode` in RPC/consensus envelope format:
/// WAL-compatible payload + `plan_node_id` + `children_count (0)`.
///
/// Full RPC `serializeAttributes` parity with Thrift/consensus is extended in P3/P4;
/// this module provides clean roundtrip framing alongside the byte-exact WAL format in `wal.rs`.
pub fn serialize_to_rpc(node: &WritePlanNode, out: &mut Vec<u8>) -> Result<()> {
    serialize_to_wal(node, out)?;
    let id = match node {
        WritePlanNode::InsertRow(n) => &n.plan_node_id,
        WritePlanNode::InsertTablet(n) => &n.plan_node_id,
        WritePlanNode::InsertRows(n) => &n.plan_node_id,
        WritePlanNode::RelationalInsertRow(n) => &n.inner.plan_node_id,
        WritePlanNode::RelationalInsertTablet(n) => &n.inner.plan_node_id,
        WritePlanNode::RelationalInsertRows(n) => &n.plan_node_id,
        WritePlanNode::DeleteData(n) => &n.plan_node_id,
    };
    write_opt_string(Some(id), out)?;
    write_i32(0, out)?; // children count
    Ok(())
}

/// Deserializes a `WritePlanNode` from the RPC/consensus envelope format.
pub fn deserialize_from_rpc(buf: &mut &[u8]) -> Result<WritePlanNode> {
    let mut node = deserialize_from_wal(buf)?;
    let id = read_opt_string_slice(buf)?.unwrap_or_default();
    let _children_count = tsfile::utils::io::read_i32_slice(buf)?;
    match &mut node {
        WritePlanNode::InsertRow(n) => n.plan_node_id = id,
        WritePlanNode::InsertTablet(n) => n.plan_node_id = id,
        WritePlanNode::InsertRows(n) => n.plan_node_id = id,
        WritePlanNode::RelationalInsertRow(n) => n.inner.plan_node_id = id,
        WritePlanNode::RelationalInsertTablet(n) => n.inner.plan_node_id = id,
        WritePlanNode::RelationalInsertRows(n) => n.plan_node_id = id,
        WritePlanNode::DeleteData(n) => n.plan_node_id = id,
    }
    Ok(node)
}
