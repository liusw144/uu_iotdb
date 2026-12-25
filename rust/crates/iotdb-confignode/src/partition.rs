// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/partition/executor/hash/BKDRHashExecutor.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/partition/PartitionManager.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/load/balancer/region/GreedyRegionGroupAllocator.java

use std::collections::HashMap;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode, TimePartitionCalculator};
use iotdb_consensus::{ConsensusGroupId, ConsensusGroupType, RaftNode};
use serde::{Deserialize, Serialize};

use crate::state_machine::{encode_command, ClusterCommand, ConfigNodeStateMachine};

pub const DEFAULT_SERIES_PARTITION_SLOT_NUM: i32 = 1000;
const NS_REGIONS: &str = "regions";
const NS_SCHEMA_PARTITIONS: &str = "schema_partitions";
const NS_DATA_PARTITIONS: &str = "data_partitions";

/// Series partition slot executor (`BKDRHashExecutor.java`, seed = 131).
#[derive(Debug, Clone, Copy)]
pub struct SeriesPartitionExecutor {
    pub slot_num: i32,
}

impl Default for SeriesPartitionExecutor {
    fn default() -> Self {
        Self {
            slot_num: DEFAULT_SERIES_PARTITION_SLOT_NUM,
        }
    }
}

impl SeriesPartitionExecutor {
    pub fn new(slot_num: i32) -> Self {
        Self {
            slot_num: slot_num.max(1),
        }
    }

    pub fn get_series_partition_slot(&self, device_id: &str) -> i32 {
        let mut hash: i32 = 0;
        for &b in device_id.as_bytes() {
            hash = hash.wrapping_mul(131).wrapping_add(b as i32);
        }
        (hash & 0x7fff_ffff) % self.slot_num
    }
}

/// Replica placement of a single `SchemaRegion` or `DataRegion` (`TRegionReplicaSet`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionReplicaSet {
    pub region_id: ConsensusGroupId,
    pub database: String,
    pub data_node_ids: Vec<i32>,
    pub leader_id: i32,
}

/// Greedy balanced RegionGroup allocator (`GreedyRegionGroupAllocator.java`).
pub struct RegionLoadBalancer;

impl RegionLoadBalancer {
    /// Select `replication_factor` distinct `Running` DataNodes with the lowest current replica
    /// count, and pick the leader with the lowest current leader count among the selected replicas.
    pub fn allocate(
        running_dn_ids: &[i32],
        existing_regions: &[RegionReplicaSet],
        replication_factor: usize,
    ) -> Result<(Vec<i32>, i32)> {
        if replication_factor == 0 || running_dn_ids.len() < replication_factor {
            return Err(IoTDBError::status(
                TSStatusCode::NoEnoughDataNode,
                format!(
                    "not enough running DataNodes ({}) for replication factor {}",
                    running_dn_ids.len(),
                    replication_factor
                ),
            ));
        }

        let mut replica_load: HashMap<i32, usize> =
            running_dn_ids.iter().map(|&id| (id, 0)).collect();
        let mut leader_load: HashMap<i32, usize> =
            running_dn_ids.iter().map(|&id| (id, 0)).collect();

        for reg in existing_regions {
            for &dn in &reg.data_node_ids {
                if let Some(c) = replica_load.get_mut(&dn) {
                    *c += 1;
                }
            }
            if let Some(c) = leader_load.get_mut(&reg.leader_id) {
                *c += 1;
            }
        }

        let mut candidates: Vec<i32> = running_dn_ids.to_vec();
        candidates.sort_by_key(|id| (replica_load[id], *id));
        let chosen: Vec<i32> = candidates.into_iter().take(replication_factor).collect();

        let leader = chosen
            .iter()
            .copied()
            .min_by_key(|id| (leader_load[id], *id))
            .unwrap();
        Ok((chosen, leader))
    }
}

/// Manages RegionGroup allocation and Schema/Data partition routing tables via Raft.
pub struct PartitionManager {
    raft: Arc<RaftNode>,
    sm: Arc<ConfigNodeStateMachine>,
    series_exec: SeriesPartitionExecutor,
    time_calc: TimePartitionCalculator,
}

impl PartitionManager {
    pub fn new(
        raft: Arc<RaftNode>,
        sm: Arc<ConfigNodeStateMachine>,
        series_slot_num: i32,
        time_partition_interval_ms: i64,
    ) -> Self {
        Self {
            raft,
            sm,
            series_exec: SeriesPartitionExecutor::new(series_slot_num),
            time_calc: TimePartitionCalculator::new(0, time_partition_interval_ms),
        }
    }

    pub fn series_slot(&self, device_id: &str) -> i32 {
        self.series_exec.get_series_partition_slot(device_id)
    }

    pub fn time_slot(&self, timestamp: i64) -> i64 {
        self.time_calc.time_partition_id(timestamp)
    }

    pub fn list_all_regions(&self) -> Vec<RegionReplicaSet> {
        self.sm
            .list_meta(NS_REGIONS)
            .into_values()
            .filter_map(|v| serde_json::from_str::<RegionReplicaSet>(&v).ok())
            .collect()
    }

    pub fn list_regions(
        &self,
        database: &str,
        group_type: ConsensusGroupType,
    ) -> Vec<RegionReplicaSet> {
        let db = database.to_ascii_lowercase();
        let mut regs: Vec<RegionReplicaSet> = self
            .list_all_regions()
            .into_iter()
            .filter(|r| r.database == db && r.region_id.group_type == group_type)
            .collect();
        regs.sort_by_key(|r| r.region_id.id);
        regs
    }

    /// Allocate a new balanced RegionGroup for `(database, group_type)` and persist via Raft.
    pub fn allocate_region_group(
        &self,
        database: &str,
        group_type: ConsensusGroupType,
        replication_factor: usize,
    ) -> Result<RegionReplicaSet> {
        let db = database.to_ascii_lowercase();
        let running: Vec<i32> = self
            .sm
            .running_data_nodes()
            .into_iter()
            .map(|d| d.location.node_id)
            .collect();
        let all_regions = self.list_all_regions();
        let next_id = all_regions
            .iter()
            .map(|r| r.region_id.id)
            .max()
            .unwrap_or(0)
            + 1;

        let (data_node_ids, leader_id) =
            RegionLoadBalancer::allocate(&running, &all_regions, replication_factor)?;
        let region = RegionReplicaSet {
            region_id: ConsensusGroupId::new(group_type, next_id),
            database: db,
            data_node_ids,
            leader_id,
        };

        let key = format!("{}:{}", region.region_id.dir_name(), next_id);
        let val = serde_json::to_string(&region)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_REGIONS.to_string(),
            key,
            value: val,
        })?;
        self.raft.propose(req)?;
        Ok(region)
    }

    /// Look up or allocate a `SchemaPartition` mapping `(database, series_slot) -> SchemaRegion`.
    pub fn get_or_create_schema_partition(
        &self,
        database: &str,
        device_id: &str,
        replication_factor: usize,
    ) -> Result<RegionReplicaSet> {
        let db = database.to_ascii_lowercase();
        let slot = self.series_slot(device_id);
        let key = format!("{db}:{slot}");
        if let Some(raw) = self.sm.get_meta(NS_SCHEMA_PARTITIONS, &key) {
            if let Ok(rid) = raw.parse::<i32>() {
                if let Some(reg) = self
                    .list_regions(&db, ConsensusGroupType::SchemaRegion)
                    .into_iter()
                    .find(|r| r.region_id.id == rid)
                {
                    return Ok(reg);
                }
            }
        }

        let mut regions = self.list_regions(&db, ConsensusGroupType::SchemaRegion);
        if regions.is_empty() {
            regions.push(self.allocate_region_group(
                &db,
                ConsensusGroupType::SchemaRegion,
                replication_factor,
            )?);
        }
        let chosen = regions[(slot as usize) % regions.len()].clone();
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_SCHEMA_PARTITIONS.to_string(),
            key,
            value: chosen.region_id.id.to_string(),
        })?;
        self.raft.propose(req)?;
        Ok(chosen)
    }

    /// Look up or allocate a `DataPartition` mapping `(database, series_slot, time_slot) -> DataRegion`.
    pub fn get_or_create_data_partition(
        &self,
        database: &str,
        device_id: &str,
        timestamp: i64,
        replication_factor: usize,
    ) -> Result<RegionReplicaSet> {
        let db = database.to_ascii_lowercase();
        let s_slot = self.series_slot(device_id);
        let t_slot = self.time_slot(timestamp);
        let key = format!("{db}:{s_slot}:{t_slot}");
        if let Some(raw) = self.sm.get_meta(NS_DATA_PARTITIONS, &key) {
            if let Ok(rid) = raw.parse::<i32>() {
                if let Some(reg) = self
                    .list_regions(&db, ConsensusGroupType::DataRegion)
                    .into_iter()
                    .find(|r| r.region_id.id == rid)
                {
                    return Ok(reg);
                }
            }
        }

        let mut regions = self.list_regions(&db, ConsensusGroupType::DataRegion);
        if regions.is_empty() {
            regions.push(self.allocate_region_group(
                &db,
                ConsensusGroupType::DataRegion,
                replication_factor,
            )?);
        }
        let idx = ((s_slot as i64).abs() + t_slot.abs()) as usize % regions.len();
        let chosen = regions[idx].clone();
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_DATA_PARTITIONS.to_string(),
            key,
            value: chosen.region_id.id.to_string(),
        })?;
        self.raft.propose(req)?;
        Ok(chosen)
    }

    /// Online Region migration: moves one replica of `region_id` from `from_dn_id` to `to_dn_id`
    /// and commits the updated [`RegionReplicaSet`] atomically through Raft.
    /// Reassigns `leader_id` if `from_dn_id` was the previous leader.
    pub fn migrate_region(
        &self,
        region_id: ConsensusGroupId,
        from_dn_id: i32,
        to_dn_id: i32,
    ) -> Result<RegionReplicaSet> {
        if from_dn_id == to_dn_id {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "source and target DataNode IDs must differ",
            ));
        }
        let running_ids: Vec<i32> = self
            .sm
            .running_data_nodes()
            .into_iter()
            .map(|d| d.location.node_id)
            .collect();
        if !running_ids.contains(&to_dn_id) {
            return Err(IoTDBError::status(
                TSStatusCode::NoEnoughDataNode,
                format!("target DataNode {to_dn_id} is not Running"),
            ));
        }

        let mut region = self
            .list_all_regions()
            .into_iter()
            .find(|r| r.region_id == region_id)
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id:?} not found"),
                )
            })?;

        let Some(pos) = region.data_node_ids.iter().position(|&id| id == from_dn_id) else {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {from_dn_id} does not host region {region_id:?}"),
            ));
        };
        if region.data_node_ids.contains(&to_dn_id) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {to_dn_id} already hosts region {region_id:?}"),
            ));
        }

        region.data_node_ids[pos] = to_dn_id;
        if region.leader_id == from_dn_id {
            region.leader_id = region.data_node_ids[0];
        }

        let key = format!("{}:{}", region.region_id.dir_name(), region.region_id.id);
        let val = serde_json::to_string(&region)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_REGIONS.to_string(),
            key,
            value: val,
        })?;
        self.raft.propose(req)?;
        Ok(region)
    }

    /// Safely removes `dn_id` from the cluster by migrating every replica hosted on `dn_id`
    /// onto the least-loaded surviving `Running` DataNodes, then committing
    /// [`ClusterCommand::RemoveDataNode`] through Raft. Returns the number of migrated replicas.
    pub fn remove_datanode_and_rebalance(&self, dn_id: i32) -> Result<usize> {
        let surviving: Vec<i32> = self
            .sm
            .running_data_nodes()
            .into_iter()
            .map(|d| d.location.node_id)
            .filter(|&id| id != dn_id)
            .collect();

        let affected: Vec<RegionReplicaSet> = self
            .list_all_regions()
            .into_iter()
            .filter(|r| r.data_node_ids.contains(&dn_id))
            .collect();

        let mut migrated = 0usize;
        for reg in affected {
            let current_all = self.list_all_regions();
            let mut load: HashMap<i32, usize> = surviving.iter().map(|&id| (id, 0)).collect();
            for r in &current_all {
                for &d in &r.data_node_ids {
                    if let Some(c) = load.get_mut(&d) {
                        *c += 1;
                    }
                }
            }
            let target_dn = surviving
                .iter()
                .copied()
                .filter(|id| !reg.data_node_ids.contains(id))
                .min_by_key(|id| (load[id], *id))
                .ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::NoEnoughDataNode,
                        format!(
                            "no surviving DataNode available to take over replica of {:?} from DataNode {dn_id}",
                            reg.region_id
                        ),
                    )
                })?;
            self.migrate_region(reg.region_id, dn_id, target_dn)?;
            migrated += 1;
        }

        let rm_req = encode_command(&ClusterCommand::RemoveDataNode { node_id: dn_id })?;
        self.raft.propose(rm_req)?;
        Ok(migrated)
    }

    /// Extends `region_id`'s replica set by adding `to_dn_id` and commits via Raft
    /// (`EXTEND REGION <region_id> TO <to_dn>`).
    pub fn extend_region(
        &self,
        region_id: ConsensusGroupId,
        to_dn_id: i32,
    ) -> Result<RegionReplicaSet> {
        let running_ids: Vec<i32> = self
            .sm
            .running_data_nodes()
            .into_iter()
            .map(|d| d.location.node_id)
            .collect();
        if !running_ids.contains(&to_dn_id) {
            return Err(IoTDBError::status(
                TSStatusCode::NoEnoughDataNode,
                format!("target DataNode {to_dn_id} is not Running"),
            ));
        }

        let mut region = self
            .list_all_regions()
            .into_iter()
            .find(|r| r.region_id == region_id)
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id:?} not found"),
                )
            })?;
        if region.data_node_ids.contains(&to_dn_id) {
            return Ok(region);
        }
        region.data_node_ids.push(to_dn_id);

        let key = format!("{}:{}", region.region_id.dir_name(), region.region_id.id);
        let val = serde_json::to_string(&region)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_REGIONS.to_string(),
            key,
            value: val,
        })?;
        self.raft.propose(req)?;
        Ok(region)
    }

    /// Removes `from_dn_id` from `region_id`'s replica set (requiring at least one surviving
    /// replica) and commits via Raft (`REMOVE REGION <region_id> FROM <from_dn>`).
    pub fn remove_region_replica(
        &self,
        region_id: ConsensusGroupId,
        from_dn_id: i32,
    ) -> Result<RegionReplicaSet> {
        let mut region = self
            .list_all_regions()
            .into_iter()
            .find(|r| r.region_id == region_id)
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id:?} not found"),
                )
            })?;
        let Some(pos) = region.data_node_ids.iter().position(|&id| id == from_dn_id) else {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {from_dn_id} does not host region {region_id:?}"),
            ));
        };
        if region.data_node_ids.len() <= 1 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "cannot remove last remaining replica of region {region_id:?} from DataNode {from_dn_id}"
                ),
            ));
        }
        region.data_node_ids.remove(pos);
        if region.leader_id == from_dn_id {
            region.leader_id = region.data_node_ids[0];
        }

        let key = format!("{}:{}", region.region_id.dir_name(), region.region_id.id);
        let val = serde_json::to_string(&region)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        let req = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_REGIONS.to_string(),
            key,
            value: val,
        })?;
        self.raft.propose(req)?;
        Ok(region)
    }

    /// Removes `dn_id` from ConfigNode metadata after all its Region replicas have already been
    /// migrated away by the data plane.
    pub fn remove_datanode_record(&self, dn_id: i32) -> Result<()> {
        let still_hosted: Vec<i32> = self
            .list_all_regions()
            .into_iter()
            .filter(|r| r.data_node_ids.contains(&dn_id))
            .map(|r| r.region_id.id)
            .collect();
        if !still_hosted.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "DataNode {dn_id} still hosts regions {still_hosted:?}; migrate them before removing metadata"
                ),
            ));
        }
        let rm_req = encode_command(&ClusterCommand::RemoveDataNode { node_id: dn_id })?;
        self.raft.propose(rm_req)?;
        Ok(())
    }
}
