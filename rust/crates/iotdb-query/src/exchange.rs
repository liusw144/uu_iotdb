// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/distribution/DistributionPlanner.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/exchange/SourceHandle.java

use std::any::Any;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;
use iotdb_common::Result;

use crate::engine::{execute_query_with_providers, QueryResultSet};
use crate::provider::IoTDBTableProvider;

/// One DataNode shard participating in a distributed table scan.
#[derive(Debug, Clone)]
pub struct DistributedShard {
    pub node_id: i32,
    pub region_id: i32,
    pub provider: Arc<IoTDBTableProvider>,
}

/// Distributed Gather-Exchange [`TableProvider`] that scatters scans (with pushed-down
/// projection and time/TAG/ATTRIBUTE predicates) across multiple DataNode shards and
/// gathers their Arrow `RecordBatch` partitions for upstream DataFusion execution.
#[derive(Debug)]
pub struct ExchangeTableProvider {
    table_name: String,
    schema: SchemaRef,
    shards: Vec<DistributedShard>,
}

impl ExchangeTableProvider {
    pub fn new(table_name: impl Into<String>, shards: Vec<DistributedShard>) -> DfResult<Self> {
        let first = shards.first().ok_or_else(|| {
            DataFusionError::Plan("ExchangeTableProvider requires at least one shard".into())
        })?;
        let schema = first.provider.schema();
        Ok(Self {
            table_name: table_name.into(),
            schema,
            shards,
        })
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }
}

#[async_trait]
impl TableProvider for ExchangeTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // Scatter fragment scans across all shards and compose them via streaming UnionExec Gather Exchange.
        let mut plans = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let plan = shard
                .provider
                .scan(state, projection, filters, limit)
                .await?;
            plans.push(plan);
        }

        Ok(Arc::new(UnionExec::new(plans)))
    }
}

/// Execute a SQL query across distributed [`ExchangeTableProvider`] tables.
pub async fn execute_distributed_query_sql(
    sql: &str,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
) -> Result<QueryResultSet> {
    execute_query_with_providers(sql, tables).await
}
