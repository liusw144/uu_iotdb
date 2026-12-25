// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/
//! Apache IoTDB 2.0.12 table-model query engine powered by Apache DataFusion.

pub mod engine;
pub mod exchange;
pub mod functions;
pub mod last_cache;
pub mod postprocess;
pub mod provider;
pub mod signal;
pub mod tree;

pub use engine::{
    execute_query_sql, execute_query_with_providers, explain_query_sql, QueryResultColumn,
    QueryResultSet,
};
pub use exchange::{execute_distributed_query_sql, DistributedShard, ExchangeTableProvider};
pub use functions::{parse_iotdb_duration_ms, register_iotdb_functions};
pub use last_cache::{LastCacheEntry, TableDeviceLastCache};
pub use postprocess::{apply_fill, strip_fill_clause, FillMethod};
pub use provider::{
    IoTDBTableProvider, QueryColumnCategory, QueryColumnSpec, QueryDeviceSpec, IOTDB_TYPE_META_KEY,
};
pub use signal::{
    fft, fft_forward, fft_inverse, high_pass, low_pass, parse_signal_call, xcorr, Complex64,
    FftResultMode, SignalCall,
};
pub use tree::operators::{
    apply_tree_fill, execute_tree_advanced_query_sql, parse_tree_fill, TreeFillMode, TreeLastCache,
};
pub use tree::planner::{execute_tree_query_sql, MapTreeDataSource, TreeDataSource, TreeQueryPlan};
