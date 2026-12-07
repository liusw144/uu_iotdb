use std::fs;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use iotdb_common::Result;
use iotdb_plugin_host::{
    ColumnarBatchBridge, JvmHostConfig, PluginClassLoaderManager, PluginExecutor, PluginKind,
    PluginRegistry,
};
use tempfile::TempDir;

struct ScaleOffsetUdf {
    scale: f64,
    offset: f64,
}

impl PluginExecutor for ScaleOffsetUdf {
    fn name(&self) -> &str {
        "scale_offset"
    }

    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }

    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let times = input
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        let vals = input
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let transformed: Float64Array = vals
            .iter()
            .map(|opt| opt.map(|v| v * self.scale + self.offset))
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new("out", DataType::Float64, true),
        ]));
        Ok(RecordBatch::try_new(schema, vec![Arc::new(times), Arc::new(transformed)]).unwrap())
    }
}

#[test]
fn plugin_host_jar_isolation_and_one_million_row_arrow_ipc_bridge() {
    let dir = TempDir::new().unwrap();
    let mgr = PluginClassLoaderManager::open(JvmHostConfig::new(dir.path())).unwrap();

    // Verify lazy JVM discovery does not panic regardless of JAVA_HOME presence.
    let _jvm = mgr.ensure_jvm_discovered();

    // Create dummy JAR files in isolated ext/udf and ext/trigger directories.
    let udf_jar = mgr.ext_dir(PluginKind::Udf).join("sample-udf.jar");
    let trig_jar = mgr.ext_dir(PluginKind::Trigger).join("sample-trigger.jar");
    fs::write(&udf_jar, b"PK\x03\x04dummy-udf-jar").unwrap();
    fs::write(&trig_jar, b"PK\x03\x04dummy-trigger-jar").unwrap();

    let reg_udf = mgr
        .register_jar(
            PluginKind::Udf,
            "scale_offset",
            "com.example.ScaleOffset",
            &udf_jar,
        )
        .unwrap();
    let reg_trig = mgr
        .register_jar(
            PluginKind::Trigger,
            "scale_offset",
            "com.example.AlertTrigger",
            &trig_jar,
        )
        .unwrap();

    // Same name in different PluginKind scopes must remain isolated with distinct scope IDs.
    assert_ne!(reg_udf.scope_id, reg_trig.scope_id);
    assert_eq!(mgr.list(PluginKind::Udf).len(), 1);
    assert_eq!(mgr.list(PluginKind::Trigger).len(), 1);

    // Register & invoke 1,000,000-row columnar batch over Arrow IPC zero-copy bridge!
    let registry = PluginRegistry::new();
    registry
        .register(Arc::new(ScaleOffsetUdf {
            scale: 2.0,
            offset: 10.0,
        }))
        .unwrap();

    let n = 1_000_000usize;
    let times = Int64Array::from_iter_values(0..n as i64);
    let values = Float64Array::from_iter_values((0..n).map(|i| i as f64));
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("s1", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(times), Arc::new(values)]).unwrap();

    let exec = registry.get(PluginKind::Udf, "SCALE_OFFSET").unwrap();
    let t0 = Instant::now();
    let out = ColumnarBatchBridge::invoke_over_ipc(exec.as_ref(), &batch).unwrap();
    let elapsed = t0.elapsed();

    assert_eq!(out.num_rows(), n);
    let out_vals = out
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(out_vals.value(0), 10.0);
    assert_eq!(out_vals.value(n - 1), (n - 1) as f64 * 2.0 + 10.0);
    eprintln!("1M-row Arrow IPC plugin bridge completed in {:?}", elapsed);

    // Unregister cleanly.
    mgr.unregister_jar(PluginKind::Udf, "scale_offset").unwrap();
    assert!(mgr.list(PluginKind::Udf).is_empty());
}
