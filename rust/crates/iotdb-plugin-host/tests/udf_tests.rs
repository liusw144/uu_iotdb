use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use iotdb_common::Result;
use iotdb_plugin_host::{PluginExecutor, PluginKind, UdfManager, UdfMetadata, UdfModel, UdfType};

fn make_batch(times: Vec<i64>, vals: Vec<f64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("v", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(times)),
            Arc::new(Float64Array::from(vals)),
        ],
    )
    .unwrap()
}

struct DoubleValueUdf;
impl PluginExecutor for DoubleValueUdf {
    fn name(&self) -> &str {
        "double_val"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let t = input.column(0).clone();
        let v = input
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let out: Float64Array = v.iter().map(|o| o.map(|x| x * 2.0)).collect();
        Ok(RecordBatch::try_new(input.schema(), vec![t, Arc::new(out)]).unwrap())
    }
}

#[test]
fn udf_library_functions_and_custom_ipc_udf_lifecycle() {
    let mgr = UdfManager::with_library_udfs();
    assert!(mgr.show_functions().len() >= 7);

    // 1. iqr anomaly detection
    let anomaly_batch = make_batch(
        vec![1, 2, 3, 4, 5, 6, 7, 8],
        vec![10.0, 11.0, 10.5, 11.5, 10.0, 11.0, 10.5, 100.0],
    );
    let iqr_out = mgr.invoke("iqr", &anomaly_batch).unwrap();
    assert_eq!(iqr_out.num_rows(), 1);
    let iqr_v = iqr_out
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(iqr_v.value(0), 100.0);

    // 2. minmax normalization
    let norm_batch = make_batch(vec![1, 2, 3], vec![10.0, 20.0, 30.0]);
    let mm = mgr.invoke("minmax", &norm_batch).unwrap();
    let mm_v = mm
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(mm_v.value(0), 0.0);
    assert_eq!(mm_v.value(1), 0.5);
    assert_eq!(mm_v.value(2), 1.0);

    // 3. derivative & integral
    let linear = make_batch(vec![0, 2, 4], vec![0.0, 4.0, 8.0]);
    let deriv = mgr.invoke("derivative", &linear).unwrap();
    let dv = deriv
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(dv.value(0), 2.0);
    assert_eq!(dv.value(1), 2.0);

    let integ = mgr.invoke("integral", &linear).unwrap();
    let iv = integ
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(iv.value(0), 16.0); // triangle 0.5 * 4 * 8 = 16

    // 4. moving_average (window=3)
    let ma = mgr.invoke("moving_average", &norm_batch).unwrap();
    assert_eq!(ma.num_rows(), 1);
    let mav = ma
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(mav.value(0), 20.0);

    // 5. Register custom external JAR UDF (executes through Arrow IPC bridge) & drop it.
    mgr.create_function(
        UdfMetadata {
            name: "double_val".to_string(),
            class_name: "com.example.DoubleVal".to_string(),
            model: UdfModel::Both,
            udf_type: UdfType::ScalarFunction,
            jar_path: Some(PathBuf::from("ext/udf/double_val.jar")),
            builtin: false,
        },
        Arc::new(DoubleValueUdf),
    )
    .unwrap();
    let custom = mgr.invoke("DOUBLE_VAL", &norm_batch).unwrap();
    let cv = custom
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(cv.value(2), 60.0);

    // Built-in cannot be dropped; custom can.
    assert!(mgr.drop_function("iqr").is_err());
    mgr.drop_function("double_val").unwrap();
    assert!(mgr.invoke("double_val", &norm_batch).is_err());
}
