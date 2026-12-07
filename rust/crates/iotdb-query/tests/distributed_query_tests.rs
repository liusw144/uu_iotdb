use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::datasource::TableProvider;
use iotdb_plan_serde::{
    InsertTabletNode, RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use iotdb_query::{
    execute_distributed_query_sql, DistributedShard, ExchangeTableProvider, IoTDBTableProvider,
    QueryColumnCategory, QueryColumnSpec, QueryDeviceSpec,
};
use iotdb_storage::{DataRegion, DataRegionConfig};
use parking_lot::Mutex;
use tempfile::tempdir;
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

fn make_shard_region(
    dir: &std::path::Path,
    region_id: &str,
    rows: Vec<(i64, &str, &str, f64)>,
) -> (Arc<Mutex<DataRegion>>, Vec<QueryDeviceSpec>) {
    let cfg = DataRegionConfig::new(dir, "distdb", region_id);
    let mut region = DataRegion::open(cfg).unwrap();

    let mut times = Vec::new();
    let mut regs = Vec::new();
    let mut devs = Vec::new();
    let mut temps = Vec::new();
    let mut unique_devs = BTreeMap::new();
    for (t, r, d, v) in rows {
        times.push(t);
        regs.push(Some(TsValue::String(Binary::from(r))));
        devs.push(Some(TsValue::String(Binary::from(d))));
        temps.push(Some(TsValue::Double(v)));
        unique_devs.insert((r.to_string(), d.to_string()), ());
    }

    let node = RelationalInsertTabletNode {
        inner: InsertTabletNode {
            plan_node_id: "0".into(),
            search_index: 0,
            device_path: "sensors".into(),
            schemas: vec![
                MeasurementSchema::new(
                    "region",
                    TSDataType::String,
                    TSEncoding::Plain,
                    CompressionType::Uncompressed,
                    None,
                ),
                MeasurementSchema::new(
                    "dev",
                    TSDataType::String,
                    TSEncoding::Plain,
                    CompressionType::Uncompressed,
                    None,
                ),
                MeasurementSchema::new(
                    "temp",
                    TSDataType::Double,
                    TSEncoding::Plain,
                    CompressionType::Uncompressed,
                    None,
                ),
            ],
            times,
            columns: vec![regs, devs, temps],
            is_aligned: true,
        },
        column_categories: vec![
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Field,
        ],
    };
    region
        .write(&WritePlanNode::RelationalInsertTablet(node))
        .unwrap();
    region.sync_flush().unwrap();

    let dev_specs = unique_devs
        .into_keys()
        .map(|(r, d)| QueryDeviceSpec {
            tag_values: vec![Some(r.clone()), Some(d.clone())],
            attributes: BTreeMap::new(),
            device_id: DeviceID::StringArray(
                StringArrayDeviceID::from_segments(vec![Some("sensors".into()), Some(r), Some(d)])
                    .unwrap(),
            ),
        })
        .collect();
    (Arc::new(Mutex::new(region)), dev_specs)
}

#[tokio::test]
async fn distributed_exchange_query_across_3_datanode_shards() {
    let dir = tempdir().unwrap();
    let cols = vec![
        QueryColumnSpec {
            name: "time".into(),
            data_type: TSDataType::Timestamp,
            category: QueryColumnCategory::Time,
        },
        QueryColumnSpec {
            name: "region".into(),
            data_type: TSDataType::String,
            category: QueryColumnCategory::Tag,
        },
        QueryColumnSpec {
            name: "dev".into(),
            data_type: TSDataType::String,
            category: QueryColumnCategory::Tag,
        },
        QueryColumnSpec {
            name: "temp".into(),
            data_type: TSDataType::Double,
            category: QueryColumnCategory::Field,
        },
    ];

    let (r1, d1) = make_shard_region(
        &dir.path().join("dn1"),
        "1",
        vec![(1000, "us", "d1", 10.0), (2000, "us", "d1", 20.0)],
    );
    let (r2, d2) = make_shard_region(
        &dir.path().join("dn2"),
        "2",
        vec![(1500, "us", "d2", 30.0), (2500, "eu", "d3", 40.0)],
    );
    let (r3, d3) = make_shard_region(
        &dir.path().join("dn3"),
        "3",
        vec![(3000, "eu", "d4", 50.0), (4000, "eu", "d4", 60.0)],
    );

    let shards = vec![
        DistributedShard {
            node_id: 1,
            region_id: 1,
            provider: Arc::new(IoTDBTableProvider::new("sensors", cols.clone(), d1, r1)),
        },
        DistributedShard {
            node_id: 2,
            region_id: 2,
            provider: Arc::new(IoTDBTableProvider::new("sensors", cols.clone(), d2, r2)),
        },
        DistributedShard {
            node_id: 3,
            region_id: 3,
            provider: Arc::new(IoTDBTableProvider::new("sensors", cols, d3, r3)),
        },
    ];
    let exchange = Arc::new(ExchangeTableProvider::new("sensors", shards).unwrap());

    // Distributed GROUP BY across all 3 shards!
    let res = execute_distributed_query_sql(
        "SELECT region, count(temp) AS cnt, sum(temp) AS total, first(temp, time) AS f, last(temp, time) AS l FROM sensors GROUP BY region ORDER BY region ASC",
        vec![("sensors".into(), exchange as Arc<dyn TableProvider>)],
    )
    .await
    .unwrap();

    assert_eq!(res.row_count, 2);
    // eu: 40 + 50 + 60 = 150 (3 rows, first=40, last=60)
    assert_eq!(res.columns[1].values[0], Some(TsValue::Int64(3)));
    assert_eq!(res.columns[2].values[0], Some(TsValue::Double(150.0)));
    assert_eq!(res.columns[3].values[0], Some(TsValue::Double(40.0)));
    assert_eq!(res.columns[4].values[0], Some(TsValue::Double(60.0)));
    // us: 10 (t=1000) + 30 (t=1500) + 20 (t=2000) = 60 (3 rows, first=10, last=20)
    assert_eq!(res.columns[1].values[1], Some(TsValue::Int64(3)));
    assert_eq!(res.columns[2].values[1], Some(TsValue::Double(60.0)));
    assert_eq!(res.columns[3].values[1], Some(TsValue::Double(10.0)));
    assert_eq!(res.columns[4].values[1], Some(TsValue::Double(20.0)));
}
