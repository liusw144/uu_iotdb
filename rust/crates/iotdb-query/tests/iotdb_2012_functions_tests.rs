// M3.1 Acceptance Test Suite:
// 1. Table-model UDAFs: `rate(value, time)`, `irate(value, time)`, `increase(value, time)`,
//    `delta(value, time)` — including monotonic counter resets, NULL filtering, single-point NULL,
//    out-of-order input rows, and 4-arg windowed extrapolation.
// 2. Pure-Rust zero-C-dependency signal processing (`FFT`, `HighPass`, `LowPass`, `XCorr`):
//    - Radix-2 (power-of-2) and Bluestein (arbitrary/prime length) FFT peak frequency & IFFT roundtrip
//    - Composite low+high frequency sine wave attenuation via `LowPass` & `HighPass` in BOTH Tree & Table SQL
//    - Exact `CrossCorrelation.java`-parity numerical assertions for `XCorr` in BOTH Tree & Table SQL

use std::collections::BTreeMap;
use std::f64::consts::PI;
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use iotdb_common::PartialPath;
use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_query::{
    execute_query_with_providers, execute_tree_advanced_query_sql, fft, fft_forward, fft_inverse,
    Complex64, FftResultMode, MapTreeDataSource,
};
use iotdb_schema::{MeasurementSpec, SchemaRegion};
use iotdb_storage::{DataRegion, DataRegionConfig};
use parking_lot::Mutex;
use tempfile::tempdir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;

fn extract_f64(v: &Option<TsValue>) -> Option<f64> {
    match v {
        Some(TsValue::Double(d)) => Some(*d),
        Some(TsValue::Float(f)) => Some(*f as f64),
        Some(TsValue::Int64(i)) => Some(*i as f64),
        Some(TsValue::Int32(i)) => Some(*i as f64),
        _ => None,
    }
}

fn extract_str(v: &Option<TsValue>) -> Option<String> {
    match v {
        Some(TsValue::Text(b)) | Some(TsValue::String(b)) => {
            Some(String::from_utf8_lossy(b.values()).to_string())
        }
        _ => None,
    }
}

#[tokio::test]
async fn table_rate_irate_increase_delta_with_counter_reset_and_nulls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("dev", DataType::Utf8, false),
        Field::new("cnt", DataType::Float64, true),
    ]));

    // Intentionally supply some rows out-of-order to verify timestamp sorting inside accumulators.
    let times = Int64Array::from(vec![
        // d_mono: (0, 10), (2000, 30), (5000, 90)
        5000, 0, 2000,
        // d_reset: (0, 100), (2000, 150), (3000, NULL), (4000, 20) [reset!], (6000, 50)
        0, 2000, 3000, 4000, 6000,
        // d_reset_last: (0, 50), (2000, 80), (4000, 12) [reset on final interval!]
        0, 2000, 4000,
        // d_single: only 1 valid point -> all 4 functions must return NULL
        1000, 2000,
    ]);
    let devs = StringArray::from(vec![
        "d_mono",
        "d_mono",
        "d_mono",
        "d_reset",
        "d_reset",
        "d_reset",
        "d_reset",
        "d_reset",
        "d_reset_last",
        "d_reset_last",
        "d_reset_last",
        "d_single",
        "d_single",
    ]);
    let cnts = Float64Array::from(vec![
        Some(90.0),
        Some(10.0),
        Some(30.0),
        Some(100.0),
        Some(150.0),
        None,
        Some(20.0),
        Some(50.0),
        Some(50.0),
        Some(80.0),
        Some(12.0),
        Some(42.0),
        None,
    ]);

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(times), Arc::new(devs), Arc::new(cnts)],
    )
    .unwrap();
    let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());

    let res = execute_query_with_providers(
        "SELECT dev, increase(cnt, time) AS inc, rate(cnt, time) AS r, irate(cnt, time) AS ir, delta(cnt, time) AS d FROM metrics GROUP BY dev ORDER BY dev ASC",
        vec![("metrics".to_string(), table.clone())],
    )
    .await
    .unwrap();

    assert_eq!(res.row_count, 4);
    type RateMetrics = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);
    let mut by_dev: BTreeMap<String, RateMetrics> = BTreeMap::new();
    for i in 0..res.row_count {
        let dev = extract_str(&res.columns[0].values[i]).unwrap();
        by_dev.insert(
            dev,
            (
                extract_f64(&res.columns[1].values[i]),
                extract_f64(&res.columns[2].values[i]),
                extract_f64(&res.columns[3].values[i]),
                extract_f64(&res.columns[4].values[i]),
            ),
        );
    }

    // d_mono: inc=80, rate=80/5=16, irate=(90-30)/3=20, delta=80
    let (inc, r, ir, d) = by_dev["d_mono"];
    assert!((inc.unwrap() - 80.0).abs() < 1e-9);
    assert!((r.unwrap() - 16.0).abs() < 1e-9);
    assert!((ir.unwrap() - 20.0).abs() < 1e-9);
    assert!((d.unwrap() - 80.0).abs() < 1e-9);

    // d_reset: inc = (150-100) + 20 + (50-20) = 100, rate = 100/6, irate = (50-20)/2 = 15, delta = 50-100 = -50
    let (inc, r, ir, d) = by_dev["d_reset"];
    assert!((inc.unwrap() - 100.0).abs() < 1e-9);
    assert!((r.unwrap() - (100.0 / 6.0)).abs() < 1e-9);
    assert!((ir.unwrap() - 15.0).abs() < 1e-9);
    assert!((d.unwrap() - (-50.0)).abs() < 1e-9);

    // d_reset_last: inc = (80-50) + 12 = 42, rate = 42/4 = 10.5, irate = 12/2 = 6.0, delta = 12-50 = -38
    let (inc, r, ir, d) = by_dev["d_reset_last"];
    assert!((inc.unwrap() - 42.0).abs() < 1e-9);
    assert!((r.unwrap() - 10.5).abs() < 1e-9);
    assert!((ir.unwrap() - 6.0).abs() < 1e-9);
    assert!((d.unwrap() - (-38.0)).abs() < 1e-9);

    // d_single: < 2 valid points -> all NULL
    assert_eq!(by_dev["d_single"], (None, None, None, None));

    // Verify 4-argument windowed extrapolation over [0, 10000] (10s window) on d_mono:
    // raw inc=80 over 5s -> extrapolated over 10s = 160.0, rate = 16.0/s, delta = 160.0
    let w_res = execute_query_with_providers(
        "SELECT increase(cnt, time, 0, 10000), rate(cnt, time, 0, 10000), delta(cnt, time, 0, 10000) FROM metrics WHERE dev = 'd_mono'",
        vec![("metrics".to_string(), table)],
    )
    .await
    .unwrap();
    assert!((extract_f64(&w_res.columns[0].values[0]).unwrap() - 160.0).abs() < 1e-9);
    assert!((extract_f64(&w_res.columns[1].values[0]).unwrap() - 16.0).abs() < 1e-9);
    assert!((extract_f64(&w_res.columns[2].values[0]).unwrap() - 160.0).abs() < 1e-9);
}

#[test]
fn pure_rust_fft_radix2_and_bluestein_peak_frequency_and_roundtrip() {
    // 1. Power-of-2 (N = 128): sine wave at frequency bin k = 7
    let n_pow2 = 128usize;
    let k_pow2 = 7usize;
    let sig_pow2: Vec<f64> = (0..n_pow2)
        .map(|i| (2.0 * PI * (k_pow2 as f64) * (i as f64) / (n_pow2 as f64)).sin())
        .collect();
    let spec_pow2 = fft(&sig_pow2, FftResultMode::Abs, None).unwrap();
    assert_eq!(spec_pow2.len(), n_pow2);
    let (peak_bin, peak_amp) = spec_pow2[..n_pow2 / 2]
        .iter()
        .copied()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    assert_eq!(peak_bin, k_pow2 as i64);
    assert!((peak_amp - (n_pow2 as f64 / 2.0)).abs() < 1e-9);

    // 2. Non-power-of-2 Bluestein (N = 100): cosine wave at frequency bin k = 11
    let n_arb = 100usize;
    let k_arb = 11usize;
    let sig_arb: Vec<f64> = (0..n_arb)
        .map(|i| (2.0 * PI * (k_arb as f64) * (i as f64) / (n_arb as f64)).cos())
        .collect();
    let spec_arb = fft(&sig_arb, FftResultMode::Abs, None).unwrap();
    assert_eq!(spec_arb.len(), n_arb);
    let (peak_bin_arb, peak_amp_arb) = spec_arb[..n_arb / 2]
        .iter()
        .copied()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    assert_eq!(peak_bin_arb, k_arb as i64);
    assert!((peak_amp_arb - (n_arb as f64 / 2.0)).abs() < 1e-8);

    // 3. Prime-length Bluestein (N = 127) exact forward -> inverse FFT roundtrip
    let n_prime = 127usize;
    let complex_in: Vec<Complex64> = (0..n_prime)
        .map(|i| Complex64::new(((i as f64) * 0.37).sin(), ((i as f64) * 0.19).cos()))
        .collect();
    let recovered = fft_inverse(&fft_forward(&complex_in));
    for (orig, rec) in complex_in.iter().zip(recovered.iter()) {
        assert!((orig.re - rec.re).abs() < 1e-9);
        assert!((orig.im - rec.im).abs() < 1e-9);
    }

    // 4. Energy compression retains peak bin + tail length marker
    let compressed = fft(&sig_pow2, FftResultMode::Abs, Some(0.95)).unwrap();
    assert!(compressed.len() < n_pow2);
    assert!(compressed.iter().any(|&(bin, _)| bin == k_pow2 as i64));
    assert_eq!(compressed.last().unwrap().0, (n_pow2 - 1) as i64);
}

#[tokio::test]
async fn highpass_lowpass_fft_and_xcorr_end_to_end_tree_and_table_sql() {
    let dir = tempdir().unwrap();
    let schema = SchemaRegion::new_in_memory();
    schema
        .create_database(&PartialPath::parse("root.sig").unwrap(), None)
        .unwrap();
    for name in ["comp", "s1", "s2"] {
        schema
            .create_timeseries(
                &PartialPath::parse(&format!("root.sig.d1.{name}")).unwrap(),
                MeasurementSpec {
                    name: name.to_string(),
                    data_type: TSDataType::Double,
                    encoding: TSEncoding::Plain,
                    compressor: CompressionType::Uncompressed,
                    tags: BTreeMap::new(),
                    attributes: BTreeMap::new(),
                    alias: None,
                },
            )
            .unwrap();
    }

    let cfg = DataRegionConfig::new(dir.path(), "root.sig", "0");
    let region = Arc::new(Mutex::new(DataRegion::open(cfg).unwrap()));

    // Composite 128-point signal:
    //   low-freq  = 10.0 * sin(2*pi * 3  * n / 128)  (w = 3/64  ~ 0.047)
    //   high-freq =  5.0 * sin(2*pi * 40 * n / 128)  (w = 40/64 = 0.625)
    let n = 128usize;
    let mut low_truth = Vec::with_capacity(n);
    let mut high_truth = Vec::with_capacity(n);
    let mut comp_vals = Vec::with_capacity(n);
    let mut times = Vec::with_capacity(n);
    for i in 0..n {
        let low = 10.0 * (2.0 * PI * 3.0 * (i as f64) / (n as f64)).sin();
        let high = 5.0 * (2.0 * PI * 40.0 * (i as f64) / (n as f64)).sin();
        let c = low + high;
        low_truth.push(low);
        high_truth.push(high);
        comp_vals.push(c);
        times.push((i as i64) * 10);
        let ms = MeasurementSchema::new(
            "comp".to_string(),
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        );
        region
            .lock()
            .write(&WritePlanNode::InsertRow(InsertRowNode {
                plan_node_id: "0".into(),
                search_index: 0,
                time: (i as i64) * 10,
                device_path: "root.sig.d1".into(),
                schemas: vec![ms],
                values: vec![Some(TsValue::Double(c))],
                is_aligned: false,
            }))
            .unwrap();
    }

    // Populate s1 = [1, 2, 3, 4], s2 = [4, 3, 2, 1] for exact XCorr verification
    let x1 = [1.0f64, 2.0, 3.0, 4.0];
    let x2 = [4.0f64, 3.0, 2.0, 1.0];
    for i in 0..4 {
        let ms1 = MeasurementSchema::new(
            "s1".to_string(),
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        );
        let ms2 = MeasurementSchema::new(
            "s2".to_string(),
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        );
        region
            .lock()
            .write(&WritePlanNode::InsertRow(InsertRowNode {
                plan_node_id: "0".into(),
                search_index: 0,
                time: (i as i64) * 100,
                device_path: "root.sig.d1".into(),
                schemas: vec![ms1, ms2],
                values: vec![Some(TsValue::Double(x1[i])), Some(TsValue::Double(x2[i]))],
                is_aligned: false,
            }))
            .unwrap();
    }

    let mut source = MapTreeDataSource::default();
    source.regions.insert("root.sig".to_string(), region);

    // --- Tree SQL: LowPass('wpass'='0.25') isolates low-freq & kills high-freq ---
    let tree_lp = execute_tree_advanced_query_sql(
        "SELECT LOWPASS(comp, 'wpass'='0.25') FROM root.sig.d1",
        &schema,
        &source,
        None,
    )
    .unwrap();
    assert_eq!(tree_lp.row_count, n);
    let lp_err: f64 = (0..n)
        .map(|i| (extract_f64(&tree_lp.columns[1].values[i]).unwrap() - low_truth[i]).abs())
        .fold(0.0, f64::max);
    assert!(
        lp_err < 1e-8,
        "Tree LowPass max error against low-freq ground truth too high: {lp_err}"
    );

    // --- Tree SQL: HighPass('wpass'='0.25') isolates high-freq & kills low-freq ---
    let tree_hp = execute_tree_advanced_query_sql(
        "SELECT HIGHPASS(comp, 'wpass'='0.25') FROM root.sig.d1",
        &schema,
        &source,
        None,
    )
    .unwrap();
    assert_eq!(tree_hp.row_count, n);
    let hp_err: f64 = (0..n)
        .map(|i| (extract_f64(&tree_hp.columns[1].values[i]).unwrap() - high_truth[i]).abs())
        .fold(0.0, f64::max);
    assert!(
        hp_err < 1e-8,
        "Tree HighPass max error against high-freq ground truth too high: {hp_err}"
    );

    // --- Tree SQL: FFT(comp, 'result'='abs') detects peaks at k=3 (amp=640) and k=40 (amp=320) ---
    let tree_fft = execute_tree_advanced_query_sql(
        "SELECT FFT(comp, 'result'='abs') FROM root.sig.d1",
        &schema,
        &source,
        None,
    )
    .unwrap();
    assert_eq!(tree_fft.row_count, n);
    let bin3 = extract_f64(&tree_fft.columns[1].values[3]).unwrap();
    let bin40 = extract_f64(&tree_fft.columns[1].values[40]).unwrap();
    let bin10 = extract_f64(&tree_fft.columns[1].values[10]).unwrap();
    assert!((bin3 - 640.0).abs() < 1e-7, "expected bin3=640, got {bin3}");
    assert!(
        (bin40 - 320.0).abs() < 1e-7,
        "expected bin40=320, got {bin40}"
    );
    assert!(
        bin10 < 1e-7,
        "expected noise floor ~0 at bin10, got {bin10}"
    );

    // --- Tree SQL: XCorr(s1, s2) exact CrossCorrelation.java numerical verification ---
    // Expected for x1=[1,2,3,4], x2=[4,3,2,1]:
    // shift=1..=4:
    //   shift=1: (1*1)/1 = 1.0
    //   shift=2: (1*2 + 2*1)/2 = 2.0
    //   shift=3: (1*3 + 2*2 + 3*1)/3 = 10/3
    //   shift=4: (1*4 + 2*3 + 3*2 + 4*1)/4 = 20/4 = 5.0
    // shift=1..4:
    //   shift=1: (2*4 + 3*3 + 4*2)/4 = 25/4 = 6.25
    //   shift=2: (3*4 + 4*3)/4 = 24/4 = 6.0
    //   shift=3: (4*4)/4 = 16/4 = 4.0
    let expected_xcorr = [1.0, 2.0, 10.0 / 3.0, 5.0, 6.25, 6.0, 4.0];
    let tree_xc = execute_tree_advanced_query_sql(
        "SELECT XCORR(s1, s2) FROM root.sig.d1",
        &schema,
        &source,
        None,
    )
    .unwrap();
    assert_eq!(tree_xc.row_count, 7);
    for (i, &exp) in expected_xcorr.iter().enumerate() {
        let got = extract_f64(&tree_xc.columns[1].values[i]).unwrap();
        assert!(
            (got - exp).abs() < 1e-12,
            "Tree XCorr[{i}]: got {got}, expected {exp}"
        );
    }

    // --- Table SQL verification for FFT, LowPass, HighPass, and XCorr ---
    let tbl_schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("comp", DataType::Float64, false),
    ]));
    let tbl_batch = RecordBatch::try_new(
        Arc::clone(&tbl_schema),
        vec![
            Arc::new(Int64Array::from(times)),
            Arc::new(Float64Array::from(comp_vals)),
        ],
    )
    .unwrap();
    let sig_tbl = Arc::new(MemTable::try_new(tbl_schema, vec![vec![tbl_batch]]).unwrap());

    let tbl_fft = execute_query_with_providers(
        "SELECT FFT(comp, 'result'='abs') AS mag FROM sig_tbl",
        vec![("sig_tbl".to_string(), sig_tbl.clone())],
    )
    .await
    .unwrap();
    assert_eq!(tbl_fft.row_count, n);
    assert_eq!(tbl_fft.columns[1].name, "mag");
    assert!((extract_f64(&tbl_fft.columns[1].values[3]).unwrap() - 640.0).abs() < 1e-7);
    assert!((extract_f64(&tbl_fft.columns[1].values[40]).unwrap() - 320.0).abs() < 1e-7);

    let tbl_lp = execute_query_with_providers(
        "SELECT LOWPASS(comp, 0.25) AS lp FROM sig_tbl",
        vec![("sig_tbl".to_string(), sig_tbl.clone())],
    )
    .await
    .unwrap();
    assert_eq!(tbl_lp.row_count, n);
    let tbl_lp_err: f64 = (0..n)
        .map(|i| (extract_f64(&tbl_lp.columns[1].values[i]).unwrap() - low_truth[i]).abs())
        .fold(0.0, f64::max);
    assert!(tbl_lp_err < 1e-8);

    let tbl_hp = execute_query_with_providers(
        "SELECT HIGHPASS(comp, 'wpass'='0.25') AS hp FROM sig_tbl",
        vec![("sig_tbl".to_string(), sig_tbl)],
    )
    .await
    .unwrap();
    assert_eq!(tbl_hp.row_count, n);
    let tbl_hp_err: f64 = (0..n)
        .map(|i| (extract_f64(&tbl_hp.columns[1].values[i]).unwrap() - high_truth[i]).abs())
        .fold(0.0, f64::max);
    assert!(tbl_hp_err < 1e-8);

    let pair_schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("s1", DataType::Float64, false),
        Field::new("s2", DataType::Float64, false),
    ]));
    let pair_batch = RecordBatch::try_new(
        Arc::clone(&pair_schema),
        vec![
            Arc::new(Int64Array::from(vec![0, 100, 200, 300])),
            Arc::new(Float64Array::from(x1.to_vec())),
            Arc::new(Float64Array::from(x2.to_vec())),
        ],
    )
    .unwrap();
    let pair_tbl = Arc::new(MemTable::try_new(pair_schema, vec![vec![pair_batch]]).unwrap());
    let tbl_xc = execute_query_with_providers(
        "SELECT XCORR(s1, s2) AS xc FROM pair_tbl",
        vec![("pair_tbl".to_string(), pair_tbl)],
    )
    .await
    .unwrap();
    assert_eq!(tbl_xc.row_count, 7);
    assert_eq!(tbl_xc.columns[1].name, "xc");
    for (i, &exp) in expected_xcorr.iter().enumerate() {
        let got = extract_f64(&tbl_xc.columns[1].values[i]).unwrap();
        assert!((got - exp).abs() < 1e-12);
    }
}
