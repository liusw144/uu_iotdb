// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/metadata/TableMetadataImpl.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/udf/builtin/relational/TableBuiltinScalarFunction.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/udf/builtin/relational/TableBuiltinAggregationFunction.java

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::builder::Int64Builder;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray,
};
use arrow_schema::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    create_udaf, create_udf, Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Signature,
    TypeSignature, Volatility,
};
use datafusion::prelude::SessionContext;

/// Register all IoTDB 2.0.12 table-model built-in scalar & aggregate functions into `ctx`.
pub fn register_iotdb_functions(ctx: &SessionContext) {
    // Scalar UDFs
    ctx.register_udf(make_date_bin_udf());
    ctx.register_udf(make_now_udf());
    ctx.register_udf(make_iotdb_round_udf());

    // Aggregate UDAFs
    ctx.register_udaf(make_iotdb_sum_udaf());
    ctx.register_udaf(make_count_if_udaf());
    ctx.register_udaf(make_extreme_udaf());
    ctx.register_udaf(make_variance_udaf());
    ctx.register_udaf(make_mode_udaf());
    ctx.register_udaf(make_first_last_by_udaf("first", true));
    ctx.register_udaf(make_first_last_by_udaf("last", false));
    ctx.register_udaf(make_first_last_by_udaf("first_by", true));
    ctx.register_udaf(make_first_last_by_udaf("last_by", false));

    // IoTDB 2.0.12 rate / counter / gauge aggregation UDAFs (M3.1)
    ctx.register_udaf(AggregateUDF::from(RateCounterUdaf::new(
        RateCounterKind::Rate,
    )));
    ctx.register_udaf(AggregateUDF::from(RateCounterUdaf::new(
        RateCounterKind::IRate,
    )));
    ctx.register_udaf(AggregateUDF::from(RateCounterUdaf::new(
        RateCounterKind::Increase,
    )));
    ctx.register_udaf(AggregateUDF::from(RateCounterUdaf::new(
        RateCounterKind::Delta,
    )));
}

/// Parse an IoTDB duration literal such as `"5s"`, `"100ms"`, `"1h30m"`, `"1d"`, `"1w"` into milliseconds.
pub fn parse_iotdb_duration_ms(raw: &str) -> DfResult<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(DataFusionError::Execution("empty duration literal".into()));
    }
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut total_ms: i64 = 0;

    while i < n {
        let num_start = i;
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start {
            return Err(DataFusionError::Execution(format!(
                "invalid duration literal: '{s}'"
            )));
        }
        let val: i64 = s[num_start..i]
            .parse()
            .map_err(|e| DataFusionError::Execution(format!("invalid duration number: {e}")))?;

        let unit_start = i;
        while i < n && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = s[unit_start..i].to_ascii_lowercase();
        let mult: i64 = match unit.as_str() {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 7 * 86_400_000,
            "mo" => 30 * 86_400_000,
            "y" => 365 * 86_400_000,
            "us" => 0,
            "ns" => 0,
            other => {
                return Err(DataFusionError::Execution(format!(
                    "unsupported duration unit '{other}' in '{s}'"
                )));
            }
        };
        total_ms = total_ms.saturating_add(val.saturating_mul(mult));
    }

    if total_ms <= 0 {
        return Err(DataFusionError::Execution(format!(
            "duration must be positive, got '{s}'"
        )));
    }
    Ok(total_ms)
}

// ---------------------------------------------------------------------------
// Scalar UDFs: date_bin, now
// ---------------------------------------------------------------------------

fn make_date_bin_udf() -> datafusion::logical_expr::ScalarUDF {
    let fun = Arc::new(|args: &[ColumnarValue]| -> DfResult<ColumnarValue> {
        if args.len() < 2 || args.len() > 3 {
            return Err(DataFusionError::Execution(
                "date_bin expects 2 or 3 arguments: date_bin(interval, source [, origin])".into(),
            ));
        }

        let interval_str = match &args[0] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(s)))
            | ColumnarValue::Scalar(ScalarValue::Utf8View(Some(s))) => s.clone(),
            ColumnarValue::Array(arr) => {
                let sa = arr.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Execution("date_bin interval must be string".into())
                })?;
                if sa.is_empty() || sa.is_null(0) {
                    return Err(DataFusionError::Execution(
                        "date_bin interval is null".into(),
                    ));
                }
                sa.value(0).to_string()
            }
            _ => {
                return Err(DataFusionError::Execution(
                    "date_bin interval must be a string literal".into(),
                ));
            }
        };
        let bin_ms = parse_iotdb_duration_ms(&interval_str)?;

        let origin_ms = if args.len() == 3 {
            match &args[2] {
                ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => *v,
                ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => *v as i64,
                ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(Some(v), _)) => *v,
                _ => 0,
            }
        } else {
            0
        };

        match &args[1] {
            ColumnarValue::Scalar(sv) => {
                let v = scalar_to_i64(sv)?;
                let binned = v.map(|t| origin_ms + (t - origin_ms).div_euclid(bin_ms) * bin_ms);
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(binned)))
            }
            ColumnarValue::Array(arr) => {
                let i64_arr = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "date_bin source must be Int64/TIMESTAMP, got {:?}",
                        arr.data_type()
                    ))
                })?;
                let mut builder = Int64Builder::with_capacity(i64_arr.len());
                for i in 0..i64_arr.len() {
                    if i64_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let t = i64_arr.value(i);
                        builder
                            .append_value(origin_ms + (t - origin_ms).div_euclid(bin_ms) * bin_ms);
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
        }
    });

    create_udf(
        "date_bin",
        vec![DataType::Utf8, DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        fun,
    )
}

fn make_now_udf() -> datafusion::logical_expr::ScalarUDF {
    let fun = Arc::new(|_args: &[ColumnarValue]| -> DfResult<ColumnarValue> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(now_ms))))
    });
    create_udf("now", vec![], DataType::Int64, Volatility::Volatile, fun)
}

/// IoTDB `round(x)` uses Java `Math.rint` / `floor(x + 0.5)` half-up semantics (`round(-10.5) == -10.0`).
fn make_iotdb_round_udf() -> datafusion::logical_expr::ScalarUDF {
    let fun = Arc::new(|args: &[ColumnarValue]| -> DfResult<ColumnarValue> {
        match &args[0] {
            ColumnarValue::Scalar(ScalarValue::Float64(v)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(v.map(|x| (x + 0.5).floor())),
            )),
            ColumnarValue::Array(arr) => {
                let fa = arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| DataFusionError::Execution("round expects Float64".into()))?;
                let mut b = arrow_array::builder::Float64Builder::with_capacity(fa.len());
                for i in 0..fa.len() {
                    if fa.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value((fa.value(i) + 0.5).floor());
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(b.finish())))
            }
            other => Err(DataFusionError::Execution(format!(
                "round unsupported input: {other:?}"
            ))),
        }
    });
    create_udf(
        "round",
        vec![DataType::Float64],
        DataType::Float64,
        Volatility::Immutable,
        fun,
    )
}

// ---------------------------------------------------------------------------
// Aggregate UDAFs: sum (DOUBLE), count_if, extreme, variance, mode, first/last/first_by/last_by
// ---------------------------------------------------------------------------

/// IoTDB `sum(x)` always returns `DOUBLE` even for integer inputs.
#[derive(Debug, Default)]
struct IoTDBSumAcc {
    sum: f64,
    has_val: bool,
}

impl Accumulator for IoTDBSumAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if let Some(v) = array_elem_as_f64(arr.as_ref(), i)? {
                self.sum += v;
                self.has_val = true;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.has_val.then_some(self.sum)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.has_val.then_some(self.sum))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let arr = states[0].as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                self.sum += arr.value(i);
                self.has_val = true;
            }
        }
        Ok(())
    }
}

fn make_iotdb_sum_udaf() -> datafusion::logical_expr::AggregateUDF {
    create_udaf(
        "sum",
        vec![DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(IoTDBSumAcc::default()))),
        Arc::new(vec![DataType::Float64]),
    )
}

#[derive(Debug, Default)]
struct CountIfAcc {
    count: i64,
}

impl Accumulator for CountIfAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let arr = values[0]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Execution("count_if expects BOOLEAN".into()))?;
        for i in 0..arr.len() {
            if !arr.is_null(i) && arr.value(i) {
                self.count += 1;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.count)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.count))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let arr = states[0].as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                self.count += arr.value(i);
            }
        }
        Ok(())
    }
}

fn make_count_if_udaf() -> datafusion::logical_expr::AggregateUDF {
    create_udaf(
        "count_if",
        vec![DataType::Boolean],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(CountIfAcc::default()))),
        Arc::new(vec![DataType::Int64]),
    )
}

#[derive(Debug, Default)]
struct ExtremeAcc {
    val: Option<f64>,
}

impl ExtremeAcc {
    fn update_val(&mut self, v: f64) {
        if v.is_nan() {
            return;
        }
        match self.val {
            None => self.val = Some(v),
            Some(cur) => {
                if v.abs() > cur.abs() || (v.abs() == cur.abs() && v > cur) {
                    self.val = Some(v);
                }
            }
        }
    }
}

impl Accumulator for ExtremeAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if let Some(v) = array_elem_as_f64(arr.as_ref(), i)? {
                self.update_val(v);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.val))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.val)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let arr = states[0].as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                self.update_val(arr.value(i));
            }
        }
        Ok(())
    }
}

fn make_extreme_udaf() -> datafusion::logical_expr::AggregateUDF {
    create_udaf(
        "extreme",
        vec![DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(ExtremeAcc::default()))),
        Arc::new(vec![DataType::Float64]),
    )
}

#[derive(Debug, Default)]
struct VarianceAcc {
    count: i64,
    sum: f64,
    sum_sq: f64,
}

impl Accumulator for VarianceAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if let Some(v) = array_elem_as_f64(arr.as_ref(), i)? {
                self.count += 1;
                self.sum += v;
                self.sum_sq += v * v;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        if self.count <= 1 {
            return Ok(ScalarValue::Float64(None));
        }
        let n = self.count as f64;
        let mean = self.sum / n;
        let var = ((self.sum_sq - n * mean * mean) / (n - 1.0)).max(0.0);
        Ok(ScalarValue::Float64(Some(var)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Int64(Some(self.count)),
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Float64(Some(self.sum_sq)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let cnts = states[0].as_any().downcast_ref::<Int64Array>().unwrap();
        let sums = states[1].as_any().downcast_ref::<Float64Array>().unwrap();
        let sqs = states[2].as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..cnts.len() {
            if !cnts.is_null(i) {
                self.count += cnts.value(i);
                self.sum += sums.value(i);
                self.sum_sq += sqs.value(i);
            }
        }
        Ok(())
    }
}

fn make_variance_udaf() -> datafusion::logical_expr::AggregateUDF {
    create_udaf(
        "variance",
        vec![DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(VarianceAcc::default()))),
        Arc::new(vec![DataType::Int64, DataType::Float64, DataType::Float64]),
    )
}

#[derive(Debug, Default)]
struct ModeAcc {
    counts: HashMap<String, usize>,
}

impl Accumulator for ModeAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let arr = values[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Execution("mode expects string".into()))?;
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                *self.counts.entry(arr.value(i).to_string()).or_insert(0) += 1;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let best = self
            .counts
            .iter()
            .max_by(|(k1, c1), (k2, c2)| c1.cmp(c2).then_with(|| k2.cmp(k1)))
            .map(|(k, _)| k.clone());
        Ok(ScalarValue::Utf8(best))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.counts.len() * 32
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        let encoded = serde_json::to_string(&self.counts)
            .map_err(|e| DataFusionError::Execution(format!("mode state serialize error: {e}")))?;
        Ok(vec![ScalarValue::Utf8(Some(encoded))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let arr = states[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Execution("mode merge state expects string".into()))?;
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let raw = arr.value(i);
            if let Ok(map) = serde_json::from_str::<HashMap<String, usize>>(raw) {
                for (k, c) in map {
                    *self.counts.entry(k).or_insert(0) += c;
                }
            } else {
                // Backward-compatible fallback if a single raw value is ever passed
                *self.counts.entry(raw.to_string()).or_insert(0) += 1;
            }
        }
        Ok(())
    }
}

fn make_mode_udaf() -> datafusion::logical_expr::AggregateUDF {
    create_udaf(
        "mode",
        vec![DataType::Utf8],
        Arc::new(DataType::Utf8),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(ModeAcc::default()))),
        Arc::new(vec![DataType::Utf8]),
    )
}

/// Generic `first(val, time)` / `last(val, time)` / `first_by(val, order)` / `last_by(val, order)`
/// accumulator operating over `(Float64, Int64)` (DataFusion auto-coerces INT32/INT64/FLOAT -> Float64).
#[derive(Debug)]
struct FirstLastByAcc {
    is_first: bool,
    best_order: Option<i64>,
    best_val: Option<f64>,
}

impl FirstLastByAcc {
    fn new(is_first: bool) -> Self {
        Self {
            is_first,
            best_order: None,
            best_val: None,
        }
    }

    fn update_pair(&mut self, val: f64, order: i64) {
        let replace = match self.best_order {
            None => true,
            Some(cur) => {
                if self.is_first {
                    order < cur
                } else {
                    order > cur
                }
            }
        };
        if replace {
            self.best_order = Some(order);
            self.best_val = Some(val);
        }
    }
}

impl Accumulator for FirstLastByAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let vals = &values[0];
        let orders = values[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Execution("first/last order column must be Int64/TIMESTAMP".into())
            })?;
        for i in 0..vals.len() {
            if !orders.is_null(i) {
                if let Some(v) = array_elem_as_f64(vals.as_ref(), i)? {
                    self.update_pair(v, orders.value(i));
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.best_val))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(self.best_val),
            ScalarValue::Int64(self.best_order),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let vals = states[0].as_any().downcast_ref::<Float64Array>().unwrap();
        let orders = states[1].as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..vals.len() {
            if !vals.is_null(i) && !orders.is_null(i) {
                self.update_pair(vals.value(i), orders.value(i));
            }
        }
        Ok(())
    }
}

fn make_first_last_by_udaf(name: &str, is_first: bool) -> datafusion::logical_expr::AggregateUDF {
    let sig = Signature::exact(
        vec![DataType::Float64, DataType::Int64],
        Volatility::Immutable,
    );
    let _ = sig;
    create_udaf(
        name,
        vec![DataType::Float64, DataType::Int64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(move |_| Ok(Box::new(FirstLastByAcc::new(is_first)))),
        Arc::new(vec![DataType::Float64, DataType::Int64]),
    )
}

// ---------------------------------------------------------------------------
// IoTDB 2.0.12 Rate / Counter / Gauge UDAFs: rate, irate, increase, delta (M3.1)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RateCounterKind {
    Rate,
    IRate,
    Increase,
    Delta,
}

impl RateCounterKind {
    fn name(self) -> &'static str {
        match self {
            Self::Rate => "rate",
            Self::IRate => "irate",
            Self::Increase => "increase",
            Self::Delta => "delta",
        }
    }
}

#[derive(Debug)]
struct RateCounterUdaf {
    kind: RateCounterKind,
    signature: Signature,
}

impl RateCounterUdaf {
    fn new(kind: RateCounterKind) -> Self {
        let signatures = match kind {
            RateCounterKind::IRate => vec![TypeSignature::Exact(vec![
                DataType::Float64,
                DataType::Int64,
            ])],
            RateCounterKind::Rate | RateCounterKind::Increase | RateCounterKind::Delta => vec![
                TypeSignature::Exact(vec![DataType::Float64, DataType::Int64]),
                TypeSignature::Exact(vec![
                    DataType::Float64,
                    DataType::Int64,
                    DataType::Int64,
                    DataType::Int64,
                ]),
            ],
        };
        Self {
            kind,
            signature: Signature::one_of(signatures, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for RateCounterUdaf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Float64)
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(RateCounterAcc::new(self.kind)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<arrow_schema::Field>> {
        Ok(vec![
            arrow_schema::Field::new(format!("{}_points", args.name), DataType::Binary, true),
            arrow_schema::Field::new(format!("{}_wstart", args.name), DataType::Int64, true),
            arrow_schema::Field::new(format!("{}_wend", args.name), DataType::Int64, true),
        ])
    }
}

#[derive(Debug)]
struct RateCounterAcc {
    kind: RateCounterKind,
    points: Vec<(i64, f64)>,
    window_start: Option<i64>,
    window_end: Option<i64>,
}

impl RateCounterAcc {
    fn new(kind: RateCounterKind) -> Self {
        Self {
            kind,
            points: Vec::new(),
            window_start: None,
            window_end: None,
        }
    }

    fn encode_points(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.points.len() * 16);
        for &(t, v) in &self.points {
            buf.extend_from_slice(&t.to_le_bytes());
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf
    }

    fn decode_and_extend(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks_exact(16) {
            let t = i64::from_le_bytes(chunk[0..8].try_into().unwrap());
            let v = f64::from_le_bytes(chunk[8..16].try_into().unwrap());
            self.points.push((t, v));
        }
    }

    fn evaluate_sorted(&self) -> Option<f64> {
        if self.points.len() < 2 {
            return None;
        }
        let mut pts = self.points.clone();
        pts.sort_by_key(|&(t, _)| t);

        let n = pts.len();
        let (t_first, v_first) = pts[0];
        let (t_last, v_last) = pts[n - 1];

        match self.kind {
            RateCounterKind::IRate => {
                let (t_prev, v_prev) = pts[n - 2];
                let dt_ms = t_last.saturating_sub(t_prev);
                if dt_ms <= 0 {
                    return None;
                }
                // Monotonic non-negative counter reset: if v_last < v_prev, counter reset to 0.
                let dv = if v_last >= v_prev {
                    v_last - v_prev
                } else {
                    v_last.max(0.0)
                };
                Some(dv / (dt_ms as f64 / 1000.0))
            }
            RateCounterKind::Increase | RateCounterKind::Rate => {
                let mut total_inc = 0.0;
                for w in pts.windows(2) {
                    let v_prev = w[0].1;
                    let v_cur = w[1].1;
                    if v_cur >= v_prev {
                        total_inc += v_cur - v_prev;
                    } else {
                        // Monotonic non-negative counter reset: add post-reset value.
                        total_inc += v_cur.max(0.0);
                    }
                }
                let dt_ms = t_last.saturating_sub(t_first);
                if let (Some(ws), Some(we)) = (self.window_start, self.window_end) {
                    let win_ms = we.saturating_sub(ws);
                    if win_ms <= 0 || dt_ms <= 0 {
                        return None;
                    }
                    let scaled_inc = total_inc * (win_ms as f64 / dt_ms as f64);
                    if self.kind == RateCounterKind::Increase {
                        Some(scaled_inc)
                    } else {
                        Some(scaled_inc / (win_ms as f64 / 1000.0))
                    }
                } else if self.kind == RateCounterKind::Increase {
                    Some(total_inc)
                } else {
                    if dt_ms <= 0 {
                        return None;
                    }
                    Some(total_inc / (dt_ms as f64 / 1000.0))
                }
            }
            RateCounterKind::Delta => {
                let raw_delta = v_last - v_first;
                if let (Some(ws), Some(we)) = (self.window_start, self.window_end) {
                    let win_ms = we.saturating_sub(ws);
                    let dt_ms = t_last.saturating_sub(t_first);
                    if win_ms <= 0 || dt_ms <= 0 {
                        return None;
                    }
                    Some(raw_delta * (win_ms as f64 / dt_ms as f64))
                } else {
                    Some(raw_delta)
                }
            }
        }
    }
}

impl Accumulator for RateCounterAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let vals = &values[0];
        let times = &values[1];
        for i in 0..vals.len() {
            if let (Some(v), Some(t)) = (
                array_elem_as_f64(vals.as_ref(), i)?,
                array_elem_as_i64(times.as_ref(), i)?,
            ) {
                if v.is_finite() {
                    self.points.push((t, v));
                }
            }
            if values.len() >= 4 {
                if self.window_start.is_none() {
                    self.window_start = array_elem_as_i64(values[2].as_ref(), i)?;
                }
                if self.window_end.is_none() {
                    self.window_end = array_elem_as_i64(values[3].as_ref(), i)?;
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.evaluate_sorted()))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.points.len() * std::mem::size_of::<(i64, f64)>()
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Binary(Some(self.encode_points())),
            ScalarValue::Int64(self.window_start),
            ScalarValue::Int64(self.window_end),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let pts_arr = states[0]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Execution("invalid rate state binary".into()))?;
        let ws_arr = states[1].as_any().downcast_ref::<Int64Array>().unwrap();
        let we_arr = states[2].as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..pts_arr.len() {
            if !pts_arr.is_null(i) {
                self.decode_and_extend(pts_arr.value(i));
            }
            if self.window_start.is_none() && !ws_arr.is_null(i) {
                self.window_start = Some(ws_arr.value(i));
            }
            if self.window_end.is_none() && !we_arr.is_null(i) {
                self.window_end = Some(we_arr.value(i));
            }
        }
        Ok(())
    }
}

fn array_elem_as_i64(arr: &dyn Array, i: usize) -> DfResult<Option<i64>> {
    if arr.is_null(i) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Int64 => Ok(Some(
            arr.as_any().downcast_ref::<Int64Array>().unwrap().value(i),
        )),
        DataType::Int32 => Ok(Some(
            arr.as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .value(i) as i64,
        )),
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => Ok(Some(
            arr.as_any()
                .downcast_ref::<arrow_array::TimestampMillisecondArray>()
                .unwrap()
                .value(i),
        )),
        other => Err(DataFusionError::Execution(format!(
            "expected Int64/TIMESTAMP column, got {other:?}"
        ))),
    }
}

fn scalar_to_i64(sv: &ScalarValue) -> DfResult<Option<i64>> {
    match sv {
        ScalarValue::Int64(v) => Ok(*v),
        ScalarValue::Int32(v) => Ok(v.map(|x| x as i64)),
        ScalarValue::TimestampMillisecond(v, _) => Ok(*v),
        ScalarValue::Null => Ok(None),
        other => Err(DataFusionError::Execution(format!(
            "expected integer/timestamp, got {other:?}"
        ))),
    }
}

fn array_elem_as_f64(arr: &dyn Array, i: usize) -> DfResult<Option<f64>> {
    if arr.is_null(i) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Float64 => Ok(Some(
            arr.as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(i),
        )),
        DataType::Float32 => Ok(Some(
            arr.as_any()
                .downcast_ref::<arrow_array::Float32Array>()
                .unwrap()
                .value(i) as f64,
        )),
        DataType::Int64 => Ok(Some(
            arr.as_any().downcast_ref::<Int64Array>().unwrap().value(i) as f64,
        )),
        DataType::Int32 => Ok(Some(
            arr.as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .value(i) as f64,
        )),
        other => Err(DataFusionError::Execution(format!(
            "expected numeric column, got {other:?}"
        ))),
    }
}
