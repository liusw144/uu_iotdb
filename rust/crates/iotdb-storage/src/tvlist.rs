// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/TVList.java#TVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/IntTVList.java#IntTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/LongTVList.java#LongTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/FloatTVList.java#FloatTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/DoubleTVList.java#DoubleTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/BooleanTVList.java#BooleanTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/BinaryTVList.java#BinaryTVList
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/utils/datastructure/AlignedTVList.java#AlignedTVList

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

/// Columnar primitive storage backing [`TVList`] and [`AlignedTVList`].
#[derive(Debug, Clone)]
enum TypedColumn {
    Boolean(Vec<bool>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float(Vec<f32>),
    Double(Vec<f64>),
    Binary(Vec<Binary>),
}

impl TypedColumn {
    fn new(data_type: TSDataType) -> Result<Self> {
        match data_type {
            TSDataType::Boolean => Ok(Self::Boolean(Vec::new())),
            TSDataType::Int32 | TSDataType::Date => Ok(Self::Int32(Vec::new())),
            TSDataType::Int64 | TSDataType::Timestamp => Ok(Self::Int64(Vec::new())),
            TSDataType::Float => Ok(Self::Float(Vec::new())),
            TSDataType::Double => Ok(Self::Double(Vec::new())),
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                Ok(Self::Binary(Vec::new()))
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported TVList data type: {other:?}"),
            )),
        }
    }

    fn new_with_defaults(data_type: TSDataType, len: usize) -> Result<Self> {
        match data_type {
            TSDataType::Boolean => Ok(Self::Boolean(vec![false; len])),
            TSDataType::Int32 | TSDataType::Date => Ok(Self::Int32(vec![0; len])),
            TSDataType::Int64 | TSDataType::Timestamp => Ok(Self::Int64(vec![0; len])),
            TSDataType::Float => Ok(Self::Float(vec![0.0; len])),
            TSDataType::Double => Ok(Self::Double(vec![0.0; len])),
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                Ok(Self::Binary(vec![Binary::default(); len]))
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported TVList data type: {other:?}"),
            )),
        }
    }

    fn push_default(&mut self) {
        match self {
            Self::Boolean(v) => v.push(false),
            Self::Int32(v) => v.push(0),
            Self::Int64(v) => v.push(0),
            Self::Float(v) => v.push(0.0),
            Self::Double(v) => v.push(0.0),
            Self::Binary(v) => v.push(Binary::default()),
        }
    }

    fn push_value(&mut self, data_type: TSDataType, val: &TsValue) -> Result<usize> {
        match (self, data_type, val) {
            (Self::Boolean(v), TSDataType::Boolean, TsValue::Boolean(b)) => {
                v.push(*b);
                Ok(1)
            }
            (Self::Int32(v), TSDataType::Int32, TsValue::Int32(x))
            | (Self::Int32(v), TSDataType::Date, TsValue::Date(x))
            | (Self::Int32(v), TSDataType::Date, TsValue::Int32(x)) => {
                v.push(*x);
                Ok(4)
            }
            (Self::Int64(v), TSDataType::Int64, TsValue::Int64(x))
            | (Self::Int64(v), TSDataType::Timestamp, TsValue::Timestamp(x))
            | (Self::Int64(v), TSDataType::Timestamp, TsValue::Int64(x)) => {
                v.push(*x);
                Ok(8)
            }
            (Self::Float(v), TSDataType::Float, TsValue::Float(x)) => {
                v.push(*x);
                Ok(4)
            }
            (Self::Double(v), TSDataType::Double, TsValue::Double(x)) => {
                v.push(*x);
                Ok(8)
            }
            (Self::Binary(v), TSDataType::Text, TsValue::Text(b))
            | (Self::Binary(v), TSDataType::String, TsValue::String(b))
            | (Self::Binary(v), TSDataType::Blob | TSDataType::Object, TsValue::Blob(b))
            | (Self::Binary(v), TSDataType::Object, TsValue::Text(b))
            | (Self::Binary(v), TSDataType::Object, TsValue::String(b))
            | (Self::Binary(v), TSDataType::Text, TsValue::String(b))
            | (Self::Binary(v), TSDataType::String, TsValue::Text(b)) => {
                let bytes = std::mem::size_of::<Binary>() + b.len();
                v.push(b.clone());
                Ok(bytes)
            }
            (_, dt, other) => Err(IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("TVList type mismatch: expected {dt:?}, got {other:?}"),
            )),
        }
    }

    fn get_value(&self, data_type: TSDataType, idx: usize) -> TsValue {
        match (self, data_type) {
            (Self::Boolean(v), _) => TsValue::Boolean(v[idx]),
            (Self::Int32(v), TSDataType::Date) => TsValue::Date(v[idx]),
            (Self::Int32(v), _) => TsValue::Int32(v[idx]),
            (Self::Int64(v), TSDataType::Timestamp) => TsValue::Timestamp(v[idx]),
            (Self::Int64(v), _) => TsValue::Int64(v[idx]),
            (Self::Float(v), _) => TsValue::Float(v[idx]),
            (Self::Double(v), _) => TsValue::Double(v[idx]),
            (Self::Binary(v), TSDataType::String) => TsValue::String(v[idx].clone()),
            (Self::Binary(v), TSDataType::Blob | TSDataType::Object) => {
                TsValue::Blob(v[idx].clone())
            }
            (Self::Binary(v), _) => TsValue::Text(v[idx].clone()),
        }
    }

    fn reorder_by(&mut self, indices: &[usize]) {
        match self {
            Self::Boolean(v) => {
                let next: Vec<bool> = indices.iter().map(|&i| v[i]).collect();
                *v = next;
            }
            Self::Int32(v) => {
                let next: Vec<i32> = indices.iter().map(|&i| v[i]).collect();
                *v = next;
            }
            Self::Int64(v) => {
                let next: Vec<i64> = indices.iter().map(|&i| v[i]).collect();
                *v = next;
            }
            Self::Float(v) => {
                let next: Vec<f32> = indices.iter().map(|&i| v[i]).collect();
                *v = next;
            }
            Self::Double(v) => {
                let next: Vec<f64> = indices.iter().map(|&i| v[i]).collect();
                *v = next;
            }
            Self::Binary(v) => {
                let next: Vec<Binary> = indices.iter().map(|&i| v[i].clone()).collect();
                *v = next;
            }
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::Boolean(v) => v.capacity() * std::mem::size_of::<bool>(),
            Self::Int32(v) => v.capacity() * std::mem::size_of::<i32>(),
            Self::Int64(v) => v.capacity() * std::mem::size_of::<i64>(),
            Self::Float(v) => v.capacity() * std::mem::size_of::<f32>(),
            Self::Double(v) => v.capacity() * std::mem::size_of::<f64>(),
            Self::Binary(v) => {
                v.capacity() * std::mem::size_of::<Binary>()
                    + v.iter().map(Binary::len).sum::<usize>()
            }
        }
    }
}

/// Non-aligned single-series columnar time-value buffer (`TVList.java`).
///
/// Semantics:
/// - Preserves insertion order on equal timestamps; on sort/dedup, **keeps the last written value**.
/// - Tracks `sorted`, `min_time`, `max_time`, and estimated memory bytes.
#[derive(Debug, Clone)]
pub struct TVList {
    data_type: TSDataType,
    timestamps: Vec<i64>,
    values: TypedColumn,
    sorted: bool,
    min_time: i64,
    max_time: i64,
    binary_payload_bytes: usize,
}

impl TVList {
    pub fn new(data_type: TSDataType) -> Result<Self> {
        Ok(Self {
            data_type,
            timestamps: Vec::new(),
            values: TypedColumn::new(data_type)?,
            sorted: true,
            min_time: i64::MAX,
            max_time: i64::MIN,
            binary_payload_bytes: 0,
        })
    }

    pub fn data_type(&self) -> TSDataType {
        self.data_type
    }

    pub fn row_count(&self) -> usize {
        self.timestamps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    pub fn is_sorted(&self) -> bool {
        self.sorted
    }

    pub fn min_time(&self) -> Option<i64> {
        if self.timestamps.is_empty() {
            None
        } else {
            Some(self.min_time)
        }
    }

    pub fn max_time(&self) -> Option<i64> {
        if self.timestamps.is_empty() {
            None
        } else {
            Some(self.max_time)
        }
    }

    /// Estimated memory usage in bytes (timestamps + values + Binary payloads + struct overhead).
    pub fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.timestamps.capacity() * std::mem::size_of::<i64>()
            + self.values.memory_bytes()
    }

    /// Appends one `(timestamp, value)` point.
    pub fn put(&mut self, time: i64, value: &TsValue) -> Result<()> {
        let val_bytes = self.values.push_value(self.data_type, value)?;
        if matches!(
            self.data_type,
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object
        ) {
            self.binary_payload_bytes += val_bytes;
        }
        if let Some(&last) = self.timestamps.last() {
            if time < last {
                self.sorted = false;
            }
        }
        self.timestamps.push(time);
        if time < self.min_time {
            self.min_time = time;
        }
        if time > self.max_time {
            self.max_time = time;
        }
        Ok(())
    }

    /// Appends a batch of `(times, values)` points (skipping `None` entries).
    pub fn put_batch(&mut self, times: &[i64], values: &[Option<TsValue>]) -> Result<()> {
        if times.len() != values.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "TVList::put_batch length mismatch: {} times vs {} values",
                    times.len(),
                    values.len()
                ),
            ));
        }
        for (&t, v_opt) in times.iter().zip(values.iter()) {
            if let Some(v) = v_opt {
                self.put(t, v)?;
            }
        }
        Ok(())
    }

    /// Stable-sorts in place by timestamp ascending (preserving insertion order for ties).
    pub fn sort(&mut self) {
        if self.sorted || self.timestamps.len() <= 1 {
            self.sorted = true;
            return;
        }
        let mut order: Vec<usize> = (0..self.timestamps.len()).collect();
        order.sort_by_key(|&i| (self.timestamps[i], i));
        let new_times: Vec<i64> = order.iter().map(|&i| self.timestamps[i]).collect();
        self.timestamps = new_times;
        self.values.reorder_by(&order);
        self.sorted = true;
    }

    /// Returns sorted, deduplicated `(timestamp, TsValue)` points.
    ///
    /// When duplicate timestamps exist, **keeps the last written value** (highest insertion order).
    /// Does not mutate `self` if already sorted; computes sorted view cleanly.
    pub fn sorted_dedup_points(&self) -> Vec<(i64, TsValue)> {
        let n = self.timestamps.len();
        if n == 0 {
            return Vec::new();
        }
        let order: Vec<usize> = if self.sorted {
            (0..n).collect()
        } else {
            let mut idx: Vec<usize> = (0..n).collect();
            idx.sort_by_key(|&i| (self.timestamps[i], i));
            idx
        };

        let mut out = Vec::with_capacity(n);
        let mut i = 0;
        while i < n {
            let t = self.timestamps[order[i]];
            let mut last = i;
            while last + 1 < n && self.timestamps[order[last + 1]] == t {
                last += 1;
            }
            let winner_idx = order[last];
            out.push((t, self.values.get_value(self.data_type, winner_idx)));
            i = last + 1;
        }
        out
    }

    /// Physically removes all existing points in inclusive `[start_time, end_time]`,
    /// matching IoTDB `TVList.delete(lowerBound, upperBound)` so subsequent writes are unaffected.
    pub fn delete_range(&mut self, start_time: i64, end_time: i64) {
        if self.timestamps.is_empty() || end_time < self.min_time || start_time > self.max_time {
            return;
        }
        let keep: Vec<usize> = (0..self.timestamps.len())
            .filter(|&i| {
                let t = self.timestamps[i];
                t < start_time || t > end_time
            })
            .collect();
        if keep.len() == self.timestamps.len() {
            return;
        }
        self.timestamps = keep.iter().map(|&i| self.timestamps[i]).collect();
        self.values.reorder_by(&keep);
        self.min_time = self.timestamps.iter().copied().min().unwrap_or(i64::MAX);
        self.max_time = self.timestamps.iter().copied().max().unwrap_or(i64::MIN);
        self.sorted = self.timestamps.windows(2).all(|w| w[0] <= w[1]);
    }

    /// Returns a cloned snapshot sorted and deduplicated in place (keeping last write per timestamp).
    pub fn compact_sorted_dedup(&mut self) {
        let pts = self.sorted_dedup_points();
        let dt = self.data_type;
        let mut fresh = Self::new(dt).expect("valid existing data type");
        for (t, v) in &pts {
            let _ = fresh.put(*t, v);
        }
        *self = fresh;
    }
}

/// One row emitted from [`AlignedTVList::sorted_merged_rows`].
#[derive(Debug, Clone, PartialEq)]
pub struct AlignedRow {
    pub time: i64,
    pub values: Vec<Option<TsValue>>,
}

/// Aligned multi-column time-value buffer (`AlignedTVList.java`).
///
/// Semantics:
/// - Shares a single timestamp column across all value columns, with per-column null bitmaps.
/// - On sort/merge with duplicate timestamps, **merges column-by-column**: for each column,
///   retains the **last non-null value** written for that timestamp (or `None` if all writes
///   for that column at that timestamp were `None`).
#[derive(Debug, Clone)]
pub struct AlignedTVList {
    data_types: Vec<TSDataType>,
    timestamps: Vec<i64>,
    columns: Vec<TypedColumn>,
    /// `nulls[col][row] == true` means the cell is NULL.
    nulls: Vec<Vec<bool>>,
    sorted: bool,
    min_time: i64,
    max_time: i64,
}

impl AlignedTVList {
    pub fn new(data_types: Vec<TSDataType>) -> Result<Self> {
        let mut columns = Vec::with_capacity(data_types.len());
        let mut nulls = Vec::with_capacity(data_types.len());
        for &dt in &data_types {
            columns.push(TypedColumn::new(dt)?);
            nulls.push(Vec::new());
        }
        Ok(Self {
            data_types,
            timestamps: Vec::new(),
            columns,
            nulls,
            sorted: true,
            min_time: i64::MAX,
            max_time: i64::MIN,
        })
    }

    pub fn data_types(&self) -> &[TSDataType] {
        &self.data_types
    }

    pub fn column_count(&self) -> usize {
        self.data_types.len()
    }

    pub fn row_count(&self) -> usize {
        self.timestamps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    pub fn is_sorted(&self) -> bool {
        self.sorted
    }

    pub fn min_time(&self) -> Option<i64> {
        if self.timestamps.is_empty() {
            None
        } else {
            Some(self.min_time)
        }
    }

    pub fn max_time(&self) -> Option<i64> {
        if self.timestamps.is_empty() {
            None
        } else {
            Some(self.max_time)
        }
    }

    /// Dynamically adds a new column (backfilling `None` for all existing rows),
    /// matching `AlignedTVList.extendColumn`.
    pub fn extend_column(&mut self, data_type: TSDataType) -> Result<usize> {
        let row_cnt = self.timestamps.len();
        self.data_types.push(data_type);
        self.columns
            .push(TypedColumn::new_with_defaults(data_type, row_cnt)?);
        self.nulls.push(vec![true; row_cnt]);
        Ok(self.data_types.len() - 1)
    }

    /// Estimated memory usage in bytes.
    pub fn memory_size(&self) -> usize {
        let col_bytes: usize = self.columns.iter().map(TypedColumn::memory_bytes).sum();
        let null_bytes: usize = self.nulls.iter().map(|n| n.capacity()).sum();
        std::mem::size_of::<Self>()
            + self.timestamps.capacity() * std::mem::size_of::<i64>()
            + col_bytes
            + null_bytes
    }

    /// Appends one aligned row. `values.len()` must equal `column_count()`.
    pub fn put_row(&mut self, time: i64, values: &[Option<TsValue>]) -> Result<()> {
        if values.len() != self.data_types.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "AlignedTVList::put_row column count mismatch: expected {}, got {}",
                    self.data_types.len(),
                    values.len()
                ),
            ));
        }
        // Validate types before mutating so a mismatch never leaves partial rows.
        for (c, v_opt) in values.iter().enumerate() {
            if let Some(v) = v_opt {
                validate_type(self.data_types[c], v)?;
            }
        }
        for (c, v_opt) in values.iter().enumerate() {
            match v_opt {
                Some(v) => {
                    self.columns[c].push_value(self.data_types[c], v)?;
                    self.nulls[c].push(false);
                }
                None => {
                    self.columns[c].push_default();
                    self.nulls[c].push(true);
                }
            }
        }
        if let Some(&last) = self.timestamps.last() {
            if time < last {
                self.sorted = false;
            }
        }
        self.timestamps.push(time);
        if time < self.min_time {
            self.min_time = time;
        }
        if time > self.max_time {
            self.max_time = time;
        }
        Ok(())
    }

    /// Appends a tablet (column-major) into the `AlignedTVList`.
    pub fn put_tablet(&mut self, times: &[i64], columns: &[Vec<Option<TsValue>>]) -> Result<()> {
        if columns.len() != self.data_types.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "AlignedTVList::put_tablet column count mismatch: expected {}, got {}",
                    self.data_types.len(),
                    columns.len()
                ),
            ));
        }
        for (c, col) in columns.iter().enumerate() {
            if col.len() != times.len() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "AlignedTVList::put_tablet column {c} len {} != times len {}",
                        col.len(),
                        times.len()
                    ),
                ));
            }
        }
        let mut row_buf = vec![None; self.data_types.len()];
        for (r, &t) in times.iter().enumerate() {
            for c in 0..self.data_types.len() {
                row_buf[c] = columns[c][r].clone();
            }
            self.put_row(t, &row_buf)?;
        }
        Ok(())
    }

    /// Marks existing cells in column `col_idx` within inclusive `[start_time, end_time]` as NULL,
    /// so subsequent writes at those timestamps are unaffected.
    pub fn delete_column_range(&mut self, col_idx: usize, start_time: i64, end_time: i64) {
        if col_idx >= self.columns.len()
            || self.timestamps.is_empty()
            || end_time < self.min_time
            || start_time > self.max_time
        {
            return;
        }
        for (r, &t) in self.timestamps.iter().enumerate() {
            if t >= start_time && t <= end_time {
                self.nulls[col_idx][r] = true;
            }
        }
    }

    /// Marks all existing columns within inclusive `[start_time, end_time]` as NULL.
    pub fn delete_all_range(&mut self, start_time: i64, end_time: i64) {
        if self.timestamps.is_empty() || end_time < self.min_time || start_time > self.max_time {
            return;
        }
        for (r, &t) in self.timestamps.iter().enumerate() {
            if t >= start_time && t <= end_time {
                for null_col in &mut self.nulls {
                    null_col[r] = true;
                }
            }
        }
    }

    /// Stable-sorts in place by timestamp ascending (preserving insertion order for ties).
    pub fn sort(&mut self) {
        if self.sorted || self.timestamps.len() <= 1 {
            self.sorted = true;
            return;
        }
        let mut order: Vec<usize> = (0..self.timestamps.len()).collect();
        order.sort_by_key(|&i| (self.timestamps[i], i));
        let new_times: Vec<i64> = order.iter().map(|&i| self.timestamps[i]).collect();
        self.timestamps = new_times;
        for col in &mut self.columns {
            col.reorder_by(&order);
        }
        for null_col in &mut self.nulls {
            let next: Vec<bool> = order.iter().map(|&i| null_col[i]).collect();
            *null_col = next;
        }
        self.sorted = true;
    }

    /// Returns sorted rows with IoTDB aligned duplicate-timestamp column-wise null merging.
    ///
    /// For each unique timestamp `t` (in ascending order) and each column `c`:
    /// picks the **last non-null value** among all rows with timestamp `t` (or `None` if all
    /// rows at `t` had `None` for column `c`).
    /// If `ignore_all_null_rows` is `true`, rows where every column is `None` are omitted.
    pub fn sorted_merged_rows(&self, ignore_all_null_rows: bool) -> Vec<AlignedRow> {
        let n = self.timestamps.len();
        if n == 0 {
            return Vec::new();
        }
        let order: Vec<usize> = if self.sorted {
            (0..n).collect()
        } else {
            let mut idx: Vec<usize> = (0..n).collect();
            idx.sort_by_key(|&i| (self.timestamps[i], i));
            idx
        };

        let col_cnt = self.data_types.len();
        let mut out = Vec::with_capacity(n);
        let mut i = 0;
        while i < n {
            let t = self.timestamps[order[i]];
            let mut end = i + 1;
            while end < n && self.timestamps[order[end]] == t {
                end += 1;
            }
            let mut merged = vec![None; col_cnt];
            let mut any_non_null = false;
            for (c, cell) in merged.iter_mut().enumerate() {
                // Scan backward from the latest write for timestamp `t` to find the last non-null.
                for &row_idx in order[i..end].iter().rev() {
                    if !self.nulls[c][row_idx] {
                        *cell = Some(self.columns[c].get_value(self.data_types[c], row_idx));
                        any_non_null = true;
                        break;
                    }
                }
            }
            if !ignore_all_null_rows || any_non_null {
                out.push(AlignedRow {
                    time: t,
                    values: merged,
                });
            }
            i = end;
        }
        out
    }
}

fn validate_type(data_type: TSDataType, val: &TsValue) -> Result<()> {
    let ok = matches!(
        (data_type, val),
        (TSDataType::Boolean, TsValue::Boolean(_))
            | (TSDataType::Int32, TsValue::Int32(_))
            | (TSDataType::Date, TsValue::Date(_) | TsValue::Int32(_))
            | (TSDataType::Int64, TsValue::Int64(_))
            | (
                TSDataType::Timestamp,
                TsValue::Timestamp(_) | TsValue::Int64(_)
            )
            | (TSDataType::Float, TsValue::Float(_))
            | (TSDataType::Double, TsValue::Double(_))
            | (
                TSDataType::Text | TSDataType::String,
                TsValue::Text(_) | TsValue::String(_)
            )
            | (TSDataType::Blob | TSDataType::Object, TsValue::Blob(_))
            | (TSDataType::Object, TsValue::Text(_) | TsValue::String(_))
    );
    if ok {
        Ok(())
    } else {
        Err(IoTDBError::status(
            TSStatusCode::DataTypeMismatch,
            format!("AlignedTVList type mismatch: expected {data_type:?}, got {val:?}"),
        ))
    }
}
