// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/QueryDataSource.java#QueryDataSource
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/reader/common/MergeReaderPriority.java#MergeReaderPriority
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/reader/common/PriorityMergeReader.java#PriorityMergeReader
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/source/SeriesScanUtil.java#SeriesScanUtil

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use iotdb_common::Result;
use tsfile::device_id::DeviceID;
use tsfile::filter::Filter;
use tsfile::reader::query::Pagination;
use tsfile::reader::{TsFileSequenceReader, TsValue};

use crate::memtable::{PrimitiveMemTable, TimeRange};
use crate::modification::ModificationFile;
use crate::tsfile_resource::{TsFileName, TsFileResource};
use crate::tvlist::AlignedRow;

/// Priority for resolving duplicate timestamps across TsFiles and MemTables
/// (`MergeReaderPriority.java`). Higher `(version, offset)` wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MergeReaderPriority {
    pub version: i64,
    pub offset: i64,
}

impl MergeReaderPriority {
    pub const fn new(version: i64, offset: i64) -> Self {
        Self { version, offset }
    }
}

struct HeapItem {
    time: i64,
    priority: MergeReaderPriority,
    stream_idx: usize,
    value: TsValue,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.time == other.time
            && self.priority == other.priority
            && self.stream_idx == other.stream_idx
    }
}

impl Eq for HeapItem {}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap is a max-heap; reverse `time` so smallest timestamp pops first,
        // and keep `priority` normal so highest priority pops first for equal timestamps!
        other
            .time
            .cmp(&self.time)
            .then_with(|| self.priority.cmp(&other.priority))
            .then_with(|| self.stream_idx.cmp(&other.stream_idx))
    }
}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Merges multiple sorted `(timestamp, TsValue)` streams by timestamp ascending,
/// resolving duplicate timestamps by keeping the highest [`MergeReaderPriority`]
/// (`PriorityMergeReader.java`).
pub struct PriorityMergeReader {
    streams: Vec<(MergeReaderPriority, std::vec::IntoIter<(i64, TsValue)>)>,
    heap: BinaryHeap<HeapItem>,
}

impl PriorityMergeReader {
    pub fn new() -> Self {
        Self {
            streams: Vec::new(),
            heap: BinaryHeap::new(),
        }
    }

    pub fn add_stream(&mut self, priority: MergeReaderPriority, points: Vec<(i64, TsValue)>) {
        let mut iter = points.into_iter();
        if let Some((time, value)) = iter.next() {
            let stream_idx = self.streams.len();
            self.streams.push((priority, iter));
            self.heap.push(HeapItem {
                time,
                priority,
                stream_idx,
                value,
            });
        }
    }

    fn advance_stream(&mut self, stream_idx: usize) {
        let priority = self.streams[stream_idx].0;
        if let Some((time, value)) = self.streams[stream_idx].1.next() {
            self.heap.push(HeapItem {
                time,
                priority,
                stream_idx,
                value,
            });
        }
    }

    /// Consumes all streams into a strictly ascending, deduplicated `Vec<(i64, TsValue)>`.
    pub fn collect_all(self) -> Vec<(i64, TsValue)> {
        self.collect_limit(None)
    }

    /// Consumes streams in strictly ascending timestamp order, stopping early once `max_points`
    /// deduplicated points have been emitted (or consuming all streams when `max_points` is `None`).
    pub fn collect_limit(mut self, max_points: Option<usize>) -> Vec<(i64, TsValue)> {
        if max_points == Some(0) {
            return Vec::new();
        }
        let mut out = match max_points {
            Some(lim) => Vec::with_capacity(lim.min(4096)),
            None => Vec::new(),
        };
        while let Some(top) = self.heap.pop() {
            let t = top.time;
            let winner_val = top.value;
            self.advance_stream(top.stream_idx);

            // Discard all lower-priority entries at the same timestamp `t`.
            while let Some(peek) = self.heap.peek() {
                if peek.time != t {
                    break;
                }
                let dup = self.heap.pop().unwrap();
                self.advance_stream(dup.stream_idx);
            }
            out.push((t, winner_val));
            if max_points.is_some_and(|lim| out.len() >= lim) {
                break;
            }
        }
        out
    }
}

impl Default for PriorityMergeReader {
    fn default() -> Self {
        Self::new()
    }
}

struct AlignedHeapItem {
    time: i64,
    priority: MergeReaderPriority,
    stream_idx: usize,
    values: Vec<Option<TsValue>>,
}

impl PartialEq for AlignedHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.time == other.time
            && self.priority == other.priority
            && self.stream_idx == other.stream_idx
    }
}

impl Eq for AlignedHeapItem {}

impl Ord for AlignedHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .time
            .cmp(&self.time)
            .then_with(|| self.priority.cmp(&other.priority))
            .then_with(|| self.stream_idx.cmp(&other.stream_idx))
    }
}

impl PartialOrd for AlignedHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Merges multiple sorted aligned multi-column streams, resolving duplicate timestamps
/// column-by-column (highest [`MergeReaderPriority`] non-null value wins per column).
pub struct AlignedPriorityMergeReader {
    col_count: usize,
    streams: Vec<(MergeReaderPriority, std::vec::IntoIter<AlignedRow>)>,
    heap: BinaryHeap<AlignedHeapItem>,
}

impl AlignedPriorityMergeReader {
    pub fn new(col_count: usize) -> Self {
        Self {
            col_count,
            streams: Vec::new(),
            heap: BinaryHeap::new(),
        }
    }

    pub fn add_stream(&mut self, priority: MergeReaderPriority, rows: Vec<AlignedRow>) {
        let mut iter = rows.into_iter();
        if let Some(row) = iter.next() {
            let stream_idx = self.streams.len();
            self.streams.push((priority, iter));
            self.heap.push(AlignedHeapItem {
                time: row.time,
                priority,
                stream_idx,
                values: row.values,
            });
        }
    }

    fn advance_stream(&mut self, stream_idx: usize) {
        let priority = self.streams[stream_idx].0;
        if let Some(row) = self.streams[stream_idx].1.next() {
            self.heap.push(AlignedHeapItem {
                time: row.time,
                priority,
                stream_idx,
                values: row.values,
            });
        }
    }

    pub fn collect_all(mut self) -> Vec<AlignedRow> {
        let mut out = Vec::new();
        while let Some(top) = self.heap.pop() {
            let t = top.time;
            let mut merged = top.values;
            merged.resize(self.col_count, None);
            self.advance_stream(top.stream_idx);

            while let Some(peek) = self.heap.peek() {
                if peek.time != t {
                    break;
                }
                let dup = self.heap.pop().unwrap();
                for (c, cell) in merged.iter_mut().enumerate() {
                    if cell.is_none() {
                        if let Some(v) = dup.values.get(c).and_then(|x| x.as_ref()) {
                            *cell = Some(v.clone());
                        }
                    }
                }
                self.advance_stream(dup.stream_idx);
            }

            if merged.iter().any(Option::is_some) {
                out.push(AlignedRow {
                    time: t,
                    values: merged,
                });
            }
        }
        out
    }
}

/// Query data source combining sequence TsFiles, unsequence TsFiles, and active/flushing MemTables
/// (`QueryDataSource.java`).
pub struct QueryDataSource<'a> {
    pub seq_resources: Vec<&'a TsFileResource>,
    pub unseq_resources: Vec<&'a TsFileResource>,
    /// MemTables ordered from oldest to newest (last entry has highest priority).
    pub memtables: Vec<&'a PrimitiveMemTable>,
    /// Optional TTL cutoff: points with `timestamp < ttl_lower_bound` are invisible.
    pub ttl_lower_bound: Option<i64>,
}

impl<'a> QueryDataSource<'a> {
    pub fn new(
        seq_resources: Vec<&'a TsFileResource>,
        unseq_resources: Vec<&'a TsFileResource>,
        memtables: Vec<&'a PrimitiveMemTable>,
    ) -> Self {
        Self {
            seq_resources,
            unseq_resources,
            memtables,
            ttl_lower_bound: None,
        }
    }

    pub fn with_ttl_lower_bound(mut self, ttl_lower_bound: Option<i64>) -> Self {
        self.ttl_lower_bound = ttl_lower_bound;
        self
    }
}

/// Executes single-series and aligned-device scans over a [`QueryDataSource`].
pub struct SeriesScan;

impl SeriesScan {
    /// Scans a single `(device, measurement)` series across all sequence TsFiles, unsequence TsFiles,
    /// and MemTables, applying `.mods2` deletions, optional `time_filter`, and TTL cutoff.
    pub fn scan_series(
        source: &QueryDataSource<'_>,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
    ) -> Result<Vec<(i64, TsValue)>> {
        Self::scan_series_with_limit(source, device, measurement, time_filter, None)
    }

    /// Scans a single `(device, measurement)` series with optional early-stop `limit` pushdown.
    ///
    /// When `limit` is `Some(k)`, each TsFile without `.mods2` deletions or partial-file TTL cutoff
    /// is queried with `Pagination::new(0, Some(k))` (stopping chunk/page decoding as soon as `k`
    /// points are decoded), and `PriorityMergeReader` stops immediately after emitting `k` merged
    /// ascending points.
    pub fn scan_series_with_limit(
        source: &QueryDataSource<'_>,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mut merger = PriorityMergeReader::new();
        // Smallest distinct timestamps gathered so far (bounded to `limit` entries); used to
        // skip TsFiles whose earliest point for this device cannot reach the first `limit` rows.
        let mut earliest = EarliestTimestamps::new(limit);

        // 1. Active/flushing MemTables (in memory, strictly higher priority than flushed files).
        //    Scanned first so their timestamps can prune TsFiles below.
        for (mt_idx, mt) in source.memtables.iter().enumerate() {
            let mut pts = Vec::new();
            if let Some(snap) = mt.query_non_aligned(device, measurement, &[]) {
                for (t, v) in snap.points {
                    if keep_point(t, &v, time_filter, source.ttl_lower_bound) {
                        pts.push((t, v));
                        if limit.is_some_and(|lim| pts.len() >= lim) {
                            break;
                        }
                    }
                }
            } else if let Some(asnap) = mt.query_aligned(device, Some(&[measurement]), &[]) {
                for row in asnap.rows {
                    if let Some(Some(v)) = row.values.into_iter().next() {
                        if keep_point(row.time, &v, time_filter, source.ttl_lower_bound) {
                            pts.push((row.time, v));
                            if limit.is_some_and(|lim| pts.len() >= lim) {
                                break;
                            }
                        }
                    }
                }
            }
            if !pts.is_empty() {
                earliest.extend(pts.iter().map(|(t, _)| *t));
                merger.add_stream(MergeReaderPriority::new(i64::MAX, mt_idx as i64), pts);
            }
        }

        // 2. Sequence and unsequence TsFiles that may hold this device in range.
        let mut candidates: Vec<(usize, &TsFileResource, i64)> = Vec::new();
        for (idx, res) in source
            .seq_resources
            .iter()
            .chain(source.unseq_resources.iter())
            .enumerate()
        {
            let Some((dev_start, dev_end)) = res.time_index.device_time_range(device) else {
                continue;
            };
            if let Some(ttl) = source.ttl_lower_bound {
                if dev_end < ttl {
                    continue;
                }
            }
            if let Some(f) = time_filter {
                if !filter_may_match_time_range(f, dev_start, dev_end) {
                    continue;
                }
            }
            candidates.push((idx, *res, dev_start));
        }
        if limit.is_some() {
            // Visit files in ascending start time so later files can be skipped once the
            // first `limit` timestamps are known to precede them.
            candidates.sort_by_key(|&(_, _, dev_start)| dev_start);
        }

        for (idx, res, dev_start) in candidates {
            // Every point in this file has timestamp >= dev_start. If `limit` distinct
            // timestamps strictly earlier than dev_start are already known, the file can
            // neither add nor override any of the first `limit` rows.
            if earliest.kth_before(dev_start) {
                continue;
            }
            if !res.tsfile_path.exists() {
                continue;
            }

            let deletions = load_series_deletions(res, device, measurement)?;
            let can_push_pagination =
                deletions.is_empty() && source.ttl_lower_bound.is_none_or(|ttl| dev_start >= ttl);
            let pagination = if can_push_pagination {
                Pagination::new(0, limit)
            } else {
                Pagination::unlimited()
            };
            let reader = TsFileSequenceReader::open(&res.tsfile_path)?;
            let qres = match reader.query_series(device, measurement, time_filter, pagination) {
                Ok(r) => r,
                Err(_) => continue, // measurement not present in this file
            };

            let mut pts = Vec::with_capacity(qres.points.len());
            for (t, v_opt) in qres.points {
                let Some(v) = v_opt else {
                    continue;
                };
                if let Some(ttl) = source.ttl_lower_bound {
                    if t < ttl {
                        continue;
                    }
                }
                if deletions.iter().any(|r| r.contains(t)) {
                    continue;
                }
                pts.push((t, v));
                if limit.is_some_and(|lim| pts.len() >= lim) {
                    break;
                }
            }
            if !pts.is_empty() {
                earliest.extend(pts.iter().map(|(t, _)| *t));
                merger.add_stream(file_priority(res, idx as i64), pts);
            }
        }

        Ok(merger.collect_limit(limit))
    }

    /// Scans multiple measurements of an aligned (or non-aligned) device into aligned rows.
    pub fn scan_device_rows(
        source: &QueryDataSource<'_>,
        device: &DeviceID,
        measurements: &[&str],
        time_filter: Option<&Filter>,
    ) -> Result<Vec<AlignedRow>> {
        if measurements.is_empty() {
            return Ok(Vec::new());
        }
        // Scan each measurement independently (preserving per-column mods & priority) and merge by time.
        let mut merger = AlignedPriorityMergeReader::new(measurements.len());
        for (col_idx, &meas) in measurements.iter().enumerate() {
            let series = Self::scan_series(source, device, meas, time_filter)?;
            let rows: Vec<AlignedRow> = series
                .into_iter()
                .map(|(t, v)| {
                    let mut vals = vec![None; measurements.len()];
                    vals[col_idx] = Some(v);
                    AlignedRow {
                        time: t,
                        values: vals,
                    }
                })
                .collect();
            merger.add_stream(MergeReaderPriority::new(1, col_idx as i64), rows);
        }
        Ok(merger.collect_all())
    }
}

/// Tracks the `limit` smallest distinct timestamps seen so far during a `LIMIT` scan.
struct EarliestTimestamps {
    limit: Option<usize>,
    set: std::collections::BTreeSet<i64>,
}

impl EarliestTimestamps {
    fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            set: std::collections::BTreeSet::new(),
        }
    }

    fn extend(&mut self, ts: impl Iterator<Item = i64>) {
        let Some(lim) = self.limit else {
            return;
        };
        for t in ts {
            self.set.insert(t);
            if self.set.len() > lim {
                self.set.pop_last();
            }
        }
    }

    /// True when `limit` distinct timestamps strictly less than `t` are already known.
    fn kth_before(&self, t: i64) -> bool {
        match self.limit {
            Some(lim) if self.set.len() >= lim => self.set.last().is_some_and(|&kth| kth < t),
            _ => false,
        }
    }
}

fn file_priority(res: &TsFileResource, fallback_idx: i64) -> MergeReaderPriority {
    let parsed = res
        .tsfile_path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(TsFileName::parse);
    match parsed {
        Some(name) => MergeReaderPriority::new(name.version, name.time),
        None => MergeReaderPriority::new(fallback_idx, 0),
    }
}

fn load_series_deletions(
    res: &TsFileResource,
    device: &DeviceID,
    measurement: &str,
) -> Result<Vec<TimeRange>> {
    let mf = ModificationFile::for_tsfile(&res.tsfile_path);
    let entries = mf.read_all()?;
    let mut ranges = Vec::new();
    for e in entries {
        if e.affects_series(device, measurement) {
            ranges.push(e.time_range());
        }
    }
    Ok(ranges)
}

fn filter_may_match_time_range(filter: &Filter, start_time: i64, end_time: i64) -> bool {
    filter.satisfy_start_end_time(start_time, end_time)
}

fn keep_point(t: i64, v: &TsValue, filter: Option<&Filter>, ttl_lower_bound: Option<i64>) -> bool {
    if let Some(ttl) = ttl_lower_bound {
        if t < ttl {
            return false;
        }
    }
    if let Some(f) = filter {
        if !f.satisfy_point(t, Some(v)) {
            return false;
        }
    }
    true
}
