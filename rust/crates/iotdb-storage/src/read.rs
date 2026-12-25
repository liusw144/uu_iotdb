// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/QueryDataSource.java#QueryDataSource
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/reader/common/MergeReaderPriority.java#MergeReaderPriority
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/read/reader/common/PriorityMergeReader.java#PriorityMergeReader
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/source/SeriesScanUtil.java#SeriesScanUtil

use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap};
use std::sync::Arc;

use iotdb_common::Result;
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;
use tsfile::filter::Filter;
use tsfile::metadata::{AlignedChunkMetadata, ChunkMetadata};
use tsfile::reader::query::Pagination;
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::statistics::Statistics;

use crate::memtable::{PrimitiveMemTable, TimeRange};
use crate::modification::ModificationFile;
use crate::tsfile_resource::{TsFileName, TsFileReaderCache, TsFileResource};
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

/// Merges multiple **descending** `(timestamp, TsValue)` streams by timestamp descending,
/// resolving duplicate timestamps by keeping the highest [`MergeReaderPriority`].
pub struct DescPriorityMergeReader {
    streams: Vec<(MergeReaderPriority, std::vec::IntoIter<(i64, TsValue)>)>,
    heap: BinaryHeap<DescHeapItem>,
}

struct DescHeapItem {
    time: i64,
    priority: MergeReaderPriority,
    stream_idx: usize,
    value: TsValue,
}

impl PartialEq for DescHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.time == other.time
            && self.priority == other.priority
            && self.stream_idx == other.stream_idx
    }
}

impl Eq for DescHeapItem {}

impl Ord for DescHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap: largest `time` pops first; highest `priority` pops first on ties.
        self.time
            .cmp(&other.time)
            .then_with(|| self.priority.cmp(&other.priority))
            .then_with(|| self.stream_idx.cmp(&other.stream_idx))
    }
}

impl PartialOrd for DescHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Default for DescPriorityMergeReader {
    fn default() -> Self {
        Self::new()
    }
}

impl DescPriorityMergeReader {
    pub fn new() -> Self {
        Self {
            streams: Vec::new(),
            heap: BinaryHeap::new(),
        }
    }

    /// Adds a stream already ordered in descending timestamp order.
    pub fn add_stream(&mut self, priority: MergeReaderPriority, points: Vec<(i64, TsValue)>) {
        let mut iter = points.into_iter();
        if let Some((time, value)) = iter.next() {
            let stream_idx = self.streams.len();
            self.streams.push((priority, iter));
            self.heap.push(DescHeapItem {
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
            self.heap.push(DescHeapItem {
                time,
                priority,
                stream_idx,
                value,
            });
        }
    }

    /// Consumes streams in strictly descending timestamp order, stopping early once `max_points`
    /// deduplicated points have been emitted.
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

/// Supported storage-level single-series aggregation operators eligible for
/// `ChunkMetadata::Statistics` zero-decompression pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesAggOp {
    Count,
    Sum,
    Avg,
    MinValue,
    MaxValue,
    FirstValue,
    LastValue,
    MinTime,
    MaxTime,
}

/// Result of a storage-level single-series aggregation, including observability counters
/// indicating how many chunks were satisfied directly from `ChunkMetadata::Statistics` vs decoded.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesAggResult {
    pub value: Option<TsValue>,
    pub chunks_stat_pushed: usize,
    pub chunks_decoded: usize,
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
    /// Optional LRU cache of open `TsFileSequenceReader` handles.
    pub reader_cache: Option<Arc<TsFileReaderCache>>,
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
            reader_cache: None,
        }
    }

    pub fn with_ttl_lower_bound(mut self, ttl_lower_bound: Option<i64>) -> Self {
        self.ttl_lower_bound = ttl_lower_bound;
        self
    }

    pub fn with_reader_cache(mut self, cache: Arc<TsFileReaderCache>) -> Self {
        self.reader_cache = Some(cache);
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
        let mem_streams = extract_memtable_streams_asc(
            &source.memtables,
            device,
            measurement,
            time_filter,
            source.ttl_lower_bound,
            limit,
        );
        Self::scan_series_from_parts(
            &source.seq_resources,
            &source.unseq_resources,
            mem_streams,
            device,
            measurement,
            time_filter,
            source.ttl_lower_bound,
            limit,
            source.reader_cache.as_ref(),
        )
    }

    /// Scans a single `(device, measurement)` series in **strictly descending** timestamp order
    /// (`ORDER BY TIME DESC`) with optional early-stop `limit` pushdown.
    ///
    /// Visits TsFiles from newest `dev_end` to oldest, skips historical TsFiles once `limit`
    /// distinct newer timestamps are already known, and decodes chunks/pages from tail to head.
    pub fn scan_series_rev_with_limit(
        source: &QueryDataSource<'_>,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mem_streams = extract_memtable_streams_desc(
            &source.memtables,
            device,
            measurement,
            time_filter,
            source.ttl_lower_bound,
            limit,
        );
        Self::scan_series_rev_from_parts(
            &source.seq_resources,
            &source.unseq_resources,
            mem_streams,
            device,
            measurement,
            time_filter,
            source.ttl_lower_bound,
            limit,
            source.reader_cache.as_ref(),
        )
    }

    /// Computes a single-series aggregation (`COUNT / SUM / AVG / MIN_VALUE / MAX_VALUE /
    /// FIRST_VALUE / LAST_VALUE`), satisfying clean non-overlapping sequence chunks directly from
    /// `ChunkMetadata::Statistics` with **zero page decompression** and seamlessly falling back to
    /// point-level priority merge only on dirty intervals (overlapping unseq/MemTable/`.mods2` or
    /// partial boundary `time_filter`).
    pub fn aggregate_series(
        source: &QueryDataSource<'_>,
        device: &DeviceID,
        measurement: &str,
        data_type: TSDataType,
        op: SeriesAggOp,
        time_filter: Option<&Filter>,
    ) -> Result<SeriesAggResult> {
        let mem_streams = extract_memtable_streams_asc(
            &source.memtables,
            device,
            measurement,
            time_filter,
            source.ttl_lower_bound,
            None,
        );
        Self::aggregate_series_from_parts(
            &source.seq_resources,
            &source.unseq_resources,
            mem_streams,
            device,
            measurement,
            data_type,
            op,
            time_filter,
            source.ttl_lower_bound,
            source.reader_cache.as_ref(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_series_from_parts(
        seq_resources: &[&TsFileResource],
        unseq_resources: &[&TsFileResource],
        mem_streams: Vec<(usize, Vec<(i64, TsValue)>)>,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        ttl_lower_bound: Option<i64>,
        limit: Option<usize>,
        reader_cache: Option<&Arc<TsFileReaderCache>>,
    ) -> Result<Vec<(i64, TsValue)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mut merger = PriorityMergeReader::new();
        let mut earliest = EarliestTimestamps::new(limit);

        for (mt_idx, mut pts) in mem_streams {
            if let Some(lim) = limit {
                pts.truncate(lim);
            }
            if !pts.is_empty() {
                earliest.extend(pts.iter().map(|(t, _)| *t));
                merger.add_stream(MergeReaderPriority::new(i64::MAX, mt_idx as i64), pts);
            }
        }

        let mut candidates: Vec<(usize, &TsFileResource, i64)> = Vec::new();
        for (idx, res) in seq_resources
            .iter()
            .chain(unseq_resources.iter())
            .enumerate()
        {
            let Some((dev_start, dev_end)) = res.time_index.device_time_range(device) else {
                continue;
            };
            if let Some(ttl) = ttl_lower_bound {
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
            candidates.sort_by_key(|&(_, _, dev_start)| dev_start);
        }

        for (idx, res, dev_start) in candidates {
            if earliest.kth_before(dev_start) {
                continue;
            }
            if !res.tsfile_path.exists() {
                continue;
            }

            let deletions = load_series_deletions(res, device, measurement)?;
            let can_push_pagination =
                deletions.is_empty() && ttl_lower_bound.is_none_or(|ttl| dev_start >= ttl);
            let pagination = if can_push_pagination {
                Pagination::new(0, limit)
            } else {
                Pagination::unlimited()
            };
            let reader = open_tsfile(&res.tsfile_path, reader_cache)?;
            let qres = match reader.query_series(device, measurement, time_filter, pagination) {
                Ok(r) => r,
                Err(_) => continue,
            };

            let mut pts = Vec::with_capacity(qres.points.len());
            for (t, v_opt) in qres.points {
                let Some(v) = v_opt else {
                    continue;
                };
                if let Some(ttl) = ttl_lower_bound {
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

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_series_rev_from_parts(
        seq_resources: &[&TsFileResource],
        unseq_resources: &[&TsFileResource],
        mem_streams_desc: Vec<(usize, Vec<(i64, TsValue)>)>,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        ttl_lower_bound: Option<i64>,
        limit: Option<usize>,
        reader_cache: Option<&Arc<TsFileReaderCache>>,
    ) -> Result<Vec<(i64, TsValue)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mut merger = DescPriorityMergeReader::new();
        let mut latest = LatestTimestamps::new(limit);

        for (mt_idx, mut pts) in mem_streams_desc {
            if let Some(lim) = limit {
                pts.truncate(lim);
            }
            if !pts.is_empty() {
                latest.extend(pts.iter().map(|(t, _)| *t));
                merger.add_stream(MergeReaderPriority::new(i64::MAX, mt_idx as i64), pts);
            }
        }

        let mut candidates: Vec<(usize, &TsFileResource, i64, i64)> = Vec::new();
        for (idx, res) in seq_resources
            .iter()
            .chain(unseq_resources.iter())
            .enumerate()
        {
            let Some((dev_start, dev_end)) = res.time_index.device_time_range(device) else {
                continue;
            };
            if let Some(ttl) = ttl_lower_bound {
                if dev_end < ttl {
                    continue;
                }
            }
            if let Some(f) = time_filter {
                if !filter_may_match_time_range(f, dev_start, dev_end) {
                    continue;
                }
            }
            candidates.push((idx, *res, dev_start, dev_end));
        }
        if limit.is_some() {
            // Visit newest files first (`dev_end` descending) so older partitions can be skipped.
            candidates.sort_by_key(|c| std::cmp::Reverse(c.3));
        }

        for (idx, res, dev_start, dev_end) in candidates {
            if latest.kth_after(dev_end) {
                continue;
            }
            if !res.tsfile_path.exists() {
                continue;
            }

            let deletions = load_series_deletions(res, device, measurement)?;
            let can_push_pagination =
                deletions.is_empty() && ttl_lower_bound.is_none_or(|ttl| dev_start >= ttl);
            let pagination = if can_push_pagination {
                Pagination::new(0, limit)
            } else {
                Pagination::unlimited()
            };
            let reader = open_tsfile(&res.tsfile_path, reader_cache)?;
            let qres = match reader.query_series_desc(device, measurement, time_filter, pagination)
            {
                Ok(r) => r,
                Err(_) => continue,
            };

            let mut pts = Vec::with_capacity(qres.points.len());
            for (t, v_opt) in qres.points {
                let Some(v) = v_opt else {
                    continue;
                };
                if let Some(ttl) = ttl_lower_bound {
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
                latest.extend(pts.iter().map(|(t, _)| *t));
                merger.add_stream(file_priority(res, idx as i64), pts);
            }
        }

        Ok(merger.collect_limit(limit))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn aggregate_series_from_parts(
        seq_resources: &[&TsFileResource],
        unseq_resources: &[&TsFileResource],
        mem_streams: Vec<(usize, Vec<(i64, TsValue)>)>,
        device: &DeviceID,
        measurement: &str,
        data_type: TSDataType,
        op: SeriesAggOp,
        time_filter: Option<&Filter>,
        ttl_lower_bound: Option<i64>,
        reader_cache: Option<&Arc<TsFileReaderCache>>,
    ) -> Result<SeriesAggResult> {
        // 1. Collect baseline dirty intervals covered by unsequence files, MemTable writes,
        //    or overlapping sequence TsFiles.
        let mut base_dirty: Vec<TimeRange> = Vec::new();
        for (_, pts) in &mem_streams {
            if let (Some((min_t, _)), Some((max_t, _))) = (pts.first(), pts.last()) {
                base_dirty.push(TimeRange::new(*min_t, *max_t));
            }
        }

        let mut active_unseq: Vec<(usize, &TsFileResource, i64, i64)> = Vec::new();
        for (u_idx, ures) in unseq_resources.iter().enumerate() {
            let Some((ds, de)) = ures.time_index.device_time_range(device) else {
                continue;
            };
            if ttl_lower_bound.is_some_and(|ttl| de < ttl) {
                continue;
            }
            if time_filter.is_some_and(|f| !filter_may_match_time_range(f, ds, de)) {
                continue;
            }
            if ures.tsfile_path.exists() {
                base_dirty.push(TimeRange::new(ds, de));
                active_unseq.push((seq_resources.len() + u_idx, *ures, ds, de));
            }
        }

        let mut active_seq: Vec<(usize, &TsFileResource, i64, i64)> = Vec::new();
        for (s_idx, sres) in seq_resources.iter().enumerate() {
            let Some((ds, de)) = sres.time_index.device_time_range(device) else {
                continue;
            };
            if ttl_lower_bound.is_some_and(|ttl| de < ttl) {
                continue;
            }
            if time_filter.is_some_and(|f| !filter_may_match_time_range(f, ds, de)) {
                continue;
            }
            if sres.tsfile_path.exists() {
                active_seq.push((s_idx, *sres, ds, de));
            }
        }
        active_seq.sort_by_key(|x| x.2);
        for i in 1..active_seq.len() {
            let prev_end = active_seq[i - 1].3;
            let cur_start = active_seq[i].2;
            if cur_start <= prev_end {
                base_dirty.push(TimeRange::new(
                    cur_start.min(active_seq[i - 1].2),
                    prev_end.max(active_seq[i].3),
                ));
            }
        }
        let base_dirty = coalesce_ranges(base_dirty);

        let mut acc = SeriesAggAccumulator::new(data_type);
        let mut chunks_stat_pushed = 0usize;
        let mut chunks_decoded = 0usize;

        // Chunks from sequence files that could not take the pure Statistics fast path.
        struct DeferredSeqChunk {
            priority: MergeReaderPriority,
            reader: Arc<TsFileSequenceReader>,
            deletions: Arc<Vec<TimeRange>>,
            kind: DeferredChunkKind,
        }
        enum DeferredChunkKind {
            NonAligned(ChunkMetadata),
            Aligned(AlignedChunkMetadata),
        }
        let mut deferred_seq: Vec<DeferredSeqChunk> = Vec::new();
        let mut dirty_windows = base_dirty.clone();

        for (s_idx, sres, _, _) in &active_seq {
            let deletions = Arc::new(load_series_deletions(sres, device, measurement)?);
            let reader = open_tsfile(&sres.tsfile_path, reader_cache)?;
            let Some((m_start, m_end)) = reader.find_device_measurement_node_range(device)? else {
                continue;
            };
            let is_aligned = reader.is_measurement_root_aligned_pub(m_start, m_end)?;
            let prio = file_priority(sres, *s_idx as i64);

            if !is_aligned {
                let Some(tsm) =
                    reader.read_single_measurement_from_root(m_start, m_end, measurement, true)?
                else {
                    continue;
                };
                for cm in tsm.chunk_metadata_list {
                    let cs = cm.statistics.start_time();
                    let ce = cm.statistics.end_time();
                    if cm.statistics.count() <= 0 {
                        continue;
                    }
                    if ttl_lower_bound.is_some_and(|ttl| ce < ttl) {
                        continue;
                    }
                    if time_filter.is_some_and(|f| !f.satisfy_statistics(&cm.statistics)) {
                        continue;
                    }
                    let clean = !ranges_overlap(&base_dirty, cs, ce)
                        && !ranges_overlap(&deletions, cs, ce)
                        && cm.delete_intervals.is_empty()
                        && ttl_lower_bound.is_none_or(|ttl| cs >= ttl)
                        && time_filter.is_none_or(|f| f.all_satisfy_statistics(&cm.statistics));
                    if clean && acc.try_merge_chunk_stats(&cm.statistics, op) {
                        chunks_stat_pushed += 1;
                    } else {
                        dirty_windows.push(TimeRange::new(cs, ce));
                        deferred_seq.push(DeferredSeqChunk {
                            priority: prio,
                            reader: Arc::clone(&reader),
                            deletions: Arc::clone(&deletions),
                            kind: DeferredChunkKind::NonAligned(cm),
                        });
                    }
                }
            } else {
                let Some((_, aligned_cms)) = reader.read_aligned_single_measurement_from_root(
                    m_start,
                    m_end,
                    measurement,
                )?
                else {
                    continue;
                };
                for acm in aligned_cms {
                    let Some(vcm) = acm
                        .value_chunk_metadata_list
                        .iter()
                        .flatten()
                        .find(|v| v.measurement_uid == measurement)
                    else {
                        continue;
                    };
                    if vcm.statistics.count() <= 0 {
                        continue;
                    }
                    let cs = vcm.statistics.start_time();
                    let ce = vcm.statistics.end_time();
                    if ttl_lower_bound.is_some_and(|ttl| ce < ttl) {
                        continue;
                    }
                    if time_filter.is_some_and(|f| !f.satisfy_statistics(&vcm.statistics)) {
                        continue;
                    }
                    let clean = !ranges_overlap(&base_dirty, cs, ce)
                        && !ranges_overlap(&deletions, cs, ce)
                        && acm.time_chunk_metadata.delete_intervals.is_empty()
                        && vcm.delete_intervals.is_empty()
                        && ttl_lower_bound.is_none_or(|ttl| cs >= ttl)
                        && time_filter.is_none_or(|f| f.all_satisfy_statistics(&vcm.statistics));
                    if clean && acc.try_merge_chunk_stats(&vcm.statistics, op) {
                        chunks_stat_pushed += 1;
                    } else {
                        dirty_windows.push(TimeRange::new(cs, ce));
                        deferred_seq.push(DeferredSeqChunk {
                            priority: prio,
                            reader: Arc::clone(&reader),
                            deletions: Arc::clone(&deletions),
                            kind: DeferredChunkKind::Aligned(acm),
                        });
                    }
                }
            }
        }

        // 2. If any dirty windows exist (deferred seq chunks, unseq files, or MemTables),
        //    decode & priority-merge ONLY points falling within `dirty_windows`.
        let dirty_windows = coalesce_ranges(dirty_windows);
        if !dirty_windows.is_empty()
            && (!deferred_seq.is_empty() || !active_unseq.is_empty() || !mem_streams.is_empty())
        {
            let mut merger = PriorityMergeReader::new();

            for def in deferred_seq {
                chunks_decoded += 1;
                let raw = match &def.kind {
                    DeferredChunkKind::NonAligned(cm) => {
                        def.reader.decode_nonaligned_chunk_points(cm, time_filter)?
                    }
                    DeferredChunkKind::Aligned(acm) => def
                        .reader
                        .decode_aligned_single_col_chunk_points(acm, measurement, time_filter)?,
                };
                let mut pts = Vec::with_capacity(raw.len());
                for (t, v_opt) in raw {
                    let Some(v) = v_opt else { continue };
                    if ttl_lower_bound.is_some_and(|ttl| t < ttl) {
                        continue;
                    }
                    if def.deletions.iter().any(|r| r.contains(t)) {
                        continue;
                    }
                    if ranges_contain(&dirty_windows, t) {
                        pts.push((t, v));
                    }
                }
                if !pts.is_empty() {
                    merger.add_stream(def.priority, pts);
                }
            }

            for (u_idx, ures, _, _) in &active_unseq {
                let deletions = load_series_deletions(ures, device, measurement)?;
                let reader = open_tsfile(&ures.tsfile_path, reader_cache)?;
                let qres = match reader.query_series(
                    device,
                    measurement,
                    time_filter,
                    Pagination::unlimited(),
                ) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                chunks_decoded += qres.stats.chunks_scanned;
                let mut pts = Vec::with_capacity(qres.points.len());
                for (t, v_opt) in qres.points {
                    let Some(v) = v_opt else { continue };
                    if ttl_lower_bound.is_some_and(|ttl| t < ttl) {
                        continue;
                    }
                    if deletions.iter().any(|r| r.contains(t)) {
                        continue;
                    }
                    if ranges_contain(&dirty_windows, t) {
                        pts.push((t, v));
                    }
                }
                if !pts.is_empty() {
                    merger.add_stream(file_priority(ures, *u_idx as i64), pts);
                }
            }

            for (mt_idx, pts) in mem_streams {
                let filtered: Vec<(i64, TsValue)> = pts
                    .into_iter()
                    .filter(|(t, _)| ranges_contain(&dirty_windows, *t))
                    .collect();
                if !filtered.is_empty() {
                    merger.add_stream(MergeReaderPriority::new(i64::MAX, mt_idx as i64), filtered);
                }
            }

            for (t, v) in merger.collect_all() {
                acc.update_point(t, v);
            }
        }

        Ok(SeriesAggResult {
            value: acc.finish(op),
            chunks_stat_pushed,
            chunks_decoded,
        })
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

pub(crate) fn extract_memtable_streams_asc(
    memtables: &[&PrimitiveMemTable],
    device: &DeviceID,
    measurement: &str,
    time_filter: Option<&Filter>,
    ttl_lower_bound: Option<i64>,
    limit: Option<usize>,
) -> Vec<(usize, Vec<(i64, TsValue)>)> {
    let mut out = Vec::new();
    for (mt_idx, mt) in memtables.iter().enumerate() {
        let mut pts = Vec::new();
        if let Some(snap) = mt.query_non_aligned(device, measurement, &[]) {
            for (t, v) in snap.points {
                if keep_point(t, &v, time_filter, ttl_lower_bound) {
                    pts.push((t, v));
                    if limit.is_some_and(|lim| pts.len() >= lim) {
                        break;
                    }
                }
            }
        } else if let Some(asnap) = mt.query_aligned(device, Some(&[measurement]), &[]) {
            for row in asnap.rows {
                if let Some(Some(v)) = row.values.into_iter().next() {
                    if keep_point(row.time, &v, time_filter, ttl_lower_bound) {
                        pts.push((row.time, v));
                        if limit.is_some_and(|lim| pts.len() >= lim) {
                            break;
                        }
                    }
                }
            }
        }
        if !pts.is_empty() {
            out.push((mt_idx, pts));
        }
    }
    out
}

pub(crate) fn extract_memtable_streams_desc(
    memtables: &[&PrimitiveMemTable],
    device: &DeviceID,
    measurement: &str,
    time_filter: Option<&Filter>,
    ttl_lower_bound: Option<i64>,
    limit: Option<usize>,
) -> Vec<(usize, Vec<(i64, TsValue)>)> {
    let mut out = Vec::new();
    for (mt_idx, mt) in memtables.iter().enumerate() {
        let mut pts = Vec::new();
        if let Some(snap) = mt.query_non_aligned(device, measurement, &[]) {
            for (t, v) in snap.points.into_iter().rev() {
                if keep_point(t, &v, time_filter, ttl_lower_bound) {
                    pts.push((t, v));
                    if limit.is_some_and(|lim| pts.len() >= lim) {
                        break;
                    }
                }
            }
        } else if let Some(asnap) = mt.query_aligned(device, Some(&[measurement]), &[]) {
            for row in asnap.rows.into_iter().rev() {
                if let Some(Some(v)) = row.values.into_iter().next() {
                    if keep_point(row.time, &v, time_filter, ttl_lower_bound) {
                        pts.push((row.time, v));
                        if limit.is_some_and(|lim| pts.len() >= lim) {
                            break;
                        }
                    }
                }
            }
        }
        if !pts.is_empty() {
            out.push((mt_idx, pts));
        }
    }
    out
}

fn open_tsfile(
    path: &std::path::Path,
    cache: Option<&Arc<TsFileReaderCache>>,
) -> Result<Arc<TsFileSequenceReader>> {
    match cache {
        Some(c) => c.get_or_open(path),
        None => Ok(Arc::new(TsFileSequenceReader::open(path)?)),
    }
}

/// Tracks the `limit` largest distinct timestamps seen so far during a `DESC LIMIT` scan.
struct LatestTimestamps {
    limit: Option<usize>,
    set: BTreeSet<i64>,
}

impl LatestTimestamps {
    fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            set: BTreeSet::new(),
        }
    }

    fn extend(&mut self, ts: impl Iterator<Item = i64>) {
        let Some(lim) = self.limit else {
            return;
        };
        for t in ts {
            self.set.insert(t);
            if self.set.len() > lim {
                self.set.pop_first();
            }
        }
    }

    /// True when `limit` distinct timestamps strictly greater than `t` are already known.
    fn kth_after(&self, t: i64) -> bool {
        match self.limit {
            Some(lim) if self.set.len() >= lim => self.set.first().is_some_and(|&kth| kth > t),
            _ => false,
        }
    }
}

struct SeriesAggAccumulator {
    data_type: TSDataType,
    count: u64,
    numeric_count: u64,
    sum: f64,
    min: Option<TsValue>,
    max: Option<TsValue>,
    first: Option<(i64, TsValue)>,
    last: Option<(i64, TsValue)>,
}

impl SeriesAggAccumulator {
    fn new(data_type: TSDataType) -> Self {
        Self {
            data_type,
            count: 0,
            numeric_count: 0,
            sum: 0.0,
            min: None,
            max: None,
            first: None,
            last: None,
        }
    }

    fn is_numeric_type(&self) -> bool {
        matches!(
            self.data_type,
            TSDataType::Int32
                | TSDataType::Date
                | TSDataType::Int64
                | TSDataType::Timestamp
                | TSDataType::Float
                | TSDataType::Double
        )
    }

    /// Attempts to fold an entire clean chunk's `Statistics` directly without decoding pages.
    /// Returns `false` if the chunk statistics do not store the required metric (e.g. `MIN_VALUE` on `Text`).
    fn try_merge_chunk_stats(&mut self, stats: &Statistics, op: SeriesAggOp) -> bool {
        let cnt = stats.count();
        if cnt <= 0 {
            return true;
        }
        match op {
            SeriesAggOp::Count => {
                self.count += cnt as u64;
                true
            }
            SeriesAggOp::Sum | SeriesAggOp::Avg => {
                if self.is_numeric_type() {
                    let Ok(s) = stats.sum_double_value() else {
                        return false;
                    };
                    self.count += cnt as u64;
                    self.numeric_count += cnt as u64;
                    self.sum += s;
                } else {
                    self.count += cnt as u64;
                }
                true
            }
            SeriesAggOp::MinValue => {
                let Some(v) = stats.min_ts_value() else {
                    return false;
                };
                self.count += cnt as u64;
                self.update_min(v);
                true
            }
            SeriesAggOp::MaxValue => {
                let Some(v) = stats.max_ts_value() else {
                    return false;
                };
                self.count += cnt as u64;
                self.update_max(v);
                true
            }
            SeriesAggOp::FirstValue => {
                let Some(v) = stats.first_ts_value() else {
                    return false;
                };
                self.count += cnt as u64;
                let st = stats.start_time();
                if self.first.as_ref().is_none_or(|(cur_t, _)| st < *cur_t) {
                    self.first = Some((st, v));
                }
                true
            }
            SeriesAggOp::LastValue => {
                let Some(v) = stats.last_ts_value() else {
                    return false;
                };
                self.count += cnt as u64;
                let et = stats.end_time();
                if self.last.as_ref().is_none_or(|(cur_t, _)| et > *cur_t) {
                    self.last = Some((et, v));
                }
                true
            }
            SeriesAggOp::MinTime => {
                self.count += cnt as u64;
                let st = stats.start_time();
                if self.first.as_ref().is_none_or(|(cur_t, _)| st < *cur_t) {
                    self.first = Some((st, TsValue::Int64(st)));
                }
                true
            }
            SeriesAggOp::MaxTime => {
                self.count += cnt as u64;
                let et = stats.end_time();
                if self.last.as_ref().is_none_or(|(cur_t, _)| et > *cur_t) {
                    self.last = Some((et, TsValue::Int64(et)));
                }
                true
            }
        }
    }

    fn update_point(&mut self, t: i64, v: TsValue) {
        self.count += 1;
        if let Some(num) = ts_val_as_f64(&v) {
            self.numeric_count += 1;
            self.sum += num;
        }
        if self.first.as_ref().is_none_or(|(cur_t, _)| t < *cur_t) {
            self.first = Some((t, v.clone()));
        }
        if self.last.as_ref().is_none_or(|(cur_t, _)| t > *cur_t) {
            self.last = Some((t, v.clone()));
        }
        self.update_min(v.clone());
        self.update_max(v);
    }

    fn update_min(&mut self, v: TsValue) {
        if self
            .min
            .as_ref()
            .is_none_or(|cur| cmp_agg_values(&v, cur) == Ordering::Less)
        {
            self.min = Some(v);
        }
    }

    fn update_max(&mut self, v: TsValue) {
        if self
            .max
            .as_ref()
            .is_none_or(|cur| cmp_agg_values(&v, cur) == Ordering::Greater)
        {
            self.max = Some(v);
        }
    }

    fn finish(self, op: SeriesAggOp) -> Option<TsValue> {
        match op {
            SeriesAggOp::Count => Some(TsValue::Int64(self.count as i64)),
            SeriesAggOp::Sum => {
                if self.count == 0 {
                    None
                } else {
                    Some(TsValue::Double(self.sum))
                }
            }
            SeriesAggOp::Avg => {
                if self.numeric_count == 0 {
                    None
                } else {
                    Some(TsValue::Double(self.sum / self.numeric_count as f64))
                }
            }
            SeriesAggOp::MinValue => self.min,
            SeriesAggOp::MaxValue => self.max,
            SeriesAggOp::FirstValue => self.first.map(|(_, v)| v),
            SeriesAggOp::LastValue => self.last.map(|(_, v)| v),
            SeriesAggOp::MinTime => self.first.map(|(t, _)| TsValue::Int64(t)),
            SeriesAggOp::MaxTime => self.last.map(|(t, _)| TsValue::Int64(t)),
        }
    }
}

fn ts_val_as_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Int32(i) | TsValue::Date(i) => Some(*i as f64),
        TsValue::Int64(i) | TsValue::Timestamp(i) => Some(*i as f64),
        TsValue::Float(f) => Some(*f as f64),
        TsValue::Double(d) => Some(*d),
        _ => None,
    }
}

fn cmp_agg_values(a: &TsValue, b: &TsValue) -> Ordering {
    match (a, b) {
        (TsValue::Boolean(x), TsValue::Boolean(y)) => x.cmp(y),
        (TsValue::String(x), TsValue::String(y))
        | (TsValue::Text(x), TsValue::Text(y))
        | (TsValue::Blob(x), TsValue::Blob(y)) => x.cmp(y),
        _ => match (ts_val_as_f64(a), ts_val_as_f64(b)) {
            (Some(x), Some(y)) => x.total_cmp(&y),
            _ => format!("{a:?}").cmp(&format!("{b:?}")),
        },
    }
}

fn coalesce_ranges(mut ranges: Vec<TimeRange>) -> Vec<TimeRange> {
    if ranges.is_empty() {
        return ranges;
    }
    ranges.sort_by_key(|r| r.start_time);
    let mut out = Vec::with_capacity(ranges.len());
    let mut cur = ranges[0];
    for r in ranges.into_iter().skip(1) {
        if r.start_time <= cur.end_time.saturating_add(1) {
            cur.end_time = cur.end_time.max(r.end_time);
        } else {
            out.push(cur);
            cur = r;
        }
    }
    out.push(cur);
    out
}

fn ranges_overlap(sorted_ranges: &[TimeRange], start: i64, end: i64) -> bool {
    sorted_ranges
        .iter()
        .any(|r| r.start_time <= end && start <= r.end_time)
}

fn ranges_contain(sorted_ranges: &[TimeRange], t: i64) -> bool {
    sorted_ranges.iter().any(|r| r.contains(t))
}

/// Chunk-by-chunk lazy streaming iterator over a single `(device, measurement)` across multiple
/// TsFiles (used by Compaction so multi-million-point partitions merge in bounded $O(F \times \text{chunk})$ RAM).
pub struct StreamingSeriesMerger {
    streams: Vec<LazyFileChunkStream>,
    heap: BinaryHeap<HeapItem>,
}

enum FileChunkMetaList {
    NonAligned(Vec<ChunkMetadata>),
    Aligned {
        measurement: String,
        chunks: Vec<AlignedChunkMetadata>,
    },
}

struct LazyFileChunkStream {
    priority: MergeReaderPriority,
    reader: Arc<TsFileSequenceReader>,
    deletions: Vec<TimeRange>,
    metas: FileChunkMetaList,
    next_chunk_idx: usize,
    current_pts: std::vec::IntoIter<(i64, TsValue)>,
}

impl LazyFileChunkStream {
    fn next_point(&mut self) -> Result<Option<(i64, TsValue)>> {
        loop {
            if let Some(pt) = self.current_pts.next() {
                return Ok(Some(pt));
            }
            let raw = match &self.metas {
                FileChunkMetaList::NonAligned(cms) => {
                    let Some(cm) = cms.get(self.next_chunk_idx) else {
                        return Ok(None);
                    };
                    self.next_chunk_idx += 1;
                    self.reader.decode_nonaligned_chunk_points(cm, None)?
                }
                FileChunkMetaList::Aligned {
                    measurement,
                    chunks,
                } => {
                    let Some(acm) = chunks.get(self.next_chunk_idx) else {
                        return Ok(None);
                    };
                    self.next_chunk_idx += 1;
                    self.reader
                        .decode_aligned_single_col_chunk_points(acm, measurement, None)?
                }
            };
            let mut filtered = Vec::with_capacity(raw.len());
            for (t, v_opt) in raw {
                let Some(v) = v_opt else { continue };
                if self.deletions.iter().any(|r| r.contains(t)) {
                    continue;
                }
                filtered.push((t, v));
            }
            self.current_pts = filtered.into_iter();
        }
    }
}

impl StreamingSeriesMerger {
    /// Opens a lazy chunk-by-chunk priority merger across `seq_files` and `unseq_files` for
    /// `(device, measurement)`. At most **one** chunk per input TsFile is decoded in RAM at a time.
    pub fn open(
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        device: &DeviceID,
        measurement: &str,
        reader_cache: Option<&Arc<TsFileReaderCache>>,
    ) -> Result<Self> {
        let mut streams = Vec::new();
        let mut heap = BinaryHeap::new();

        for (idx, res) in seq_files.iter().chain(unseq_files.iter()).enumerate() {
            if res.time_index.device_time_range(device).is_none() || !res.tsfile_path.exists() {
                continue;
            }
            let deletions = load_series_deletions(res, device, measurement)?;
            let reader = open_tsfile(&res.tsfile_path, reader_cache)?;
            let Some((m_start, m_end)) = reader.find_device_measurement_node_range(device)? else {
                continue;
            };
            let is_aligned = reader.is_measurement_root_aligned_pub(m_start, m_end)?;
            let metas = if !is_aligned {
                let Some(tsm) =
                    reader.read_single_measurement_from_root(m_start, m_end, measurement, true)?
                else {
                    continue;
                };
                if tsm.chunk_metadata_list.is_empty() {
                    continue;
                }
                FileChunkMetaList::NonAligned(tsm.chunk_metadata_list)
            } else {
                let Some((_, acms)) = reader.read_aligned_single_measurement_from_root(
                    m_start,
                    m_end,
                    measurement,
                )?
                else {
                    continue;
                };
                if acms.is_empty() {
                    continue;
                }
                FileChunkMetaList::Aligned {
                    measurement: measurement.to_string(),
                    chunks: acms,
                }
            };

            let priority = file_priority(res, idx as i64);
            let mut stream = LazyFileChunkStream {
                priority,
                reader,
                deletions,
                metas,
                next_chunk_idx: 0,
                current_pts: Vec::new().into_iter(),
            };
            if let Some((time, value)) = stream.next_point()? {
                let stream_idx = streams.len();
                streams.push(stream);
                heap.push(HeapItem {
                    time,
                    priority,
                    stream_idx,
                    value,
                });
            }
        }

        Ok(Self { streams, heap })
    }

    fn advance(&mut self, stream_idx: usize) -> Result<()> {
        let priority = self.streams[stream_idx].priority;
        if let Some((time, value)) = self.streams[stream_idx].next_point()? {
            self.heap.push(HeapItem {
                time,
                priority,
                stream_idx,
                value,
            });
        }
        Ok(())
    }
}

impl Iterator for StreamingSeriesMerger {
    type Item = Result<(i64, TsValue)>;

    fn next(&mut self) -> Option<Self::Item> {
        let top = self.heap.pop()?;
        let t = top.time;
        let winner_val = top.value;
        if let Err(e) = self.advance(top.stream_idx) {
            return Some(Err(e));
        }
        while let Some(peek) = self.heap.peek() {
            if peek.time != t {
                break;
            }
            let dup = self.heap.pop().unwrap();
            if let Err(e) = self.advance(dup.stream_idx) {
                return Some(Err(e));
            }
        }
        Some(Ok((t, winner_val)))
    }
}

/// Lazy row-by-row streaming merger across multiple columns of an aligned device, keeping memory
/// bounded to at most one chunk per `(file, column)` during Compaction.
pub struct StreamingAlignedDeviceMerger {
    cols: Vec<StreamingSeriesMerger>,
    heads: Vec<Option<(i64, TsValue)>>,
}

impl StreamingAlignedDeviceMerger {
    pub fn open(
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        device: &DeviceID,
        measurements: &[&str],
        reader_cache: Option<&Arc<TsFileReaderCache>>,
    ) -> Result<Self> {
        let mut cols = Vec::with_capacity(measurements.len());
        let mut heads = Vec::with_capacity(measurements.len());
        for &m in measurements {
            let mut it =
                StreamingSeriesMerger::open(seq_files, unseq_files, device, m, reader_cache)?;
            let head = match it.next() {
                Some(Ok(pt)) => Some(pt),
                Some(Err(e)) => return Err(e),
                None => None,
            };
            cols.push(it);
            heads.push(head);
        }
        Ok(Self { cols, heads })
    }
}

impl Iterator for StreamingAlignedDeviceMerger {
    type Item = Result<AlignedRow>;

    fn next(&mut self) -> Option<Self::Item> {
        let min_time = self
            .heads
            .iter()
            .filter_map(|h| h.as_ref().map(|(t, _)| *t))
            .min()?;
        let mut values = Vec::with_capacity(self.cols.len());
        for col_idx in 0..self.cols.len() {
            let matches = self.heads[col_idx]
                .as_ref()
                .is_some_and(|(t, _)| *t == min_time);
            if matches {
                let (_, v) = self.heads[col_idx].take().unwrap();
                values.push(Some(v));
                match self.cols[col_idx].next() {
                    Some(Ok(next_pt)) => self.heads[col_idx] = Some(next_pt),
                    Some(Err(e)) => return Some(Err(e)),
                    None => {}
                }
            } else {
                values.push(None);
            }
        }
        Some(Ok(AlignedRow {
            time: min_time,
            values,
        }))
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
