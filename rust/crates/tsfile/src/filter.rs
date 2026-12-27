// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/basic/Filter.java#Filter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/operator/TimeFilterOperators.java#TimeFilterOperators
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/operator/And.java#And
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/operator/Or.java#Or
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/operator/Not.java#Not
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/factory/TimeFilterApi.java#TimeFilterApi
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/filter/factory/ValueFilterApi.java#ValueFilterApi

use std::cmp::Ordering;
use std::collections::BTreeSet;

use serde_json::Value;

use crate::enums::TSDataType;
use crate::error::{Result, TsFileError};
use crate::reader::TsValue;
use crate::statistics::Statistics;
use crate::utils::binary::Binary;
use crate::utils::date::parse_date_expression_to_int;

/// Query filter AST supporting time predicates, value predicates, and boolean combinators.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    TimeEq(i64),
    TimeNotEq(i64),
    TimeLt(i64),
    TimeLtEq(i64),
    TimeGt(i64),
    TimeGtEq(i64),
    TimeBetween {
        min: i64,
        max: i64,
        not: bool,
    },
    TimeIn {
        values: BTreeSet<i64>,
        not: bool,
    },

    ValueEq(TsValue),
    ValueNotEq(TsValue),
    ValueLt(TsValue),
    ValueLtEq(TsValue),
    ValueGt(TsValue),
    ValueGtEq(TsValue),
    ValueBetween {
        min: TsValue,
        max: TsValue,
        not: bool,
    },
    ValueIsNull,
    ValueIsNotNull,

    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
}

impl Filter {
    // --- Convenience constructors ---

    pub fn time_eq(v: i64) -> Self {
        Self::TimeEq(v)
    }
    pub fn time_not_eq(v: i64) -> Self {
        Self::TimeNotEq(v)
    }
    pub fn time_lt(v: i64) -> Self {
        Self::TimeLt(v)
    }
    pub fn time_lt_eq(v: i64) -> Self {
        Self::TimeLtEq(v)
    }
    pub fn time_gt(v: i64) -> Self {
        Self::TimeGt(v)
    }
    pub fn time_gt_eq(v: i64) -> Self {
        Self::TimeGtEq(v)
    }
    pub fn time_between(min: i64, max: i64) -> Self {
        Self::TimeBetween {
            min,
            max,
            not: false,
        }
    }
    pub fn time_not_between(min: i64, max: i64) -> Self {
        Self::TimeBetween {
            min,
            max,
            not: true,
        }
    }
    pub fn time_in(values: impl IntoIterator<Item = i64>) -> Self {
        Self::TimeIn {
            values: values.into_iter().collect(),
            not: false,
        }
    }
    pub fn time_not_in(values: impl IntoIterator<Item = i64>) -> Self {
        Self::TimeIn {
            values: values.into_iter().collect(),
            not: true,
        }
    }

    pub fn value_eq(v: TsValue) -> Self {
        Self::ValueEq(v)
    }
    pub fn value_not_eq(v: TsValue) -> Self {
        Self::ValueNotEq(v)
    }
    pub fn value_lt(v: TsValue) -> Self {
        Self::ValueLt(v)
    }
    pub fn value_lt_eq(v: TsValue) -> Self {
        Self::ValueLtEq(v)
    }
    pub fn value_gt(v: TsValue) -> Self {
        Self::ValueGt(v)
    }
    pub fn value_gt_eq(v: TsValue) -> Self {
        Self::ValueGtEq(v)
    }
    pub fn value_between(min: TsValue, max: TsValue) -> Self {
        Self::ValueBetween {
            min,
            max,
            not: false,
        }
    }
    pub fn value_not_between(min: TsValue, max: TsValue) -> Self {
        Self::ValueBetween {
            min,
            max,
            not: true,
        }
    }

    pub fn and(left: Filter, right: Filter) -> Self {
        Self::And(Box::new(left), Box::new(right))
    }
    pub fn or(left: Filter, right: Filter) -> Self {
        Self::Or(Box::new(left), Box::new(right))
    }
    pub fn negate(inner: Filter) -> Self {
        Self::Not(Box::new(inner))
    }

    /// Parses a JSON filter specification shared with `java-harness query-tsfile`.
    pub fn from_json(v: &Value) -> Result<Self> {
        let obj = v
            .as_object()
            .ok_or_else(|| TsFileError::InvalidArgument("filter must be a JSON object".into()))?;
        let op = obj
            .get("op")
            .and_then(|s| s.as_str())
            .ok_or_else(|| TsFileError::InvalidArgument("filter missing 'op'".into()))?;
        let req_i64 = |k: &str| -> Result<i64> {
            obj.get(k).and_then(|x| x.as_i64()).ok_or_else(|| {
                TsFileError::InvalidArgument(format!("filter '{op}' missing i64 '{k}'"))
            })
        };
        let req_val = |k: &str| -> Result<TsValue> {
            let dt_str = obj.get("type").and_then(|s| s.as_str()).ok_or_else(|| {
                TsFileError::InvalidArgument(format!("filter '{op}' missing 'type'"))
            })?;
            let dt = parse_data_type_name(dt_str)?;
            let raw = obj.get(k).ok_or_else(|| {
                TsFileError::InvalidArgument(format!("filter '{op}' missing '{k}'"))
            })?;
            parse_ts_value(dt, raw)
        };

        match op {
            "time_eq" => Ok(Self::TimeEq(req_i64("value")?)),
            "time_neq" => Ok(Self::TimeNotEq(req_i64("value")?)),
            "time_lt" => Ok(Self::TimeLt(req_i64("value")?)),
            "time_lte" => Ok(Self::TimeLtEq(req_i64("value")?)),
            "time_gt" => Ok(Self::TimeGt(req_i64("value")?)),
            "time_gte" => Ok(Self::TimeGtEq(req_i64("value")?)),
            "time_between" => Ok(Self::TimeBetween {
                min: req_i64("min")?,
                max: req_i64("max")?,
                not: false,
            }),
            "time_not_between" => Ok(Self::TimeBetween {
                min: req_i64("min")?,
                max: req_i64("max")?,
                not: true,
            }),
            "time_in" | "time_not_in" => {
                let arr = obj
                    .get("values")
                    .and_then(|a| a.as_array())
                    .ok_or_else(|| {
                        TsFileError::InvalidArgument(format!(
                            "filter '{op}' missing array 'values'"
                        ))
                    })?;
                let mut set = BTreeSet::new();
                for item in arr {
                    let n = item.as_i64().ok_or_else(|| {
                        TsFileError::InvalidArgument(format!("filter '{op}' non-i64 element"))
                    })?;
                    set.insert(n);
                }
                Ok(Self::TimeIn {
                    values: set,
                    not: op == "time_not_in",
                })
            }
            "val_eq" => Ok(Self::ValueEq(req_val("value")?)),
            "val_neq" => Ok(Self::ValueNotEq(req_val("value")?)),
            "val_lt" => Ok(Self::ValueLt(req_val("value")?)),
            "val_lte" => Ok(Self::ValueLtEq(req_val("value")?)),
            "val_gt" => Ok(Self::ValueGt(req_val("value")?)),
            "val_gte" => Ok(Self::ValueGtEq(req_val("value")?)),
            "val_between" => Ok(Self::ValueBetween {
                min: req_val("min")?,
                max: req_val("max")?,
                not: false,
            }),
            "val_not_between" => Ok(Self::ValueBetween {
                min: req_val("min")?,
                max: req_val("max")?,
                not: true,
            }),
            "val_is_null" => Ok(Self::ValueIsNull),
            "val_is_not_null" => Ok(Self::ValueIsNotNull),
            "and" => {
                let l =
                    Self::from_json(obj.get("left").ok_or_else(|| {
                        TsFileError::InvalidArgument("and missing 'left'".into())
                    })?)?;
                let r =
                    Self::from_json(obj.get("right").ok_or_else(|| {
                        TsFileError::InvalidArgument("and missing 'right'".into())
                    })?)?;
                Ok(Self::and(l, r))
            }
            "or" => {
                let l =
                    Self::from_json(obj.get("left").ok_or_else(|| {
                        TsFileError::InvalidArgument("or missing 'left'".into())
                    })?)?;
                let r =
                    Self::from_json(obj.get("right").ok_or_else(|| {
                        TsFileError::InvalidArgument("or missing 'right'".into())
                    })?)?;
                Ok(Self::or(l, r))
            }
            "not" => {
                let inner =
                    Self::from_json(obj.get("filter").ok_or_else(|| {
                        TsFileError::InvalidArgument("not missing 'filter'".into())
                    })?)?;
                Ok(Self::negate(inner))
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "unknown filter op: {other}"
            ))),
        }
    }

    /// Returns `true` if this filter can potentially match a `None` (null) value.
    pub fn may_match_null(&self) -> bool {
        match self {
            Self::TimeEq(_)
            | Self::TimeNotEq(_)
            | Self::TimeLt(_)
            | Self::TimeLtEq(_)
            | Self::TimeGt(_)
            | Self::TimeGtEq(_)
            | Self::TimeBetween { .. }
            | Self::TimeIn { .. }
            | Self::ValueIsNull => true,
            Self::ValueEq(_)
            | Self::ValueNotEq(_)
            | Self::ValueLt(_)
            | Self::ValueLtEq(_)
            | Self::ValueGt(_)
            | Self::ValueGtEq(_)
            | Self::ValueBetween { .. }
            | Self::ValueIsNotNull => false,
            Self::And(l, r) => l.may_match_null() && r.may_match_null(),
            Self::Or(l, r) => l.may_match_null() || r.may_match_null(),
            Self::Not(inner) => !inner.always_matches_null(),
        }
    }

    fn always_matches_null(&self) -> bool {
        match self {
            Self::ValueIsNull => true,
            Self::And(l, r) => l.always_matches_null() && r.always_matches_null(),
            Self::Or(l, r) => l.always_matches_null() || r.always_matches_null(),
            Self::Not(inner) => !inner.may_match_null(),
            _ => false,
        }
    }

    /// Returns `false` if no timestamp in `[start_time, end_time]` can satisfy this filter.
    pub fn satisfy_start_end_time(&self, start_time: i64, end_time: i64) -> bool {
        if start_time > end_time {
            return false;
        }
        match self {
            Self::TimeEq(c) => start_time <= *c && *c <= end_time,
            Self::TimeNotEq(c) => !(start_time == *c && end_time == *c),
            Self::TimeLt(c) => start_time < *c,
            Self::TimeLtEq(c) => start_time <= *c,
            Self::TimeGt(c) => end_time > *c,
            Self::TimeGtEq(c) => end_time >= *c,
            Self::TimeBetween { min, max, not } => {
                if !not {
                    start_time <= *max && end_time >= *min
                } else {
                    start_time < *min || end_time > *max
                }
            }
            Self::TimeIn { values, not } => {
                if !not {
                    values.range(start_time..=end_time).next().is_some()
                } else if start_time == end_time {
                    !values.contains(&start_time)
                } else {
                    true
                }
            }
            Self::ValueEq(_)
            | Self::ValueNotEq(_)
            | Self::ValueLt(_)
            | Self::ValueLtEq(_)
            | Self::ValueGt(_)
            | Self::ValueGtEq(_)
            | Self::ValueBetween { .. }
            | Self::ValueIsNull
            | Self::ValueIsNotNull => true,
            Self::And(l, r) => {
                l.satisfy_start_end_time(start_time, end_time)
                    && r.satisfy_start_end_time(start_time, end_time)
            }
            Self::Or(l, r) => {
                l.satisfy_start_end_time(start_time, end_time)
                    || r.satisfy_start_end_time(start_time, end_time)
            }
            Self::Not(inner) => !inner.all_satisfy_start_end_time(start_time, end_time),
        }
    }

    /// Returns `true` if EVERY timestamp in `[start_time, end_time]` is guaranteed to satisfy this filter.
    pub fn all_satisfy_start_end_time(&self, start_time: i64, end_time: i64) -> bool {
        if start_time > end_time {
            return true;
        }
        match self {
            Self::TimeEq(c) => start_time == *c && end_time == *c,
            Self::TimeNotEq(c) => end_time < *c || start_time > *c,
            Self::TimeLt(c) => end_time < *c,
            Self::TimeLtEq(c) => end_time <= *c,
            Self::TimeGt(c) => start_time > *c,
            Self::TimeGtEq(c) => start_time >= *c,
            Self::TimeBetween { min, max, not } => {
                if !not {
                    start_time >= *min && end_time <= *max
                } else {
                    end_time < *min || start_time > *max
                }
            }
            Self::TimeIn { values, not } => {
                if !not {
                    start_time == end_time && values.contains(&start_time)
                } else {
                    values.range(start_time..=end_time).next().is_none()
                }
            }
            Self::And(l, r) => {
                l.all_satisfy_start_end_time(start_time, end_time)
                    && r.all_satisfy_start_end_time(start_time, end_time)
            }
            Self::Or(l, r) => {
                l.all_satisfy_start_end_time(start_time, end_time)
                    || r.all_satisfy_start_end_time(start_time, end_time)
            }
            Self::Not(inner) => !inner.satisfy_start_end_time(start_time, end_time),
            _ => false,
        }
    }

    /// Returns `false` if chunk/page `stats` can be safely skipped (no point can match).
    pub fn satisfy_statistics(&self, stats: &Statistics) -> bool {
        if stats.is_empty() {
            return false;
        }
        let st = stats.start_time();
        let et = stats.end_time();
        match self {
            Self::TimeEq(_)
            | Self::TimeNotEq(_)
            | Self::TimeLt(_)
            | Self::TimeLtEq(_)
            | Self::TimeGt(_)
            | Self::TimeGtEq(_)
            | Self::TimeBetween { .. }
            | Self::TimeIn { .. } => self.satisfy_start_end_time(st, et),

            Self::ValueIsNull => false, // Statistics only summarizes non-null values (non-aligned has no nulls)
            Self::ValueIsNotNull => stats.count() > 0,

            Self::ValueEq(c) => stats_min_max(stats)
                .map(|(min, max)| {
                    cmp_ts_values(&min, c).is_some_and(|o| o != Ordering::Greater)
                        && cmp_ts_values(c, &max).is_some_and(|o| o != Ordering::Greater)
                })
                .unwrap_or(true),
            Self::ValueNotEq(c) => {
                // Float/Double statistics ignore NaN when updating min/max, while `NaN != c` is true.
                if matches!(stats, Statistics::Float(_) | Statistics::Double(_)) {
                    true
                } else {
                    stats_min_max(stats)
                        .map(|(min, max)| {
                            !(cmp_ts_values(&min, c) == Some(Ordering::Equal)
                                && cmp_ts_values(&max, c) == Some(Ordering::Equal))
                        })
                        .unwrap_or(true)
                }
            }
            Self::ValueLt(c) => stats_min_max(stats)
                .map(|(min, _)| cmp_ts_values(&min, c) == Some(Ordering::Less))
                .unwrap_or(true),
            Self::ValueLtEq(c) => stats_min_max(stats)
                .map(|(min, _)| cmp_ts_values(&min, c).is_some_and(|o| o != Ordering::Greater))
                .unwrap_or(true),
            Self::ValueGt(c) => stats_min_max(stats)
                .map(|(_, max)| cmp_ts_values(&max, c) == Some(Ordering::Greater))
                .unwrap_or(true),
            Self::ValueGtEq(c) => stats_min_max(stats)
                .map(|(_, max)| cmp_ts_values(&max, c).is_some_and(|o| o != Ordering::Less))
                .unwrap_or(true),
            Self::ValueBetween {
                min: lo,
                max: hi,
                not,
            } => {
                if *not && matches!(stats, Statistics::Float(_) | Statistics::Double(_)) {
                    true
                } else {
                    stats_min_max(stats)
                        .map(|(smin, smax)| {
                            if !not {
                                cmp_ts_values(&smin, hi).is_some_and(|o| o != Ordering::Greater)
                                    && cmp_ts_values(&smax, lo).is_some_and(|o| o != Ordering::Less)
                            } else {
                                cmp_ts_values(&smin, lo) == Some(Ordering::Less)
                                    || cmp_ts_values(&smax, hi) == Some(Ordering::Greater)
                            }
                        })
                        .unwrap_or(true)
                }
            }

            Self::And(l, r) => l.satisfy_statistics(stats) && r.satisfy_statistics(stats),
            Self::Or(l, r) => l.satisfy_statistics(stats) || r.satisfy_statistics(stats),
            Self::Not(inner) => !inner.all_satisfy_statistics(stats),
        }
    }

    /// Returns `true` if EVERY non-null point summarized by `stats` is guaranteed to satisfy this filter.
    pub fn all_satisfy_statistics(&self, stats: &Statistics) -> bool {
        if stats.is_empty() {
            return true;
        }
        let st = stats.start_time();
        let et = stats.end_time();
        match self {
            Self::TimeEq(_)
            | Self::TimeNotEq(_)
            | Self::TimeLt(_)
            | Self::TimeLtEq(_)
            | Self::TimeGt(_)
            | Self::TimeGtEq(_)
            | Self::TimeBetween { .. }
            | Self::TimeIn { .. } => self.all_satisfy_start_end_time(st, et),

            Self::ValueIsNull => false,
            Self::ValueIsNotNull => true,

            Self::ValueEq(c) => stats_min_max(stats)
                .map(|(min, max)| {
                    cmp_ts_values(&min, c) == Some(Ordering::Equal)
                        && cmp_ts_values(&max, c) == Some(Ordering::Equal)
                })
                .unwrap_or(false),
            Self::ValueNotEq(c) => stats_min_max(stats)
                .map(|(min, max)| {
                    cmp_ts_values(&max, c) == Some(Ordering::Less)
                        || cmp_ts_values(&min, c) == Some(Ordering::Greater)
                })
                .unwrap_or(false),
            Self::ValueLt(c) => stats_min_max(stats)
                .map(|(_, max)| cmp_ts_values(&max, c) == Some(Ordering::Less))
                .unwrap_or(false),
            Self::ValueLtEq(c) => stats_min_max(stats)
                .map(|(_, max)| cmp_ts_values(&max, c).is_some_and(|o| o != Ordering::Greater))
                .unwrap_or(false),
            Self::ValueGt(c) => stats_min_max(stats)
                .map(|(min, _)| cmp_ts_values(&min, c) == Some(Ordering::Greater))
                .unwrap_or(false),
            Self::ValueGtEq(c) => stats_min_max(stats)
                .map(|(min, _)| cmp_ts_values(&min, c).is_some_and(|o| o != Ordering::Less))
                .unwrap_or(false),
            Self::ValueBetween {
                min: lo,
                max: hi,
                not,
            } => stats_min_max(stats)
                .map(|(smin, smax)| {
                    if !not {
                        cmp_ts_values(&smin, lo).is_some_and(|o| o != Ordering::Less)
                            && cmp_ts_values(&smax, hi).is_some_and(|o| o != Ordering::Greater)
                    } else {
                        cmp_ts_values(&smax, lo) == Some(Ordering::Less)
                            || cmp_ts_values(&smin, hi) == Some(Ordering::Greater)
                    }
                })
                .unwrap_or(false),

            Self::And(l, r) => l.all_satisfy_statistics(stats) && r.all_satisfy_statistics(stats),
            Self::Or(l, r) => l.all_satisfy_statistics(stats) || r.all_satisfy_statistics(stats),
            Self::Not(inner) => !inner.satisfy_statistics(stats),
        }
    }

    /// Evaluates this filter on a single `(timestamp, Option<value>)` point.
    pub fn satisfy_point(&self, time: i64, value: Option<&TsValue>) -> bool {
        match self {
            Self::TimeEq(c) => time == *c,
            Self::TimeNotEq(c) => time != *c,
            Self::TimeLt(c) => time < *c,
            Self::TimeLtEq(c) => time <= *c,
            Self::TimeGt(c) => time > *c,
            Self::TimeGtEq(c) => time >= *c,
            Self::TimeBetween { min, max, not } => {
                let inside = time >= *min && time <= *max;
                if *not {
                    !inside
                } else {
                    inside
                }
            }
            Self::TimeIn { values, not } => {
                let contains = values.contains(&time);
                if *not {
                    !contains
                } else {
                    contains
                }
            }
            Self::ValueIsNull => value.is_none(),
            Self::ValueIsNotNull => value.is_some(),
            Self::ValueEq(c) => value
                .and_then(|v| cmp_ts_values(v, c))
                .is_some_and(|o| o == Ordering::Equal),
            Self::ValueNotEq(c) => value.is_some_and(|v| {
                // IEEE-754: NaN != x is true; otherwise ordering != Equal.
                cmp_ts_values(v, c) != Some(Ordering::Equal)
            }),
            Self::ValueLt(c) => value
                .and_then(|v| cmp_ts_values(v, c))
                .is_some_and(|o| o == Ordering::Less),
            Self::ValueLtEq(c) => value
                .and_then(|v| cmp_ts_values(v, c))
                .is_some_and(|o| o != Ordering::Greater),
            Self::ValueGt(c) => value
                .and_then(|v| cmp_ts_values(v, c))
                .is_some_and(|o| o == Ordering::Greater),
            Self::ValueGtEq(c) => value
                .and_then(|v| cmp_ts_values(v, c))
                .is_some_and(|o| o != Ordering::Less),
            Self::ValueBetween { min, max, not } => value.is_some_and(|v| {
                let ge_min = cmp_ts_values(v, min).is_some_and(|o| o != Ordering::Less);
                let le_max = cmp_ts_values(v, max).is_some_and(|o| o != Ordering::Greater);
                let inside = ge_min && le_max;
                if *not {
                    !inside
                } else {
                    inside
                }
            }),
            Self::And(l, r) => l.satisfy_point(time, value) && r.satisfy_point(time, value),
            Self::Or(l, r) => l.satisfy_point(time, value) || r.satisfy_point(time, value),
            Self::Not(inner) => !inner.satisfy_point(time, value),
        }
    }
}

/// Extracts `(min, max)` as `TsValue` from `Statistics` if comparable and non-NaN.
fn stats_min_max(stats: &Statistics) -> Option<(TsValue, TsValue)> {
    match stats {
        Statistics::Int32(s) => {
            Some((TsValue::Int32(s.min_value()), TsValue::Int32(s.max_value())))
        }
        Statistics::Date(s) => Some((TsValue::Date(s.min_value()), TsValue::Date(s.max_value()))),
        Statistics::Int64(s) => {
            Some((TsValue::Int64(s.min_value()), TsValue::Int64(s.max_value())))
        }
        Statistics::Timestamp(s) => Some((
            TsValue::Timestamp(s.min_value()),
            TsValue::Timestamp(s.max_value()),
        )),
        Statistics::Float(s) => {
            if s.min_value().is_nan() || s.max_value().is_nan() {
                None
            } else {
                Some((TsValue::Float(s.min_value()), TsValue::Float(s.max_value())))
            }
        }
        Statistics::Double(s) => {
            if s.min_value().is_nan() || s.max_value().is_nan() {
                None
            } else {
                Some((
                    TsValue::Double(s.min_value()),
                    TsValue::Double(s.max_value()),
                ))
            }
        }
        Statistics::String(s) => Some((
            TsValue::String(s.min_value().clone()),
            TsValue::String(s.max_value().clone()),
        )),
        Statistics::Boolean(_)
        | Statistics::Text(_)
        | Statistics::Blob(_)
        | Statistics::Object(_)
        | Statistics::Time(_) => None,
    }
}

/// Compares two `TsValue`s using Java TsFile ordering (`None` for NaN or incompatible types).
pub fn cmp_ts_values(a: &TsValue, b: &TsValue) -> Option<Ordering> {
    match (a, b) {
        (TsValue::Boolean(x), TsValue::Boolean(y)) => Some(x.cmp(y)),
        (TsValue::Int32(x), TsValue::Int32(y))
        | (TsValue::Date(x), TsValue::Date(y))
        | (TsValue::Int32(x), TsValue::Date(y))
        | (TsValue::Date(x), TsValue::Int32(y)) => Some(x.cmp(y)),
        (TsValue::Int64(x), TsValue::Int64(y))
        | (TsValue::Timestamp(x), TsValue::Timestamp(y))
        | (TsValue::Int64(x), TsValue::Timestamp(y))
        | (TsValue::Timestamp(x), TsValue::Int64(y)) => Some(x.cmp(y)),
        (TsValue::Float(x), TsValue::Float(y)) => x.partial_cmp(y),
        (TsValue::Double(x), TsValue::Double(y)) => x.partial_cmp(y),
        (TsValue::Text(x), TsValue::Text(y))
        | (TsValue::String(x), TsValue::String(y))
        | (TsValue::Text(x), TsValue::String(y))
        | (TsValue::String(x), TsValue::Text(y))
        | (TsValue::Blob(x), TsValue::Blob(y)) => Some(x.values().cmp(y.values())),
        _ => None,
    }
}

fn parse_data_type_name(s: &str) -> Result<TSDataType> {
    match s.to_ascii_uppercase().as_str() {
        "BOOLEAN" => Ok(TSDataType::Boolean),
        "INT32" => Ok(TSDataType::Int32),
        "INT64" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "BLOB" => Ok(TSDataType::Blob),
        "OBJECT" => Ok(TSDataType::Object),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        "DATE" => Ok(TSDataType::Date),
        other => Err(TsFileError::InvalidArgument(format!(
            "unknown TSDataType in filter: {other}"
        ))),
    }
}

fn parse_ts_value(dt: TSDataType, v: &Value) -> Result<TsValue> {
    match dt {
        TSDataType::Boolean => v
            .as_bool()
            .map(TsValue::Boolean)
            .ok_or_else(|| TsFileError::InvalidArgument("expected boolean value".into())),
        TSDataType::Int32 => v
            .as_i64()
            .map(|n| TsValue::Int32(n as i32))
            .ok_or_else(|| TsFileError::InvalidArgument("expected int32 value".into())),
        TSDataType::Date => {
            if let Some(s) = v.as_str() {
                Ok(TsValue::Date(parse_date_expression_to_int(s)?))
            } else if let Some(n) = v.as_i64() {
                Ok(TsValue::Date(n as i32))
            } else {
                Err(TsFileError::InvalidArgument("expected date value".into()))
            }
        }
        TSDataType::Int64 => v
            .as_i64()
            .map(TsValue::Int64)
            .ok_or_else(|| TsFileError::InvalidArgument("expected int64 value".into())),
        TSDataType::Timestamp => v
            .as_i64()
            .map(TsValue::Timestamp)
            .ok_or_else(|| TsFileError::InvalidArgument("expected timestamp value".into())),
        TSDataType::Float => {
            if let Some(f) = v.as_f64() {
                Ok(TsValue::Float(f as f32))
            } else if let Some(s) = v.as_str() {
                s.parse::<f32>()
                    .map(TsValue::Float)
                    .map_err(|_| TsFileError::InvalidArgument(format!("invalid float: {s}")))
            } else {
                Err(TsFileError::InvalidArgument("expected float value".into()))
            }
        }
        TSDataType::Double => {
            if let Some(f) = v.as_f64() {
                Ok(TsValue::Double(f))
            } else if let Some(s) = v.as_str() {
                s.parse::<f64>()
                    .map(TsValue::Double)
                    .map_err(|_| TsFileError::InvalidArgument(format!("invalid double: {s}")))
            } else {
                Err(TsFileError::InvalidArgument("expected double value".into()))
            }
        }
        TSDataType::Text => v
            .as_str()
            .map(|s| TsValue::Text(Binary::from_str_utf8(s)))
            .ok_or_else(|| TsFileError::InvalidArgument("expected text value".into())),
        TSDataType::String => v
            .as_str()
            .map(|s| TsValue::String(Binary::from_str_utf8(s)))
            .ok_or_else(|| TsFileError::InvalidArgument("expected string value".into())),
        TSDataType::Blob | TSDataType::Object => {
            let s = v.as_str().ok_or_else(|| {
                TsFileError::InvalidArgument("expected hex string for blob".into())
            })?;
            let hex = s.strip_prefix("0x").unwrap_or(s);
            if hex.len() % 2 != 0 {
                return Err(TsFileError::InvalidArgument("odd hex length".into()));
            }
            let mut bytes = Vec::with_capacity(hex.len() / 2);
            for i in (0..hex.len()).step_by(2) {
                let b = u8::from_str_radix(&hex[i..i + 2], 16)
                    .map_err(|_| TsFileError::InvalidArgument("invalid hex byte".into()))?;
                bytes.push(b);
            }
            Ok(TsValue::Blob(Binary::new(bytes)))
        }
        other => Err(TsFileError::InvalidArgument(format!(
            "unsupported filter data type: {other:?}"
        ))),
    }
}
