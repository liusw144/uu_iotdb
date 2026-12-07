// Ported from: iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/utils/TimePartitionUtils.java#TimePartitionUtils

/// Overflow-safe time partition calculator (`TimePartitionUtils.java`).
/// Uses exact `i128` arithmetic matching Java's `BigInteger` boundary handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimePartitionCalculator {
    origin: i64,
    interval: i64,
    lower_bound_without_overflow: i64,
    upper_bound_without_overflow: i64,
}

impl Default for TimePartitionCalculator {
    fn default() -> Self {
        Self::new(0, 604_800_000)
    }
}

impl TimePartitionCalculator {
    pub fn new(origin: i64, interval: i64) -> Self {
        assert!(interval > 0, "time_partition_interval must be > 0");
        let min_part = Self::partition_id_i128(i64::MIN, origin, interval);
        let max_part = Self::partition_id_i128(i64::MAX, origin, interval);
        let lower_overflow = min_part < i64::MIN as i128;
        let upper_overflow = max_part > i64::MAX as i128;

        let first_part = min_part.max(i64::MIN as i128);
        let mut first_start = Self::start_time_i128(first_part, origin, interval);
        if lower_overflow || first_start < i64::MIN as i128 {
            first_start += interval as i128;
        }
        let lower_bound_without_overflow = saturate_i128_to_i64(first_start);

        let last_part = max_part.min(i64::MAX as i128);
        let last_start = if upper_overflow {
            Self::start_time_i128(last_part + 1, origin, interval)
        } else {
            Self::start_time_i128(last_part, origin, interval)
        };
        let upper_bound_without_overflow = saturate_i128_to_i64(last_start);

        Self {
            origin,
            interval,
            lower_bound_without_overflow,
            upper_bound_without_overflow,
        }
    }

    #[inline]
    pub const fn origin(&self) -> i64 {
        self.origin
    }

    #[inline]
    pub const fn interval(&self) -> i64 {
        self.interval
    }

    #[inline]
    fn partition_id_i128(time: i64, origin: i64, interval: i64) -> i128 {
        ((time as i128) - (origin as i128)).div_euclid(interval as i128)
    }

    #[inline]
    fn start_time_i128(partition_id: i128, origin: i64, interval: i64) -> i128 {
        partition_id * (interval as i128) + (origin as i128)
    }

    /// Mirrors `TimePartitionUtils.getTimePartitionId(long time)`.
    pub fn time_partition_id(&self, time: i64) -> i64 {
        saturate_i128_to_i64(Self::partition_id_i128(time, self.origin, self.interval))
    }

    /// Mirrors `TimePartitionUtils.getTimePartitionStartTime(long partitionId)`.
    pub fn time_partition_start_time(&self, partition_id: i64) -> i64 {
        saturate_i128_to_i64(Self::start_time_i128(
            partition_id as i128,
            self.origin,
            self.interval,
        ))
    }

    /// Mirrors `TimePartitionUtils.getTimePartitionLowerBound(long time)`.
    pub fn time_partition_lower_bound(&self, time: i64) -> i64 {
        if time < self.lower_bound_without_overflow {
            return i64::MIN;
        }
        if time >= self.upper_bound_without_overflow {
            return self.upper_bound_without_overflow;
        }
        self.time_partition_start_time(self.time_partition_id(time))
    }

    /// Mirrors `TimePartitionUtils.getTimePartitionUpperBound(long time)`.
    pub fn time_partition_upper_bound(&self, time: i64) -> i64 {
        if time >= self.upper_bound_without_overflow {
            return i64::MAX;
        }
        if time < self.lower_bound_without_overflow {
            return self.lower_bound_without_overflow;
        }
        self.time_partition_lower_bound(time)
            .saturating_add(self.interval)
    }

    /// Mirrors `TimePartitionUtils.getTimePartitionEndTime(long time)`.
    pub fn time_partition_end_time(&self, time: i64) -> i64 {
        let upper = self.time_partition_upper_bound(time);
        if upper != i64::MAX {
            return upper - 1;
        }
        if self.time_partition_lower_bound(time) == self.time_partition_lower_bound(i64::MAX) {
            i64::MAX
        } else {
            i64::MAX - 1
        }
    }

    /// Mirrors `TimePartitionUtils.isTimePartitionStartTime(long time)`.
    pub fn is_time_partition_start_time(&self, time: i64) -> bool {
        self.time_partition_lower_bound(time) == time
    }
}

#[inline]
fn saturate_i128_to_i64(v: i128) -> i64 {
    if v < i64::MIN as i128 {
        i64::MIN
    } else if v > i64::MAX as i128 {
        i64::MAX
    } else {
        v as i64
    }
}
