// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/Statistics.java#Statistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/BooleanStatistics.java#BooleanStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/IntegerStatistics.java#IntegerStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/DateStatistics.java#DateStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/LongStatistics.java#LongStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/TimestampStatistics.java#TimestampStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/FloatStatistics.java#FloatStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/DoubleStatistics.java#DoubleStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/BinaryStatistics.java#BinaryStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/StringStatistics.java#StringStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/BlobStatistics.java#BlobStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/ObjectStatistics.java#ObjectStatistics
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/statistics/TimeStatistics.java#TimeStatistics

use std::io::{Read, Write};

use crate::enums::TSDataType;
use crate::error::{Result, TsFileError};
use crate::utils::binary::Binary;
use crate::utils::io::{
    read_binary_slice, read_bool_reader, read_bool_slice, read_f32_slice, read_f64_slice,
    read_i32_reader, read_i32_slice, read_i64_reader, read_i64_slice, write_binary, write_bool,
    write_f32, write_f64, write_i32, write_i64,
};
use crate::utils::varint::{
    read_unsigned_var_int_reader, read_unsigned_var_int_slice, u_var_int_size,
    write_unsigned_var_int,
};

#[inline]
fn read_f32_reader(reader: &mut impl Read) -> Result<f32> {
    let mut b = [0u8; 4];
    reader.read_exact(&mut b)?;
    Ok(f32::from_bits(u32::from_be_bytes(b)))
}

#[inline]
fn read_f64_reader(reader: &mut impl Read) -> Result<f64> {
    let mut b = [0u8; 8];
    reader.read_exact(&mut b)?;
    Ok(f64::from_bits(u64::from_be_bytes(b)))
}

#[inline]
fn read_binary_reader(reader: &mut impl Read) -> Result<Binary> {
    let len = read_i32_reader(reader)?;
    if len < 0 {
        return Err(TsFileError::Corrupted(format!(
            "negative Binary length in Statistics: {len}"
        )));
    }
    let ulen = len as usize;
    if ulen > 64 * 1024 * 1024 {
        return Err(TsFileError::Corrupted(format!(
            "Binary length {ulen} in Statistics exceeds 64 MiB safety limit"
        )));
    }
    let mut bytes = vec![0u8; ulen];
    reader.read_exact(&mut bytes)?;
    Ok(Binary::new(bytes))
}

/// Common header fields shared by every `Statistics<T>` subclass in Java TsFile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsHeader {
    pub is_empty: bool,
    pub count: i32,
    pub start_time: i64,
    pub end_time: i64,
}

impl Default for StatsHeader {
    fn default() -> Self {
        Self::new()
    }
}

impl StatsHeader {
    pub const fn new() -> Self {
        Self {
            is_empty: true,
            count: 0,
            start_time: i64::MAX,
            end_time: i64::MIN,
        }
    }

    #[inline]
    pub fn update_time(&mut self, time: i64) {
        if time < self.start_time {
            self.start_time = time;
        }
        if time > self.end_time {
            self.end_time = time;
        }
        self.count = self.count.wrapping_add(1);
    }

    #[inline]
    pub fn update_time_batch(&mut self, times: &[i64]) {
        if times.is_empty() {
            return;
        }
        if times[0] < self.start_time {
            self.start_time = times[0];
        }
        let last = times[times.len() - 1];
        if last > self.end_time {
            self.end_time = last;
        }
        self.count = self.count.wrapping_add(times.len() as i32);
    }

    #[inline]
    pub fn merge_header(&mut self, other: &Self) {
        if other.start_time < self.start_time {
            self.start_time = other.start_time;
        }
        if other.end_time > self.end_time {
            self.end_time = other.end_time;
        }
        self.count = self.count.wrapping_add(other.count);
    }

    #[inline]
    pub const fn serialized_header_size(&self) -> usize {
        u_var_int_size(self.count as u32) + 16
    }

    pub fn serialize_header(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_unsigned_var_int(self.count as u32, out)?;
        n += write_i64(self.start_time, out)?;
        n += write_i64(self.end_time, out)?;
        Ok(n)
    }

    pub fn deserialize_header_slice(buf: &mut &[u8]) -> Result<Self> {
        let count = read_unsigned_var_int_slice(buf)? as i32;
        let start_time = read_i64_slice(buf)?;
        let end_time = read_i64_slice(buf)?;
        Ok(Self {
            is_empty: false,
            count,
            start_time,
            end_time,
        })
    }

    pub fn deserialize_header_reader(reader: &mut impl Read) -> Result<Self> {
        let count = read_unsigned_var_int_reader(reader)? as i32;
        let start_time = read_i64_reader(reader)?;
        let end_time = read_i64_reader(reader)?;
        Ok(Self {
            is_empty: false,
            count,
            start_time,
            end_time,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BooleanStatistics {
    pub header: StatsHeader,
    first_value: bool,
    last_value: bool,
    sum_value: i64,
}

impl BooleanStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
            first_value: false,
            last_value: false,
            sum_value: 0,
        }
    }

    pub fn initialize_stats(&mut self, first: bool, last: bool, sum: i64) {
        self.first_value = first;
        self.last_value = last;
        self.sum_value = sum;
    }

    pub fn update_stats(&mut self, value: bool) {
        let add = if value { 1 } else { 0 };
        if self.header.is_empty {
            self.initialize_stats(value, value, add);
            self.header.is_empty = false;
        } else {
            self.last_value = value;
            self.sum_value = self.sum_value.wrapping_add(add);
        }
    }

    pub fn update(&mut self, time: i64, value: bool) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[bool]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        for &v in &values[..n] {
            self.update_stats(v);
        }
    }

    fn merge_value(&mut self, first: bool, last: bool, start_time: i64, end_time: i64, sum: i64) {
        if self.header.is_empty {
            self.initialize_stats(first, last, sum);
            self.header.is_empty = false;
        } else {
            if start_time <= self.header.start_time {
                self.first_value = first;
            }
            if end_time >= self.header.end_time {
                self.last_value = last;
            }
            self.sum_value = self.sum_value.wrapping_add(sum);
        }
    }

    #[inline]
    pub const fn first_value(&self) -> bool {
        self.first_value
    }

    #[inline]
    pub const fn last_value(&self) -> bool {
        self.last_value
    }

    #[inline]
    pub const fn sum_long_value(&self) -> i64 {
        self.sum_value
    }

    #[inline]
    pub const fn sum_double_value(&self) -> f64 {
        self.sum_value as f64
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        10
    }

    pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_bool(self.first_value, out)?;
        n += write_bool(self.last_value, out)?;
        n += write_i64(self.sum_value, out)?;
        Ok(n)
    }

    pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.first_value = read_bool_slice(buf)?;
        self.last_value = read_bool_slice(buf)?;
        self.sum_value = read_i64_slice(buf)?;
        Ok(())
    }

    pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
        self.first_value = read_bool_reader(reader)?;
        self.last_value = read_bool_reader(reader)?;
        self.sum_value = read_i64_reader(reader)?;
        Ok(())
    }
}

macro_rules! int32_like_stats {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Default)]
        pub struct $name {
            pub header: StatsHeader,
            min_value: i32,
            max_value: i32,
            first_value: i32,
            last_value: i32,
            sum_value: i64,
        }

        impl $name {
            pub const fn new() -> Self {
                Self {
                    header: StatsHeader::new(),
                    min_value: 0,
                    max_value: 0,
                    first_value: 0,
                    last_value: 0,
                    sum_value: 0,
                }
            }

            pub fn initialize_stats(
                &mut self,
                min: i32,
                max: i32,
                first: i32,
                last: i32,
                sum: i64,
            ) {
                self.min_value = min;
                self.max_value = max;
                self.first_value = first;
                self.last_value = last;
                self.sum_value = sum;
            }

            pub fn update_stats(&mut self, value: i32) {
                if self.header.is_empty {
                    self.initialize_stats(value, value, value, value, value as i64);
                    self.header.is_empty = false;
                } else {
                    if value < self.min_value {
                        self.min_value = value;
                    }
                    if value > self.max_value {
                        self.max_value = value;
                    }
                    self.sum_value = self.sum_value.wrapping_add(value as i64);
                    self.last_value = value;
                }
            }

            pub fn update_min_max(&mut self, min_value: i32, max_value: i32) {
                if min_value < self.min_value {
                    self.min_value = min_value;
                }
                if max_value > self.max_value {
                    self.max_value = max_value;
                }
            }

            pub fn update(&mut self, time: i64, value: i32) {
                self.header.update_time(time);
                self.update_stats(value);
            }

            pub fn update_batch(&mut self, times: &[i64], values: &[i32]) {
                let n = times.len().min(values.len());
                if n == 0 {
                    return;
                }
                self.header.update_time_batch(&times[..n]);
                for &v in &values[..n] {
                    self.update_stats(v);
                }
            }

            #[allow(clippy::too_many_arguments)]
            fn merge_value(
                &mut self,
                min: i32,
                max: i32,
                first: i32,
                last: i32,
                sum: i64,
                start_time: i64,
                end_time: i64,
            ) {
                if self.header.is_empty {
                    self.initialize_stats(min, max, first, last, sum);
                    self.header.is_empty = false;
                } else {
                    if min < self.min_value {
                        self.min_value = min;
                    }
                    if max > self.max_value {
                        self.max_value = max;
                    }
                    self.sum_value = self.sum_value.wrapping_add(sum);
                    if start_time <= self.header.start_time {
                        self.first_value = first;
                    }
                    if end_time >= self.header.end_time {
                        self.last_value = last;
                    }
                }
            }

            #[inline]
            pub const fn min_value(&self) -> i32 {
                self.min_value
            }

            #[inline]
            pub const fn max_value(&self) -> i32 {
                self.max_value
            }

            #[inline]
            pub const fn first_value(&self) -> i32 {
                self.first_value
            }

            #[inline]
            pub const fn last_value(&self) -> i32 {
                self.last_value
            }

            #[inline]
            pub const fn sum_long_value(&self) -> i64 {
                self.sum_value
            }

            #[inline]
            pub const fn sum_double_value(&self) -> f64 {
                self.sum_value as f64
            }

            #[inline]
            pub const fn stats_size(&self) -> usize {
                24
            }

            pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
                let mut n = write_i32(self.min_value, out)?;
                n += write_i32(self.max_value, out)?;
                n += write_i32(self.first_value, out)?;
                n += write_i32(self.last_value, out)?;
                n += write_i64(self.sum_value, out)?;
                Ok(n)
            }

            pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
                self.min_value = read_i32_slice(buf)?;
                self.max_value = read_i32_slice(buf)?;
                self.first_value = read_i32_slice(buf)?;
                self.last_value = read_i32_slice(buf)?;
                self.sum_value = read_i64_slice(buf)?;
                Ok(())
            }

            pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
                self.min_value = read_i32_reader(reader)?;
                self.max_value = read_i32_reader(reader)?;
                self.first_value = read_i32_reader(reader)?;
                self.last_value = read_i32_reader(reader)?;
                self.sum_value = read_i64_reader(reader)?;
                Ok(())
            }
        }
    };
}

int32_like_stats!(IntegerStatistics);
int32_like_stats!(DateStatistics);

macro_rules! int64_like_stats {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Default)]
        pub struct $name {
            pub header: StatsHeader,
            min_value: i64,
            max_value: i64,
            first_value: i64,
            last_value: i64,
            sum_value: f64,
        }

        impl $name {
            pub const fn new() -> Self {
                Self {
                    header: StatsHeader::new(),
                    min_value: 0,
                    max_value: 0,
                    first_value: 0,
                    last_value: 0,
                    sum_value: 0.0,
                }
            }

            /// Matches `LongStatistics.initializeStats` (`this.sumValue += sum`).
            pub fn initialize_stats(
                &mut self,
                min: i64,
                max: i64,
                first: i64,
                last: i64,
                sum: f64,
            ) {
                self.min_value = min;
                self.max_value = max;
                self.first_value = first;
                self.last_value = last;
                self.sum_value += sum;
            }

            pub fn update_stats(&mut self, value: i64) {
                if self.header.is_empty {
                    self.initialize_stats(value, value, value, value, value as f64);
                    self.header.is_empty = false;
                } else {
                    if value < self.min_value {
                        self.min_value = value;
                    }
                    if value > self.max_value {
                        self.max_value = value;
                    }
                    self.sum_value += value as f64;
                    self.last_value = value;
                }
            }

            pub fn update_min_max(&mut self, min_value: i64, max_value: i64) {
                if min_value < self.min_value {
                    self.min_value = min_value;
                }
                if max_value > self.max_value {
                    self.max_value = max_value;
                }
            }

            pub fn update(&mut self, time: i64, value: i64) {
                self.header.update_time(time);
                self.update_stats(value);
            }

            pub fn update_batch(&mut self, times: &[i64], values: &[i64]) {
                let n = times.len().min(values.len());
                if n == 0 {
                    return;
                }
                self.header.update_time_batch(&times[..n]);
                for &v in &values[..n] {
                    self.update_stats(v);
                }
            }

            #[allow(clippy::too_many_arguments)]
            fn merge_value(
                &mut self,
                min: i64,
                max: i64,
                first: i64,
                last: i64,
                sum: f64,
                start_time: i64,
                end_time: i64,
            ) {
                if self.header.is_empty {
                    self.initialize_stats(min, max, first, last, sum);
                    self.header.is_empty = false;
                } else {
                    if min < self.min_value {
                        self.min_value = min;
                    }
                    if max > self.max_value {
                        self.max_value = max;
                    }
                    self.sum_value += sum;
                    if start_time <= self.header.start_time {
                        self.first_value = first;
                    }
                    if end_time >= self.header.end_time {
                        self.last_value = last;
                    }
                }
            }

            #[inline]
            pub const fn min_value(&self) -> i64 {
                self.min_value
            }

            #[inline]
            pub const fn max_value(&self) -> i64 {
                self.max_value
            }

            #[inline]
            pub const fn first_value(&self) -> i64 {
                self.first_value
            }

            #[inline]
            pub const fn last_value(&self) -> i64 {
                self.last_value
            }

            #[inline]
            pub const fn sum_double_value(&self) -> f64 {
                self.sum_value
            }

            #[inline]
            pub const fn stats_size(&self) -> usize {
                40
            }

            pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
                let mut n = write_i64(self.min_value, out)?;
                n += write_i64(self.max_value, out)?;
                n += write_i64(self.first_value, out)?;
                n += write_i64(self.last_value, out)?;
                n += write_f64(self.sum_value, out)?;
                Ok(n)
            }

            pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
                self.min_value = read_i64_slice(buf)?;
                self.max_value = read_i64_slice(buf)?;
                self.first_value = read_i64_slice(buf)?;
                self.last_value = read_i64_slice(buf)?;
                self.sum_value = read_f64_slice(buf)?;
                Ok(())
            }

            pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
                self.min_value = read_i64_reader(reader)?;
                self.max_value = read_i64_reader(reader)?;
                self.first_value = read_i64_reader(reader)?;
                self.last_value = read_i64_reader(reader)?;
                self.sum_value = read_f64_reader(reader)?;
                Ok(())
            }
        }
    };
}

int64_like_stats!(LongStatistics);
int64_like_stats!(TimestampStatistics);

#[derive(Debug, Clone, PartialEq, Default)]
pub struct FloatStatistics {
    pub header: StatsHeader,
    min_value: f32,
    max_value: f32,
    first_value: f32,
    last_value: f32,
    sum_value: f64,
}

impl FloatStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
            min_value: 0.0,
            max_value: 0.0,
            first_value: 0.0,
            last_value: 0.0,
            sum_value: 0.0,
        }
    }

    pub fn initialize_stats(&mut self, min: f32, max: f32, first: f32, last: f32, sum: f64) {
        self.min_value = min;
        self.max_value = max;
        self.first_value = first;
        self.last_value = last;
        self.sum_value = sum;
    }

    pub fn update_stats(&mut self, value: f32) {
        if self.header.is_empty {
            self.initialize_stats(value, value, value, value, value as f64);
            self.header.is_empty = false;
        } else {
            if value < self.min_value {
                self.min_value = value;
            }
            if value > self.max_value {
                self.max_value = value;
            }
            self.sum_value += value as f64;
            self.last_value = value;
        }
    }

    pub fn update_min_max(&mut self, min_value: f32, max_value: f32) {
        if min_value < self.min_value {
            self.min_value = min_value;
        }
        if max_value > self.max_value {
            self.max_value = max_value;
        }
    }

    pub fn update(&mut self, time: i64, value: f32) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[f32]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        for &v in &values[..n] {
            self.update_stats(v);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn merge_value(
        &mut self,
        min: f32,
        max: f32,
        first: f32,
        last: f32,
        sum: f64,
        start_time: i64,
        end_time: i64,
    ) {
        if self.header.is_empty {
            self.initialize_stats(min, max, first, last, sum);
            self.header.is_empty = false;
        } else {
            if min < self.min_value {
                self.min_value = min;
            }
            if max > self.max_value {
                self.max_value = max;
            }
            self.sum_value += sum;
            if start_time <= self.header.start_time {
                self.first_value = first;
            }
            if end_time >= self.header.end_time {
                self.last_value = last;
            }
        }
    }

    #[inline]
    pub const fn min_value(&self) -> f32 {
        self.min_value
    }

    #[inline]
    pub const fn max_value(&self) -> f32 {
        self.max_value
    }

    #[inline]
    pub const fn first_value(&self) -> f32 {
        self.first_value
    }

    #[inline]
    pub const fn last_value(&self) -> f32 {
        self.last_value
    }

    #[inline]
    pub const fn sum_double_value(&self) -> f64 {
        self.sum_value
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        24
    }

    pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_f32(self.min_value, out)?;
        n += write_f32(self.max_value, out)?;
        n += write_f32(self.first_value, out)?;
        n += write_f32(self.last_value, out)?;
        n += write_f64(self.sum_value, out)?;
        Ok(n)
    }

    pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.min_value = read_f32_slice(buf)?;
        self.max_value = read_f32_slice(buf)?;
        self.first_value = read_f32_slice(buf)?;
        self.last_value = read_f32_slice(buf)?;
        self.sum_value = read_f64_slice(buf)?;
        Ok(())
    }

    pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
        self.min_value = read_f32_reader(reader)?;
        self.max_value = read_f32_reader(reader)?;
        self.first_value = read_f32_reader(reader)?;
        self.last_value = read_f32_reader(reader)?;
        self.sum_value = read_f64_reader(reader)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct DoubleStatistics {
    pub header: StatsHeader,
    min_value: f64,
    max_value: f64,
    first_value: f64,
    last_value: f64,
    sum_value: f64,
}

impl DoubleStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
            min_value: 0.0,
            max_value: 0.0,
            first_value: 0.0,
            last_value: 0.0,
            sum_value: 0.0,
        }
    }

    pub fn initialize_stats(&mut self, min: f64, max: f64, first: f64, last: f64, sum: f64) {
        self.min_value = min;
        self.max_value = max;
        self.first_value = first;
        self.last_value = last;
        self.sum_value = sum;
    }

    pub fn update_stats(&mut self, value: f64) {
        if self.header.is_empty {
            self.initialize_stats(value, value, value, value, value);
            self.header.is_empty = false;
        } else {
            if value < self.min_value {
                self.min_value = value;
            }
            if value > self.max_value {
                self.max_value = value;
            }
            self.sum_value += value;
            self.last_value = value;
        }
    }

    pub fn update_min_max(&mut self, min_value: f64, max_value: f64) {
        if min_value < self.min_value {
            self.min_value = min_value;
        }
        if max_value > self.max_value {
            self.max_value = max_value;
        }
    }

    pub fn update(&mut self, time: i64, value: f64) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[f64]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        for &v in &values[..n] {
            self.update_stats(v);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn merge_value(
        &mut self,
        min: f64,
        max: f64,
        first: f64,
        last: f64,
        sum: f64,
        start_time: i64,
        end_time: i64,
    ) {
        if self.header.is_empty {
            self.initialize_stats(min, max, first, last, sum);
            self.header.is_empty = false;
        } else {
            if min < self.min_value {
                self.min_value = min;
            }
            if max > self.max_value {
                self.max_value = max;
            }
            self.sum_value += sum;
            if start_time <= self.header.start_time {
                self.first_value = first;
            }
            if end_time >= self.header.end_time {
                self.last_value = last;
            }
        }
    }

    #[inline]
    pub const fn min_value(&self) -> f64 {
        self.min_value
    }

    #[inline]
    pub const fn max_value(&self) -> f64 {
        self.max_value
    }

    #[inline]
    pub const fn first_value(&self) -> f64 {
        self.first_value
    }

    #[inline]
    pub const fn last_value(&self) -> f64 {
        self.last_value
    }

    #[inline]
    pub const fn sum_double_value(&self) -> f64 {
        self.sum_value
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        40
    }

    pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_f64(self.min_value, out)?;
        n += write_f64(self.max_value, out)?;
        n += write_f64(self.first_value, out)?;
        n += write_f64(self.last_value, out)?;
        n += write_f64(self.sum_value, out)?;
        Ok(n)
    }

    pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.min_value = read_f64_slice(buf)?;
        self.max_value = read_f64_slice(buf)?;
        self.first_value = read_f64_slice(buf)?;
        self.last_value = read_f64_slice(buf)?;
        self.sum_value = read_f64_slice(buf)?;
        Ok(())
    }

    pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
        self.min_value = read_f64_reader(reader)?;
        self.max_value = read_f64_reader(reader)?;
        self.first_value = read_f64_reader(reader)?;
        self.last_value = read_f64_reader(reader)?;
        self.sum_value = read_f64_reader(reader)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BinaryStatistics {
    pub header: StatsHeader,
    first_value: Binary,
    last_value: Binary,
}

impl BinaryStatistics {
    pub fn new() -> Self {
        Self {
            header: StatsHeader::new(),
            first_value: Binary::new(Vec::new()),
            last_value: Binary::new(Vec::new()),
        }
    }

    pub fn initialize_stats(&mut self, first: Binary, last: Binary) {
        self.first_value = first;
        self.last_value = last;
    }

    pub fn update_stats(&mut self, value: &Binary) {
        if self.header.is_empty {
            self.initialize_stats(value.clone(), value.clone());
            self.header.is_empty = false;
        } else {
            self.last_value = value.clone();
        }
    }

    pub fn update(&mut self, time: i64, value: &Binary) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[Binary]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        for v in &values[..n] {
            self.update_stats(v);
        }
    }

    fn merge_value(&mut self, first: &Binary, last: &Binary, start_time: i64, end_time: i64) {
        if self.header.is_empty {
            self.initialize_stats(first.clone(), last.clone());
            self.header.is_empty = false;
        } else {
            if start_time <= self.header.start_time {
                self.first_value = first.clone();
            }
            if end_time >= self.header.end_time {
                self.last_value = last.clone();
            }
        }
    }

    #[inline]
    pub const fn first_value(&self) -> &Binary {
        &self.first_value
    }

    #[inline]
    pub const fn last_value(&self) -> &Binary {
        &self.last_value
    }

    #[inline]
    pub fn stats_size(&self) -> usize {
        8 + self.first_value.len() + self.last_value.len()
    }

    pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_binary(&self.first_value, out)?;
        n += write_binary(&self.last_value, out)?;
        Ok(n)
    }

    pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.first_value = read_binary_slice(buf)?;
        self.last_value = read_binary_slice(buf)?;
        Ok(())
    }

    pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
        self.first_value = read_binary_reader(reader)?;
        self.last_value = read_binary_reader(reader)?;
        Ok(())
    }
}

/// `STRING` statistics (`org.apache.tsfile.file.metadata.statistics.StringStatistics`).
///
/// Note wire order in `StringStatistics.serializeStats`:
/// `firstValue`, `lastValue`, `minValue`, `maxValue` (differs from numeric `min, max, first, last`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StringStatistics {
    pub header: StatsHeader,
    first_value: Binary,
    last_value: Binary,
    min_value: Binary,
    max_value: Binary,
}

impl StringStatistics {
    pub fn new() -> Self {
        Self {
            header: StatsHeader::new(),
            first_value: Binary::new(Vec::new()),
            last_value: Binary::new(Vec::new()),
            min_value: Binary::new(Vec::new()),
            max_value: Binary::new(Vec::new()),
        }
    }

    pub fn initialize_stats(&mut self, first: Binary, last: Binary, min: Binary, max: Binary) {
        self.first_value = first;
        self.last_value = last;
        self.min_value = min;
        self.max_value = max;
    }

    pub fn update_stats(&mut self, value: &Binary) {
        if self.header.is_empty {
            self.initialize_stats(value.clone(), value.clone(), value.clone(), value.clone());
            self.header.is_empty = false;
        } else {
            if *value < self.min_value {
                self.min_value = value.clone();
            }
            if *value > self.max_value {
                self.max_value = value.clone();
            }
            self.last_value = value.clone();
        }
    }

    pub fn update(&mut self, time: i64, value: &Binary) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[Binary]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        for v in &values[..n] {
            self.update_stats(v);
        }
    }

    fn merge_value(
        &mut self,
        first: &Binary,
        last: &Binary,
        min: &Binary,
        max: &Binary,
        start_time: i64,
        end_time: i64,
    ) {
        if self.header.is_empty {
            self.initialize_stats(first.clone(), last.clone(), min.clone(), max.clone());
            self.header.is_empty = false;
        } else {
            if *min < self.min_value {
                self.min_value = min.clone();
            }
            if *max > self.max_value {
                self.max_value = max.clone();
            }
            if start_time <= self.header.start_time {
                self.first_value = first.clone();
            }
            if end_time >= self.header.end_time {
                self.last_value = last.clone();
            }
        }
    }

    #[inline]
    pub const fn first_value(&self) -> &Binary {
        &self.first_value
    }

    #[inline]
    pub const fn last_value(&self) -> &Binary {
        &self.last_value
    }

    #[inline]
    pub const fn min_value(&self) -> &Binary {
        &self.min_value
    }

    #[inline]
    pub const fn max_value(&self) -> &Binary {
        &self.max_value
    }

    #[inline]
    pub fn stats_size(&self) -> usize {
        16 + self.first_value.len()
            + self.last_value.len()
            + self.min_value.len()
            + self.max_value.len()
    }

    pub fn serialize_stats(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_binary(&self.first_value, out)?;
        n += write_binary(&self.last_value, out)?;
        n += write_binary(&self.min_value, out)?;
        n += write_binary(&self.max_value, out)?;
        Ok(n)
    }

    pub fn deserialize_stats_slice(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.first_value = read_binary_slice(buf)?;
        self.last_value = read_binary_slice(buf)?;
        self.min_value = read_binary_slice(buf)?;
        self.max_value = read_binary_slice(buf)?;
        Ok(())
    }

    pub fn deserialize_stats_reader(&mut self, reader: &mut impl Read) -> Result<()> {
        self.first_value = read_binary_reader(reader)?;
        self.last_value = read_binary_reader(reader)?;
        self.min_value = read_binary_reader(reader)?;
        self.max_value = read_binary_reader(reader)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BlobStatistics {
    pub header: StatsHeader,
}

impl BlobStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
        }
    }

    pub fn update_stats(&mut self, _value: &Binary) {
        if self.header.is_empty {
            self.header.is_empty = false;
        }
    }

    pub fn update(&mut self, time: i64, value: &Binary) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[Binary]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        self.header.is_empty = false;
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjectStatistics {
    pub header: StatsHeader,
}

impl ObjectStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
        }
    }

    pub fn update_stats(&mut self, _value: &Binary) {
        if self.header.is_empty {
            self.header.is_empty = false;
        }
    }

    pub fn update(&mut self, time: i64, value: &Binary) {
        self.header.update_time(time);
        self.update_stats(value);
    }

    pub fn update_batch(&mut self, times: &[i64], values: &[Binary]) {
        let n = times.len().min(values.len());
        if n == 0 {
            return;
        }
        self.header.update_time_batch(&times[..n]);
        self.header.is_empty = false;
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        0
    }
}

/// Time-column statistics for aligned series (`TSDataType::Vector` -> `TimeStatistics` in Java).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TimeStatistics {
    pub header: StatsHeader,
}

impl TimeStatistics {
    pub const fn new() -> Self {
        Self {
            header: StatsHeader::new(),
        }
    }

    pub fn update(&mut self, time: i64) {
        self.header.update_time(time);
        self.header.is_empty = false;
    }

    pub fn update_batch(&mut self, times: &[i64]) {
        if times.is_empty() {
            return;
        }
        self.header.update_time_batch(times);
        self.header.is_empty = false;
    }

    #[inline]
    pub const fn min_value(&self) -> i64 {
        self.header.start_time
    }

    #[inline]
    pub const fn max_value(&self) -> i64 {
        self.header.end_time
    }

    #[inline]
    pub const fn first_value(&self) -> i64 {
        self.header.start_time
    }

    #[inline]
    pub const fn last_value(&self) -> i64 {
        self.header.end_time
    }

    #[inline]
    pub const fn stats_size(&self) -> usize {
        0
    }
}

/// Unified typed TsFile `Statistics` enum covering all 12 concrete Java `Statistics<T>` subclasses.
#[derive(Debug, Clone, PartialEq)]
pub enum Statistics {
    Boolean(BooleanStatistics),
    Int32(IntegerStatistics),
    Date(DateStatistics),
    Int64(LongStatistics),
    Timestamp(TimestampStatistics),
    Float(FloatStatistics),
    Double(DoubleStatistics),
    Text(BinaryStatistics),
    String(StringStatistics),
    Blob(BlobStatistics),
    Object(ObjectStatistics),
    Time(TimeStatistics),
}

impl Statistics {
    /// Mirrors `Statistics.getStatsByType(TSDataType)`.
    pub fn new_by_type(data_type: TSDataType) -> Result<Self> {
        match data_type {
            TSDataType::Boolean => Ok(Self::Boolean(BooleanStatistics::new())),
            TSDataType::Int32 => Ok(Self::Int32(IntegerStatistics::new())),
            TSDataType::Date => Ok(Self::Date(DateStatistics::new())),
            TSDataType::Int64 => Ok(Self::Int64(LongStatistics::new())),
            TSDataType::Timestamp => Ok(Self::Timestamp(TimestampStatistics::new())),
            TSDataType::Float => Ok(Self::Float(FloatStatistics::new())),
            TSDataType::Double => Ok(Self::Double(DoubleStatistics::new())),
            TSDataType::Text => Ok(Self::Text(BinaryStatistics::new())),
            TSDataType::String => Ok(Self::String(StringStatistics::new())),
            TSDataType::Blob => Ok(Self::Blob(BlobStatistics::new())),
            TSDataType::Object => Ok(Self::Object(ObjectStatistics::new())),
            TSDataType::Vector => Ok(Self::Time(TimeStatistics::new())),
            TSDataType::Unknown => Err(TsFileError::InvalidDataType(data_type as u8)),
        }
    }

    #[inline]
    pub const fn data_type(&self) -> TSDataType {
        match self {
            Self::Boolean(_) => TSDataType::Boolean,
            Self::Int32(_) => TSDataType::Int32,
            Self::Date(_) => TSDataType::Date,
            Self::Int64(_) => TSDataType::Int64,
            Self::Timestamp(_) => TSDataType::Timestamp,
            Self::Float(_) => TSDataType::Float,
            Self::Double(_) => TSDataType::Double,
            Self::Text(_) => TSDataType::Text,
            Self::String(_) => TSDataType::String,
            Self::Blob(_) => TSDataType::Blob,
            Self::Object(_) => TSDataType::Object,
            Self::Time(_) => TSDataType::Vector,
        }
    }

    #[inline]
    pub const fn header(&self) -> &StatsHeader {
        match self {
            Self::Boolean(s) => &s.header,
            Self::Int32(s) => &s.header,
            Self::Date(s) => &s.header,
            Self::Int64(s) => &s.header,
            Self::Timestamp(s) => &s.header,
            Self::Float(s) => &s.header,
            Self::Double(s) => &s.header,
            Self::Text(s) => &s.header,
            Self::String(s) => &s.header,
            Self::Blob(s) => &s.header,
            Self::Object(s) => &s.header,
            Self::Time(s) => &s.header,
        }
    }

    #[inline]
    pub fn header_mut(&mut self) -> &mut StatsHeader {
        match self {
            Self::Boolean(s) => &mut s.header,
            Self::Int32(s) => &mut s.header,
            Self::Date(s) => &mut s.header,
            Self::Int64(s) => &mut s.header,
            Self::Timestamp(s) => &mut s.header,
            Self::Float(s) => &mut s.header,
            Self::Double(s) => &mut s.header,
            Self::Text(s) => &mut s.header,
            Self::String(s) => &mut s.header,
            Self::Blob(s) => &mut s.header,
            Self::Object(s) => &mut s.header,
            Self::Time(s) => &mut s.header,
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.header().is_empty
    }

    #[inline]
    pub fn set_empty(&mut self, empty: bool) {
        self.header_mut().is_empty = empty;
    }

    #[inline]
    pub const fn count(&self) -> i32 {
        self.header().count
    }

    #[inline]
    pub fn set_count(&mut self, count: i32) {
        self.header_mut().count = count;
    }

    #[inline]
    pub const fn start_time(&self) -> i64 {
        self.header().start_time
    }

    #[inline]
    pub fn set_start_time(&mut self, start_time: i64) {
        self.header_mut().start_time = start_time;
    }

    #[inline]
    pub const fn end_time(&self) -> i64 {
        self.header().end_time
    }

    #[inline]
    pub fn set_end_time(&mut self, end_time: i64) {
        self.header_mut().end_time = end_time;
    }

    #[inline]
    pub const fn has_null_value(&self, time_row_count: i64) -> bool {
        (self.count() as i64) != time_row_count
    }

    /// Mirrors `Statistics.isSatisfyMerge(from, to)`.
    #[inline]
    pub const fn is_satisfy_merge(from: TSDataType, to: TSDataType) -> bool {
        if from as u8 == to as u8 {
            return true;
        }
        let involves_text_or_string = matches!(
            (from, to),
            (
                TSDataType::String | TSDataType::Text,
                TSDataType::Int32
                    | TSDataType::Int64
                    | TSDataType::Float
                    | TSDataType::Double
                    | TSDataType::Boolean
                    | TSDataType::Timestamp
                    | TSDataType::Date
                    | TSDataType::Blob
                    | TSDataType::String
                    | TSDataType::Text
            ) | (
                TSDataType::Int32
                    | TSDataType::Int64
                    | TSDataType::Float
                    | TSDataType::Double
                    | TSDataType::Boolean
                    | TSDataType::Timestamp
                    | TSDataType::Date
                    | TSDataType::Blob,
                TSDataType::String | TSDataType::Text
            )
        );
        !involves_text_or_string
    }

    /// Mirrors `Statistics.canMerge(from, to)`.
    #[inline]
    pub const fn can_merge(from: TSDataType, to: TSDataType) -> bool {
        to.is_compatible(from) && Self::is_satisfy_merge(from, to)
    }

    /// Mirrors `Statistics.getStatsSize()`.
    #[inline]
    pub fn stats_size(&self) -> usize {
        match self {
            Self::Boolean(s) => s.stats_size(),
            Self::Int32(s) => s.stats_size(),
            Self::Date(s) => s.stats_size(),
            Self::Int64(s) => s.stats_size(),
            Self::Timestamp(s) => s.stats_size(),
            Self::Float(s) => s.stats_size(),
            Self::Double(s) => s.stats_size(),
            Self::Text(s) => s.stats_size(),
            Self::String(s) => s.stats_size(),
            Self::Blob(s) => s.stats_size(),
            Self::Object(s) => s.stats_size(),
            Self::Time(s) => s.stats_size(),
        }
    }

    /// Mirrors `Statistics.getSerializedSize()`.
    #[inline]
    pub fn serialized_size(&self) -> usize {
        self.header().serialized_header_size() + self.stats_size()
    }

    /// Mirrors `Statistics.serialize(OutputStream)`.
    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = self.header().serialize_header(out)?;
        n += match self {
            Self::Boolean(s) => s.serialize_stats(out)?,
            Self::Int32(s) => s.serialize_stats(out)?,
            Self::Date(s) => s.serialize_stats(out)?,
            Self::Int64(s) => s.serialize_stats(out)?,
            Self::Timestamp(s) => s.serialize_stats(out)?,
            Self::Float(s) => s.serialize_stats(out)?,
            Self::Double(s) => s.serialize_stats(out)?,
            Self::Text(s) => s.serialize_stats(out)?,
            Self::String(s) => s.serialize_stats(out)?,
            Self::Blob(_) | Self::Object(_) | Self::Time(_) => 0,
        };
        Ok(n)
    }

    /// Mirrors `Statistics.deserialize(ByteBuffer, TSDataType)`.
    pub fn deserialize_slice(buf: &mut &[u8], data_type: TSDataType) -> Result<Self> {
        let mut stats = Self::new_by_type(data_type)?;
        let header = StatsHeader::deserialize_header_slice(buf)?;
        *stats.header_mut() = header;
        match &mut stats {
            Self::Boolean(s) => s.deserialize_stats_slice(buf)?,
            Self::Int32(s) => s.deserialize_stats_slice(buf)?,
            Self::Date(s) => s.deserialize_stats_slice(buf)?,
            Self::Int64(s) => s.deserialize_stats_slice(buf)?,
            Self::Timestamp(s) => s.deserialize_stats_slice(buf)?,
            Self::Float(s) => s.deserialize_stats_slice(buf)?,
            Self::Double(s) => s.deserialize_stats_slice(buf)?,
            Self::Text(s) => s.deserialize_stats_slice(buf)?,
            Self::String(s) => s.deserialize_stats_slice(buf)?,
            Self::Blob(_) | Self::Object(_) | Self::Time(_) => {}
        }
        stats.set_empty(false);
        Ok(stats)
    }

    /// Mirrors `Statistics.deserialize(InputStream, TSDataType)`.
    pub fn deserialize_reader(reader: &mut impl Read, data_type: TSDataType) -> Result<Self> {
        let mut stats = Self::new_by_type(data_type)?;
        let header = StatsHeader::deserialize_header_reader(reader)?;
        *stats.header_mut() = header;
        match &mut stats {
            Self::Boolean(s) => s.deserialize_stats_reader(reader)?,
            Self::Int32(s) => s.deserialize_stats_reader(reader)?,
            Self::Date(s) => s.deserialize_stats_reader(reader)?,
            Self::Int64(s) => s.deserialize_stats_reader(reader)?,
            Self::Timestamp(s) => s.deserialize_stats_reader(reader)?,
            Self::Float(s) => s.deserialize_stats_reader(reader)?,
            Self::Double(s) => s.deserialize_stats_reader(reader)?,
            Self::Text(s) => s.deserialize_stats_reader(reader)?,
            Self::String(s) => s.deserialize_stats_reader(reader)?,
            Self::Blob(_) | Self::Object(_) | Self::Time(_) => {}
        }
        stats.set_empty(false);
        Ok(stats)
    }

    pub fn sum_double_value(&self) -> Result<f64> {
        match self {
            Self::Boolean(s) => Ok(s.sum_double_value()),
            Self::Int32(s) => Ok(s.sum_double_value()),
            Self::Date(s) => Ok(s.sum_double_value()),
            Self::Int64(s) => Ok(s.sum_double_value()),
            Self::Timestamp(s) => Ok(s.sum_double_value()),
            Self::Float(s) => Ok(s.sum_double_value()),
            Self::Double(s) => Ok(s.sum_double_value()),
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support double sum",
                other.data_type()
            ))),
        }
    }

    pub fn sum_long_value(&self) -> Result<i64> {
        match self {
            Self::Boolean(s) => Ok(s.sum_long_value()),
            Self::Int32(s) => Ok(s.sum_long_value()),
            Self::Date(s) => Ok(s.sum_long_value()),
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support long sum",
                other.data_type()
            ))),
        }
    }

    /// Returns the first value recorded in this statistics block as a [`crate::reader::TsValue`],
    /// or `None` if empty or unsupported (`Blob`/`Object`/`Time`).
    pub fn first_ts_value(&self) -> Option<crate::reader::TsValue> {
        use crate::reader::TsValue;
        if self.is_empty() || self.count() <= 0 {
            return None;
        }
        match self {
            Self::Boolean(s) => Some(TsValue::Boolean(s.first_value())),
            Self::Int32(s) => Some(TsValue::Int32(s.first_value)),
            Self::Date(s) => Some(TsValue::Date(s.first_value)),
            Self::Int64(s) => Some(TsValue::Int64(s.first_value)),
            Self::Timestamp(s) => Some(TsValue::Timestamp(s.first_value)),
            Self::Float(s) => Some(TsValue::Float(s.first_value)),
            Self::Double(s) => Some(TsValue::Double(s.first_value)),
            Self::Text(s) => Some(TsValue::Text(s.first_value().clone())),
            Self::String(s) => Some(TsValue::String(s.first_value().clone())),
            Self::Blob(_) | Self::Object(_) | Self::Time(_) => None,
        }
    }

    /// Returns the last value recorded in this statistics block as a [`crate::reader::TsValue`],
    /// or `None` if empty or unsupported (`Blob`/`Object`/`Time`).
    pub fn last_ts_value(&self) -> Option<crate::reader::TsValue> {
        use crate::reader::TsValue;
        if self.is_empty() || self.count() <= 0 {
            return None;
        }
        match self {
            Self::Boolean(s) => Some(TsValue::Boolean(s.last_value())),
            Self::Int32(s) => Some(TsValue::Int32(s.last_value)),
            Self::Date(s) => Some(TsValue::Date(s.last_value)),
            Self::Int64(s) => Some(TsValue::Int64(s.last_value)),
            Self::Timestamp(s) => Some(TsValue::Timestamp(s.last_value)),
            Self::Float(s) => Some(TsValue::Float(s.last_value)),
            Self::Double(s) => Some(TsValue::Double(s.last_value)),
            Self::Text(s) => Some(TsValue::Text(s.last_value().clone())),
            Self::String(s) => Some(TsValue::String(s.last_value().clone())),
            Self::Blob(_) | Self::Object(_) | Self::Time(_) => None,
        }
    }

    /// Returns the minimum value recorded in this statistics block as a [`crate::reader::TsValue`],
    /// or `None` if empty or the type does not store min/max (`Text`/`Blob`/`Object`/`Time`).
    pub fn min_ts_value(&self) -> Option<crate::reader::TsValue> {
        use crate::reader::TsValue;
        if self.is_empty() || self.count() <= 0 {
            return None;
        }
        match self {
            Self::Boolean(s) => Some(TsValue::Boolean(
                s.sum_long_value() == s.header.count as i64,
            )),
            Self::Int32(s) => Some(TsValue::Int32(s.min_value)),
            Self::Date(s) => Some(TsValue::Date(s.min_value)),
            Self::Int64(s) => Some(TsValue::Int64(s.min_value)),
            Self::Timestamp(s) => Some(TsValue::Timestamp(s.min_value)),
            Self::Float(s) => Some(TsValue::Float(s.min_value)),
            Self::Double(s) => Some(TsValue::Double(s.min_value)),
            Self::String(s) => Some(TsValue::String(s.min_value().clone())),
            Self::Text(_) | Self::Blob(_) | Self::Object(_) | Self::Time(_) => None,
        }
    }

    /// Returns the maximum value recorded in this statistics block as a [`crate::reader::TsValue`],
    /// or `None` if empty or the type does not store min/max (`Text`/`Blob`/`Object`/`Time`).
    pub fn max_ts_value(&self) -> Option<crate::reader::TsValue> {
        use crate::reader::TsValue;
        if self.is_empty() || self.count() <= 0 {
            return None;
        }
        match self {
            Self::Boolean(s) => Some(TsValue::Boolean(s.sum_long_value() > 0)),
            Self::Int32(s) => Some(TsValue::Int32(s.max_value)),
            Self::Date(s) => Some(TsValue::Date(s.max_value)),
            Self::Int64(s) => Some(TsValue::Int64(s.max_value)),
            Self::Timestamp(s) => Some(TsValue::Timestamp(s.max_value)),
            Self::Float(s) => Some(TsValue::Float(s.max_value)),
            Self::Double(s) => Some(TsValue::Double(s.max_value)),
            Self::String(s) => Some(TsValue::String(s.max_value().clone())),
            Self::Text(_) | Self::Blob(_) | Self::Object(_) | Self::Time(_) => None,
        }
    }

    pub fn update_time(&mut self, time: i64) {
        match self {
            Self::Time(s) => s.update(time),
            other => other.header_mut().update_time(time),
        }
    }

    pub fn update_bool(&mut self, time: i64, value: bool) -> Result<()> {
        match self {
            Self::Boolean(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_bool",
                other.data_type()
            ))),
        }
    }

    pub fn update_i32(&mut self, time: i64, value: i32) -> Result<()> {
        match self {
            Self::Int32(s) => {
                s.update(time, value);
                Ok(())
            }
            Self::Date(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_i32",
                other.data_type()
            ))),
        }
    }

    pub fn update_i64(&mut self, time: i64, value: i64) -> Result<()> {
        match self {
            Self::Int64(s) => {
                s.update(time, value);
                Ok(())
            }
            Self::Timestamp(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_i64",
                other.data_type()
            ))),
        }
    }

    pub fn update_f32(&mut self, time: i64, value: f32) -> Result<()> {
        match self {
            Self::Float(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_f32",
                other.data_type()
            ))),
        }
    }

    pub fn update_f64(&mut self, time: i64, value: f64) -> Result<()> {
        match self {
            Self::Double(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_f64",
                other.data_type()
            ))),
        }
    }

    pub fn update_binary(&mut self, time: i64, value: &Binary) -> Result<()> {
        match self {
            Self::Text(s) => {
                s.update(time, value);
                Ok(())
            }
            Self::String(s) => {
                s.update(time, value);
                Ok(())
            }
            Self::Blob(s) => {
                s.update(time, value);
                Ok(())
            }
            Self::Object(s) => {
                s.update(time, value);
                Ok(())
            }
            other => Err(TsFileError::InvalidArgument(format!(
                "{:?} statistics does not support update_binary",
                other.data_type()
            ))),
        }
    }

    /// Mirrors `Statistics.mergeStatistics(Statistics<?>)`, including cross-type numeric widening
    /// (`Int32 -> Int64/Timestamp/Float/Double`, `Int64 <-> Timestamp`, `Int64/Timestamp/Float -> Double`)
    /// and unsequence `firstValue`/`lastValue` timestamp rules (`startTime <=` / `endTime >=`).
    pub fn merge_statistics(&mut self, other: &Self) -> Result<()> {
        let from_type = other.data_type();
        let to_type = self.data_type();
        if from_type != to_type && !Self::can_merge(from_type, to_type) {
            return Err(TsFileError::InvalidArgument(format!(
                "Statistics classes mismatched: {to_type:?} vs. {from_type:?}"
            )));
        }
        if other.is_empty() {
            return Ok(());
        }

        let other_hdr = *other.header();
        self.header_mut().merge_header(&other_hdr);

        match (self, other) {
            (Self::Boolean(dst), Self::Boolean(src)) => {
                dst.merge_value(
                    src.first_value,
                    src.last_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                    src.sum_value,
                );
            }
            (Self::Int32(dst), Self::Int32(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Date(dst), Self::Date(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Int64(dst), Self::Int64(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Int64(dst), Self::Timestamp(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Int64(dst), Self::Int32(src)) => {
                dst.merge_value(
                    src.min_value as i64,
                    src.max_value as i64,
                    src.first_value as i64,
                    src.last_value as i64,
                    src.sum_double_value(),
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Timestamp(dst), Self::Timestamp(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Timestamp(dst), Self::Int64(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Timestamp(dst), Self::Int32(src)) => {
                dst.merge_value(
                    src.min_value as i64,
                    src.max_value as i64,
                    src.first_value as i64,
                    src.last_value as i64,
                    src.sum_double_value(),
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Float(dst), Self::Float(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Float(dst), Self::Int32(src)) => {
                dst.merge_value(
                    src.min_value as f32,
                    src.max_value as f32,
                    src.first_value as f32,
                    src.last_value as f32,
                    src.sum_double_value(),
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Double(dst), Self::Double(src)) => {
                dst.merge_value(
                    src.min_value,
                    src.max_value,
                    src.first_value,
                    src.last_value,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Double(dst), Self::Float(src)) => {
                dst.merge_value(
                    src.min_value as f64,
                    src.max_value as f64,
                    src.first_value as f64,
                    src.last_value as f64,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Double(dst), Self::Int32(src)) => {
                dst.merge_value(
                    src.min_value as f64,
                    src.max_value as f64,
                    src.first_value as f64,
                    src.last_value as f64,
                    src.sum_double_value(),
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Double(dst), Self::Int64(src)) => {
                dst.merge_value(
                    src.min_value as f64,
                    src.max_value as f64,
                    src.first_value as f64,
                    src.last_value as f64,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Double(dst), Self::Timestamp(src)) => {
                dst.merge_value(
                    src.min_value as f64,
                    src.max_value as f64,
                    src.first_value as f64,
                    src.last_value as f64,
                    src.sum_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Text(dst), Self::Text(src)) => {
                dst.merge_value(
                    &src.first_value,
                    &src.last_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::String(dst), Self::String(src)) => {
                dst.merge_value(
                    &src.first_value,
                    &src.last_value,
                    &src.min_value,
                    &src.max_value,
                    other_hdr.start_time,
                    other_hdr.end_time,
                );
            }
            (Self::Blob(dst), Self::Blob(_)) => {
                dst.header.is_empty = false;
            }
            (Self::Object(dst), Self::Object(_)) => {
                dst.header.is_empty = false;
            }
            (Self::Time(dst), Self::Time(_)) => {
                dst.header.is_empty = false;
            }
            _ => {
                return Err(TsFileError::InvalidArgument(format!(
                    "Statistics classes mismatched: {to_type:?} vs. {from_type:?}"
                )));
            }
        }
        Ok(())
    }
}
