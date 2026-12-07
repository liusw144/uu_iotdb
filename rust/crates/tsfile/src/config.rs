// Ported from: rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/common/conf/TSFileConfig.java#TSFileConfig

use serde::{Deserialize, Serialize};

use crate::enums::{CompressionType, TSDataType, TSEncoding};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TSFileConfig {
    pub group_size_in_byte: usize,
    pub page_size_in_byte: usize,
    pub max_number_of_points_in_page: usize,
    pub max_degree_of_index_node: usize,
    pub time_series_data_type: TSDataType,
    pub max_string_length: usize,
    pub float_precision: i32,
    pub time_encoding: TSEncoding,
    pub boolean_encoding: TSEncoding,
    pub int32_encoding: TSEncoding,
    pub int64_encoding: TSEncoding,
    pub float_encoding: TSEncoding,
    pub double_encoding: TSEncoding,
    pub text_encoding: TSEncoding,
    pub boolean_compression: Option<CompressionType>,
    pub int32_compression: Option<CompressionType>,
    pub int64_compression: Option<CompressionType>,
    pub float_compression: Option<CompressionType>,
    pub double_compression: Option<CompressionType>,
    pub text_compression: Option<CompressionType>,
    pub value_encoder: String,
    pub rle_bit_width: u32,
    pub delta_block_size: usize,
    pub freq_type: String,
    pub pla_max_error: f64,
    pub sdt_max_error: f64,
    pub dft_satisfy_rate: f64,
    pub compressor: CompressionType,
    pub encrypt_type: String,
    pub page_check_size_threshold: usize,
    pub endian: String,
    pub bloom_filter_error_rate: f64,
    pub batch_size: usize,
    pub max_tsblock_size_in_bytes: usize,
    pub max_tsblock_line_number: usize,
    pub pattern_matching_threshold: usize,
}

impl TSFileConfig {
    pub const RLE_MIN_REPEATED_NUM: usize = 8;
    pub const RLE_MAX_REPEATED_NUM: usize = 0x7FFF;
    pub const RLE_MAX_BIT_PACKED_NUM: usize = 63;

    pub const FLOAT_VALUE_LENGTH: usize = 6;
    pub const DOUBLE_VALUE_LENGTH: usize = 7;

    pub const VALUE_BITS_LENGTH_32BIT: u32 = 32;
    pub const LEADING_ZERO_BITS_LENGTH_32BIT: u32 = 5;
    pub const MEANINGFUL_XOR_BITS_LENGTH_32BIT: u32 = 5;

    pub const VALUE_BITS_LENGTH_64BIT: u32 = 64;
    pub const LEADING_ZERO_BITS_LENGTH_64BIT: u32 = 6;
    pub const MEANINGFUL_XOR_BITS_LENGTH_64BIT: u32 = 6;

    pub const GORILLA_ENCODING_ENDING_INTEGER: i32 = i32::MIN;
    pub const GORILLA_ENCODING_ENDING_LONG: i64 = i64::MIN;
    pub const GORILLA_ENCODING_ENDING_FLOAT: f32 = f32::NAN;
    pub const GORILLA_ENCODING_ENDING_DOUBLE: f64 = f64::NAN;

    pub const BYTE_SIZE_PER_CHAR: usize = 4;
    pub const STRING_ENCODING: &'static str = "UTF-8";
    pub const CONFIG_FILE_NAME: &'static str = "iotdb-system.properties";

    pub const MIN_BLOOM_FILTER_ERROR_RATE: f64 = 0.01;
    pub const MAX_BLOOM_FILTER_ERROR_RATE: f64 = 0.1;
    pub const ARRAY_CAPACITY_THRESHOLD: usize = 1000;
    pub const DEFAULT_SEGMENT_NUM_FOR_TABLE_NAME: usize = 3;

    #[inline]
    pub fn value_encoder_for(&self, data_type: TSDataType) -> TSEncoding {
        match data_type {
            TSDataType::Boolean => self.boolean_encoding,
            TSDataType::Int32 | TSDataType::Date => self.int32_encoding,
            TSDataType::Int64 | TSDataType::Timestamp => self.int64_encoding,
            TSDataType::Float => self.float_encoding,
            TSDataType::Double => self.double_encoding,
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                self.text_encoding
            }
            TSDataType::Vector | TSDataType::Unknown => TSEncoding::Plain,
        }
    }

    #[inline]
    pub fn compressor_for(&self, data_type: TSDataType) -> CompressionType {
        let specific = match data_type {
            TSDataType::Boolean => self.boolean_compression,
            TSDataType::Int32 | TSDataType::Date => self.int32_compression,
            TSDataType::Int64 | TSDataType::Timestamp => self.int64_compression,
            TSDataType::Float => self.float_compression,
            TSDataType::Double => self.double_compression,
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                self.text_compression
            }
            TSDataType::Vector | TSDataType::Unknown => None,
        };
        specific.unwrap_or(self.compressor)
    }
}

impl Default for TSFileConfig {
    fn default() -> Self {
        Self {
            group_size_in_byte: 128 * 1024 * 1024,
            page_size_in_byte: 64 * 1024,
            max_number_of_points_in_page: 10_000,
            max_degree_of_index_node: 256,
            time_series_data_type: TSDataType::Int64,
            max_string_length: 128,
            float_precision: 2,
            time_encoding: TSEncoding::Ts2Diff,
            boolean_encoding: TSEncoding::Rle,
            int32_encoding: TSEncoding::Ts2Diff,
            int64_encoding: TSEncoding::Ts2Diff,
            float_encoding: TSEncoding::Gorilla,
            double_encoding: TSEncoding::Gorilla,
            text_encoding: TSEncoding::Plain,
            boolean_compression: None,
            int32_compression: None,
            int64_compression: None,
            float_compression: None,
            double_compression: None,
            text_compression: None,
            value_encoder: "PLAIN".to_string(),
            rle_bit_width: 8,
            delta_block_size: 128,
            freq_type: "SINGLE_FREQ".to_string(),
            pla_max_error: 100.0,
            sdt_max_error: 100.0,
            dft_satisfy_rate: 0.1,
            compressor: CompressionType::Lz4,
            encrypt_type: "UNENCRYPTED".to_string(),
            page_check_size_threshold: 100,
            endian: "BIG_ENDIAN".to_string(),
            bloom_filter_error_rate: 0.05,
            batch_size: 1000,
            max_tsblock_size_in_bytes: 128 * 1024,
            max_tsblock_line_number: 1000,
            pattern_matching_threshold: 1_000_000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_tsfile_config_matches_java() {
        let cfg = TSFileConfig::default();
        assert_eq!(cfg.group_size_in_byte, 134_217_728);
        assert_eq!(cfg.page_size_in_byte, 65_536);
        assert_eq!(cfg.max_number_of_points_in_page, 10_000);
        assert_eq!(cfg.max_degree_of_index_node, 256);
        assert_eq!(cfg.time_series_data_type, TSDataType::Int64);
        assert_eq!(cfg.max_string_length, 128);
        assert_eq!(cfg.float_precision, 2);
        assert_eq!(cfg.time_encoding, TSEncoding::Ts2Diff);
        assert_eq!(cfg.boolean_encoding, TSEncoding::Rle);
        assert_eq!(cfg.int32_encoding, TSEncoding::Ts2Diff);
        assert_eq!(cfg.int64_encoding, TSEncoding::Ts2Diff);
        assert_eq!(cfg.float_encoding, TSEncoding::Gorilla);
        assert_eq!(cfg.double_encoding, TSEncoding::Gorilla);
        assert_eq!(cfg.text_encoding, TSEncoding::Plain);
        assert_eq!(cfg.rle_bit_width, 8);
        assert_eq!(cfg.delta_block_size, 128);
        assert_eq!(cfg.compressor, CompressionType::Lz4);
        assert_eq!(cfg.page_check_size_threshold, 100);
        assert_eq!(cfg.endian, "BIG_ENDIAN");
        assert!((cfg.bloom_filter_error_rate - 0.05).abs() < f64::EPSILON);
        assert_eq!(cfg.batch_size, 1000);
        assert_eq!(cfg.max_tsblock_size_in_bytes, 131_072);
        assert_eq!(cfg.max_tsblock_line_number, 1000);
        assert_eq!(cfg.pattern_matching_threshold, 1_000_000);

        assert_eq!(cfg.value_encoder_for(TSDataType::Date), TSEncoding::Ts2Diff);
        assert_eq!(
            cfg.value_encoder_for(TSDataType::Double),
            TSEncoding::Gorilla
        );
        assert_eq!(cfg.compressor_for(TSDataType::Int64), CompressionType::Lz4);
    }
}
