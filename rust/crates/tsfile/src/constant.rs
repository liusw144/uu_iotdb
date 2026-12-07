// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/MetaMarker.java#MetaMarker
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/common/constant/TsFileConstant.java#TsFileConstant

use crate::error::{Result, TsFileError};

pub struct TsFileConstant;

impl TsFileConstant {
    pub const TSFILE_SUFFIX: &'static str = ".tsfile";
    pub const TSFILE_HOME: &'static str = "TSFILE_HOME";
    pub const TSFILE_CONF: &'static str = "TSFILE_CONF";
    pub const PATH_ROOT: &'static str = "root";
    pub const TMP_SUFFIX: &'static str = "tmp";
    pub const PATH_SEPARATOR: &'static str = ".";
    pub const PATH_SEPARATOR_CHAR: char = '.';
    pub const DOUBLE_QUOTE: char = '"';
    pub const BACK_QUOTE: char = '`';
    pub const BACK_QUOTE_STRING: &'static str = "`";
    pub const DOUBLE_BACK_QUOTE_STRING: &'static str = "``";

    pub const TIME_COLUMN_MASK: u8 = 0x80;
    pub const VALUE_COLUMN_MASK: u8 = 0x40;
    pub const HEADER_TYPE_MASK: u8 = 0x3F;

    /// `measurementID` of aligned time chunk (`""`).
    pub const TIME_COLUMN_ID: &'static str = "";

    pub const MAGIC_STRING: &'static str = "TsFile";
    pub const MAGIC_BYTES: &'static [u8; 6] = b"TsFile";
    pub const VERSION_NUMBER_V1: &'static str = "000001";
    pub const VERSION_NUMBER_V2: &'static str = "000002";
    pub const VERSION_NUMBER_V3: u8 = 0x03;
    pub const VERSION_NUMBER: u8 = 0x04;
}

/// Denotes the type of headers and footers in a TsFile byte stream.
pub struct MetaMarker;

impl MetaMarker {
    pub const CHUNK_GROUP_HEADER: u8 = 0;
    /// Chunk header marker when the chunk has more than one page.
    pub const CHUNK_HEADER: u8 = 1;
    pub const SEPARATOR: u8 = 2;
    /// Deprecated since TsFile v3.
    pub const VERSION: u8 = 3;
    pub const OPERATION_INDEX_RANGE: u8 = 4;
    /// Chunk header marker when the chunk has only one page.
    pub const ONLY_ONE_PAGE_CHUNK_HEADER: u8 = 5;

    /// Time chunk header marker when the chunk has more than one page (`0x81`).
    pub const TIME_CHUNK_HEADER: u8 = Self::CHUNK_HEADER | TsFileConstant::TIME_COLUMN_MASK;
    /// Value chunk header marker when the chunk has more than one page (`0x41`).
    pub const VALUE_CHUNK_HEADER: u8 = Self::CHUNK_HEADER | TsFileConstant::VALUE_COLUMN_MASK;
    /// Time chunk header marker when the chunk has only one page (`0x85`).
    pub const ONLY_ONE_PAGE_TIME_CHUNK_HEADER: u8 =
        Self::ONLY_ONE_PAGE_CHUNK_HEADER | TsFileConstant::TIME_COLUMN_MASK;
    /// Value chunk header marker when the chunk has only one page (`0x45`).
    pub const ONLY_ONE_PAGE_VALUE_CHUNK_HEADER: u8 =
        Self::ONLY_ONE_PAGE_CHUNK_HEADER | TsFileConstant::VALUE_COLUMN_MASK;

    #[inline]
    pub const fn is_chunk_header(marker: u8) -> bool {
        matches!(
            marker,
            Self::CHUNK_HEADER
                | Self::ONLY_ONE_PAGE_CHUNK_HEADER
                | Self::TIME_CHUNK_HEADER
                | Self::ONLY_ONE_PAGE_TIME_CHUNK_HEADER
                | Self::VALUE_CHUNK_HEADER
                | Self::ONLY_ONE_PAGE_VALUE_CHUNK_HEADER
        )
    }

    #[inline]
    pub const fn is_single_page_chunk(marker: u8) -> bool {
        (marker & TsFileConstant::HEADER_TYPE_MASK) == Self::ONLY_ONE_PAGE_CHUNK_HEADER
    }

    #[inline]
    pub const fn is_time_chunk(marker: u8) -> bool {
        (marker & TsFileConstant::TIME_COLUMN_MASK) != 0
    }

    #[inline]
    pub const fn is_value_chunk(marker: u8) -> bool {
        (marker & TsFileConstant::VALUE_COLUMN_MASK) != 0
    }

    #[inline]
    pub fn handle_unexpected_marker<T>(marker: u8) -> Result<T> {
        Err(TsFileError::UnexpectedMarker(marker))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_marker_values_match_java() {
        assert_eq!(MetaMarker::CHUNK_GROUP_HEADER, 0);
        assert_eq!(MetaMarker::CHUNK_HEADER, 1);
        assert_eq!(MetaMarker::SEPARATOR, 2);
        assert_eq!(MetaMarker::VERSION, 3);
        assert_eq!(MetaMarker::OPERATION_INDEX_RANGE, 4);
        assert_eq!(MetaMarker::ONLY_ONE_PAGE_CHUNK_HEADER, 5);
        assert_eq!(MetaMarker::TIME_CHUNK_HEADER, 0x81);
        assert_eq!(MetaMarker::VALUE_CHUNK_HEADER, 0x41);
        assert_eq!(MetaMarker::ONLY_ONE_PAGE_TIME_CHUNK_HEADER, 0x85);
        assert_eq!(MetaMarker::ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, 0x45);

        assert!(MetaMarker::is_chunk_header(MetaMarker::TIME_CHUNK_HEADER));
        assert!(!MetaMarker::is_single_page_chunk(
            MetaMarker::TIME_CHUNK_HEADER
        ));
        assert!(MetaMarker::is_single_page_chunk(
            MetaMarker::ONLY_ONE_PAGE_VALUE_CHUNK_HEADER
        ));
        assert!(MetaMarker::is_time_chunk(
            MetaMarker::ONLY_ONE_PAGE_TIME_CHUNK_HEADER
        ));
        assert!(MetaMarker::is_value_chunk(MetaMarker::VALUE_CHUNK_HEADER));
        assert_eq!(TsFileConstant::MAGIC_BYTES, b"TsFile");
        assert_eq!(TsFileConstant::VERSION_NUMBER, 4);
    }
}
