// Ported from:
// - rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/enums/TSDataType.java#TSDataType
// - rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/enums/ColumnCategory.java#ColumnCategory
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/enums/TSEncoding.java#TSEncoding
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/enums/CompressionType.java#CompressionType
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/enums/MetadataIndexNodeType.java#MetadataIndexNodeType

use serde::{Deserialize, Serialize};

use crate::error::{Result, TsFileError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum TSDataType {
    Boolean = 0,
    Int32 = 1,
    Int64 = 2,
    Float = 3,
    Double = 4,
    Text = 5,
    Vector = 6,
    Unknown = 7,
    Timestamp = 8,
    Date = 9,
    Blob = 10,
    String = 11,
    Object = 12,
}

impl TSDataType {
    #[inline]
    pub const fn serialize(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn deserialize(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Boolean),
            1 => Ok(Self::Int32),
            2 => Ok(Self::Int64),
            3 => Ok(Self::Float),
            4 => Ok(Self::Double),
            5 => Ok(Self::Text),
            6 => Ok(Self::Vector),
            7 => Ok(Self::Unknown),
            8 => Ok(Self::Timestamp),
            9 => Ok(Self::Date),
            10 => Ok(Self::Blob),
            11 => Ok(Self::String),
            12 => Ok(Self::Object),
            other => Err(TsFileError::InvalidDataType(other)),
        }
    }

    #[inline]
    pub const fn serialized_size() -> usize {
        1
    }

    /// Fixed in-memory slot size matching `TSDataType.getDataTypeSize()` (`None` for `Unknown`).
    #[inline]
    pub const fn data_type_size(self) -> Option<usize> {
        match self {
            Self::Boolean => Some(1),
            Self::Int32 | Self::Float | Self::Date => Some(4),
            Self::Int64
            | Self::Double
            | Self::Text
            | Self::Vector
            | Self::Timestamp
            | Self::Blob
            | Self::String
            | Self::Object => Some(8),
            Self::Unknown => None,
        }
    }

    #[inline]
    pub const fn is_numeric(self) -> bool {
        matches!(self, Self::Int32 | Self::Int64 | Self::Float | Self::Double)
    }

    #[inline]
    pub const fn is_comparable(self) -> bool {
        matches!(
            self,
            Self::Boolean
                | Self::Int32
                | Self::Int64
                | Self::Float
                | Self::Double
                | Self::Text
                | Self::Timestamp
                | Self::Date
                | Self::String
        )
    }

    #[inline]
    pub const fn is_text_string_or_blob(self) -> bool {
        matches!(self, Self::Text | Self::String | Self::Blob)
    }

    /// Returns whether `source` can be implicitly cast to `self` per `TSDataType.isCompatible`.
    #[inline]
    pub const fn is_compatible(self, source: Self) -> bool {
        if self as u8 == source as u8 {
            return true;
        }
        match self {
            Self::Int64 | Self::Timestamp => {
                matches!(source, Self::Int32 | Self::Int64 | Self::Timestamp)
                    && (matches!(self, Self::Int64)
                        && matches!(source, Self::Int32 | Self::Timestamp)
                        || matches!(self, Self::Timestamp)
                            && matches!(source, Self::Int32 | Self::Int64))
            }
            Self::Float => matches!(source, Self::Int32),
            Self::Double => {
                matches!(
                    source,
                    Self::Int32 | Self::Int64 | Self::Float | Self::Timestamp
                )
            }
            Self::Text => matches!(
                source,
                Self::String
                    | Self::Int32
                    | Self::Int64
                    | Self::Float
                    | Self::Double
                    | Self::Boolean
                    | Self::Blob
                    | Self::Date
                    | Self::Timestamp
            ),
            Self::String => matches!(
                source,
                Self::Text
                    | Self::Int32
                    | Self::Int64
                    | Self::Float
                    | Self::Double
                    | Self::Boolean
                    | Self::Blob
                    | Self::Date
                    | Self::Timestamp
            ),
            Self::Blob => matches!(source, Self::String | Self::Text),
            Self::Boolean
            | Self::Int32
            | Self::Vector
            | Self::Unknown
            | Self::Date
            | Self::Object => false,
        }
    }

    pub const fn as_java_name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Int32 => "INT32",
            Self::Int64 => "INT64",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::Text => "TEXT",
            Self::Vector => "VECTOR",
            Self::Unknown => "UNKNOWN",
            Self::Timestamp => "TIMESTAMP",
            Self::Date => "DATE",
            Self::Blob => "BLOB",
            Self::String => "STRING",
            Self::Object => "OBJECT",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum ColumnCategory {
    Tag = 0,
    Field = 1,
    Attribute = 2,
    Time = 3,
}

impl ColumnCategory {
    #[inline]
    pub const fn serialize(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn deserialize(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Tag),
            1 => Ok(Self::Field),
            2 => Ok(Self::Attribute),
            3 => Ok(Self::Time),
            other => Err(TsFileError::InvalidColumnCategory(other)),
        }
    }

    pub const fn as_java_name(self) -> &'static str {
        match self {
            Self::Tag => "TAG",
            Self::Field => "FIELD",
            Self::Attribute => "ATTRIBUTE",
            Self::Time => "TIME",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum TSEncoding {
    Plain = 0,
    Dictionary = 1,
    Rle = 2,
    Diff = 3,
    Ts2Diff = 4,
    Bitmap = 5,
    GorillaV1 = 6,
    Regular = 7,
    Gorilla = 8,
    Zigzag = 9,
    /// Deprecated in TsFile 2.5.0; note `TSEncoding.deserialize(10)` rejects `10` in Java.
    Freq = 10,
    Chimp = 11,
    Sprintz = 12,
    Rlbe = 13,
    Camel = 14,
}

impl TSEncoding {
    #[inline]
    pub const fn serialize(self) -> u8 {
        self as u8
    }

    /// Matches `TSEncoding.deserialize(byte)` in Java (note: byte `10` / `FREQ` is rejected in Java).
    #[inline]
    pub const fn deserialize(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Plain),
            1 => Ok(Self::Dictionary),
            2 => Ok(Self::Rle),
            3 => Ok(Self::Diff),
            4 => Ok(Self::Ts2Diff),
            5 => Ok(Self::Bitmap),
            6 => Ok(Self::GorillaV1),
            7 => Ok(Self::Regular),
            8 => Ok(Self::Gorilla),
            9 => Ok(Self::Zigzag),
            11 => Ok(Self::Chimp),
            12 => Ok(Self::Sprintz),
            13 => Ok(Self::Rlbe),
            14 => Ok(Self::Camel),
            other => Err(TsFileError::InvalidEncoding(other)),
        }
    }

    #[inline]
    pub const fn serialized_size() -> usize {
        1
    }

    /// Matches `TSEncoding.TYPE_SUPPORTED_ENCODINGS` in Java.
    #[inline]
    pub const fn is_supported(self, data_type: TSDataType) -> bool {
        match data_type {
            TSDataType::Boolean => matches!(self, Self::Plain | Self::Rle),
            TSDataType::Int32 | TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Date => {
                matches!(
                    self,
                    Self::Plain
                        | Self::Rle
                        | Self::Ts2Diff
                        | Self::Gorilla
                        | Self::Zigzag
                        | Self::Chimp
                        | Self::Sprintz
                        | Self::Rlbe
                )
            }
            TSDataType::Float => matches!(
                self,
                Self::Plain
                    | Self::Rle
                    | Self::Ts2Diff
                    | Self::GorillaV1
                    | Self::Gorilla
                    | Self::Chimp
                    | Self::Sprintz
                    | Self::Rlbe
            ),
            TSDataType::Double => matches!(
                self,
                Self::Plain
                    | Self::Rle
                    | Self::Ts2Diff
                    | Self::GorillaV1
                    | Self::Gorilla
                    | Self::Chimp
                    | Self::Sprintz
                    | Self::Rlbe
                    | Self::Camel
            ),
            TSDataType::Text | TSDataType::String => matches!(self, Self::Plain | Self::Dictionary),
            TSDataType::Blob | TSDataType::Object => matches!(self, Self::Plain),
            TSDataType::Vector | TSDataType::Unknown => false,
        }
    }

    pub const fn as_java_name(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::Dictionary => "DICTIONARY",
            Self::Rle => "RLE",
            Self::Diff => "DIFF",
            Self::Ts2Diff => "TS_2DIFF",
            Self::Bitmap => "BITMAP",
            Self::GorillaV1 => "GORILLA_V1",
            Self::Regular => "REGULAR",
            Self::Gorilla => "GORILLA",
            Self::Zigzag => "ZIGZAG",
            Self::Freq => "FREQ",
            Self::Chimp => "CHIMP",
            Self::Sprintz => "SPRINTZ",
            Self::Rlbe => "RLBE",
            Self::Camel => "CAMEL",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum CompressionType {
    Uncompressed = 0,
    Snappy = 1,
    Gzip = 2,
    Lz4 = 7,
    Zstd = 8,
    Lzma2 = 9,
}

impl CompressionType {
    #[inline]
    pub const fn serialize(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn deserialize(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Uncompressed),
            1 => Ok(Self::Snappy),
            2 => Ok(Self::Gzip),
            7 => Ok(Self::Lz4),
            8 => Ok(Self::Zstd),
            9 => Ok(Self::Lzma2),
            other => Err(TsFileError::InvalidCompressionType(other)),
        }
    }

    #[inline]
    pub const fn serialized_size() -> usize {
        1
    }

    #[inline]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Uncompressed => "",
            Self::Snappy => ".snappy",
            Self::Gzip => ".gzip",
            Self::Lz4 => ".lz4",
            Self::Zstd => ".zstd",
            Self::Lzma2 => ".lzma2",
        }
    }

    pub const fn as_java_name(self) -> &'static str {
        match self {
            Self::Uncompressed => "UNCOMPRESSED",
            Self::Snappy => "SNAPPY",
            Self::Gzip => "GZIP",
            Self::Lz4 => "LZ4",
            Self::Zstd => "ZSTD",
            Self::Lzma2 => "LZMA2",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum MetadataIndexNodeType {
    InternalDevice = 0,
    LeafDevice = 1,
    InternalMeasurement = 2,
    LeafMeasurement = 3,
}

impl MetadataIndexNodeType {
    #[inline]
    pub const fn serialize(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn deserialize(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::InternalDevice),
            1 => Ok(Self::LeafDevice),
            2 => Ok(Self::InternalMeasurement),
            3 => Ok(Self::LeafMeasurement),
            other => Err(TsFileError::InvalidMetadataIndexNodeType(other)),
        }
    }

    #[inline]
    pub const fn serialized_size() -> usize {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ts_data_type_byte_values_and_roundtrip() {
        let expected = [
            (0u8, TSDataType::Boolean, Some(1), false, true),
            (1, TSDataType::Int32, Some(4), true, true),
            (2, TSDataType::Int64, Some(8), true, true),
            (3, TSDataType::Float, Some(4), true, true),
            (4, TSDataType::Double, Some(8), true, true),
            (5, TSDataType::Text, Some(8), false, true),
            (6, TSDataType::Vector, Some(8), false, false),
            (7, TSDataType::Unknown, None, false, false),
            (8, TSDataType::Timestamp, Some(8), false, true),
            (9, TSDataType::Date, Some(4), false, true),
            (10, TSDataType::Blob, Some(8), false, false),
            (11, TSDataType::String, Some(8), false, true),
            (12, TSDataType::Object, Some(8), false, false),
        ];
        for (byte, variant, size, numeric, comparable) in expected {
            assert_eq!(variant.serialize(), byte);
            assert_eq!(TSDataType::deserialize(byte).unwrap(), variant);
            assert_eq!(variant.data_type_size(), size);
            assert_eq!(variant.is_numeric(), numeric);
            assert_eq!(variant.is_comparable(), comparable);
        }
        assert!(TSDataType::deserialize(13).is_err());
        assert!(TSDataType::deserialize(255).is_err());
    }

    #[test]
    fn ts_data_type_compatibility_matrix() {
        assert!(TSDataType::Int64.is_compatible(TSDataType::Int32));
        assert!(TSDataType::Int64.is_compatible(TSDataType::Timestamp));
        assert!(!TSDataType::Int32.is_compatible(TSDataType::Int64));
        assert!(TSDataType::Double.is_compatible(TSDataType::Float));
        assert!(TSDataType::Double.is_compatible(TSDataType::Timestamp));
        assert!(TSDataType::Blob.is_compatible(TSDataType::String));
        assert!(!TSDataType::Blob.is_compatible(TSDataType::Int32));
        assert!(TSDataType::String.is_compatible(TSDataType::Date));
    }

    #[test]
    fn ts_encoding_byte_values_and_deprecated_freq() {
        let valid = [
            (0u8, TSEncoding::Plain),
            (1, TSEncoding::Dictionary),
            (2, TSEncoding::Rle),
            (3, TSEncoding::Diff),
            (4, TSEncoding::Ts2Diff),
            (5, TSEncoding::Bitmap),
            (6, TSEncoding::GorillaV1),
            (7, TSEncoding::Regular),
            (8, TSEncoding::Gorilla),
            (9, TSEncoding::Zigzag),
            (11, TSEncoding::Chimp),
            (12, TSEncoding::Sprintz),
            (13, TSEncoding::Rlbe),
            (14, TSEncoding::Camel),
        ];
        for (byte, enc) in valid {
            assert_eq!(enc.serialize(), byte);
            assert_eq!(TSEncoding::deserialize(byte).unwrap(), enc);
        }
        // Byte 10 (FREQ) is @Deprecated and omitted in Java TSEncoding.deserialize
        assert_eq!(TSEncoding::Freq.serialize(), 10);
        assert!(TSEncoding::deserialize(10).is_err());
        assert!(TSEncoding::deserialize(15).is_err());

        assert!(TSEncoding::Camel.is_supported(TSDataType::Double));
        assert!(!TSEncoding::Camel.is_supported(TSDataType::Float));
        assert!(TSEncoding::Dictionary.is_supported(TSDataType::String));
        assert!(!TSEncoding::Dictionary.is_supported(TSDataType::Blob));
    }

    #[test]
    fn compression_type_non_contiguous_bytes() {
        let expected = [
            (0u8, CompressionType::Uncompressed, ""),
            (1, CompressionType::Snappy, ".snappy"),
            (2, CompressionType::Gzip, ".gzip"),
            (7, CompressionType::Lz4, ".lz4"),
            (8, CompressionType::Zstd, ".zstd"),
            (9, CompressionType::Lzma2, ".lzma2"),
        ];
        for (byte, codec, ext) in expected {
            assert_eq!(codec.serialize(), byte);
            assert_eq!(CompressionType::deserialize(byte).unwrap(), codec);
            assert_eq!(codec.extension(), ext);
        }
        for gap in 3..=6 {
            assert!(CompressionType::deserialize(gap).is_err());
        }
        assert!(CompressionType::deserialize(10).is_err());
    }

    #[test]
    fn metadata_index_node_type_and_column_category() {
        for (b, nt) in [
            (0u8, MetadataIndexNodeType::InternalDevice),
            (1, MetadataIndexNodeType::LeafDevice),
            (2, MetadataIndexNodeType::InternalMeasurement),
            (3, MetadataIndexNodeType::LeafMeasurement),
        ] {
            assert_eq!(nt.serialize(), b);
            assert_eq!(MetadataIndexNodeType::deserialize(b).unwrap(), nt);
        }
        assert!(MetadataIndexNodeType::deserialize(4).is_err());

        for (b, cat) in [
            (0u8, ColumnCategory::Tag),
            (1, ColumnCategory::Field),
            (2, ColumnCategory::Attribute),
            (3, ColumnCategory::Time),
        ] {
            assert_eq!(cat.serialize(), b);
            assert_eq!(ColumnCategory::deserialize(b).unwrap(), cat);
        }
        assert!(ColumnCategory::deserialize(4).is_err());
    }
}
