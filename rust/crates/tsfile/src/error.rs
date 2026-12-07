// Ported from: rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/exception/*.java

use thiserror::Error;

pub type Result<T> = std::result::Result<T, TsFileError>;

#[derive(Debug, Error)]
pub enum TsFileError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid TSDataType byte: {0}")]
    InvalidDataType(u8),

    #[error("invalid TSEncoding byte: {0}")]
    InvalidEncoding(u8),

    #[error("invalid CompressionType byte: {0}")]
    InvalidCompressionType(u8),

    #[error("invalid MetadataIndexNodeType byte: {0}")]
    InvalidMetadataIndexNodeType(u8),

    #[error("invalid ColumnCategory byte: {0}")]
    InvalidColumnCategory(u8),

    #[error("unexpected MetaMarker byte: 0x{0:02x}")]
    UnexpectedMarker(u8),

    #[error("unexpected EOF: needed {needed} bytes, remaining {remaining} bytes")]
    UnexpectedEof { needed: usize, remaining: usize },

    #[error("invalid UTF-8 string: {0}")]
    InvalidUtf8(#[from] std::string::FromUtf8Error),

    #[error("invalid date value or expression: {0}")]
    InvalidDate(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("compression error: {0}")]
    Compression(String),

    #[error("encoding error: {0}")]
    Encoding(String),

    #[error("corrupted data: {0}")]
    Corrupted(String),
}
