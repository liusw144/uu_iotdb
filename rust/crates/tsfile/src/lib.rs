// Ported from: org.apache.tsfile (Apache TsFile 2.5.0)
//! Rust implementation of Apache TsFile 2.5.0 format, encodings, compression, reader, and writer.

#[cfg(feature = "arrow")]
pub mod arrow_convert;
pub mod compress;
pub mod config;
pub mod constant;
pub mod device_id;
pub mod encoding;
pub mod encrypt;
pub mod enums;
pub mod error;
pub mod filter;
pub mod header;
pub mod metadata;
pub mod path;
pub mod reader;
pub mod recovery;
pub mod statistics;
pub mod utils;
pub mod writer;

pub use config::TSFileConfig;
pub use constant::{MetaMarker, TsFileConstant};
pub use device_id::{DeviceID, PlainDeviceID, StringArrayDeviceID};
pub use encoding::{get_decoder_by_type, get_encoder_by_type, Decoder, Encoder, TSEncodingBuilder};
pub use encrypt::{
    aes128_encrypt_block, sm4_encrypt_block, EncryptAlgorithm, EncryptConfig, PROP_ENCRYPT_IV,
    PROP_ENCRYPT_KEY_CHECK, PROP_ENCRYPT_TYPE,
};
pub use enums::{ColumnCategory, CompressionType, MetadataIndexNodeType, TSDataType, TSEncoding};
pub use error::{Result, TsFileError};
pub use filter::Filter;
pub use path::Path;
pub use statistics::Statistics;
pub use utils::bloom_filter::BloomFilter;

/// Returns the target TsFile specification version implemented by this crate.
pub const fn tsfile_spec_version() -> &'static str {
    "2.5.0"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_version_is_2_5_0() {
        assert_eq!(tsfile_spec_version(), "2.5.0");
    }
}
