// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/Encoder.java#Encoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/TSEncodingBuilder.java#TSEncodingBuilder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/EncodingTypeServices.java#EncodingTypeServices
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/Decoder.java#Decoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/type/*.java#getDecoder

use std::collections::HashMap;

pub mod bitpacking;
pub mod camel;
pub mod chimp;
pub mod delta;
pub mod dictionary;
pub mod float;
pub mod gorilla;
pub mod plain;
pub mod regular;
pub mod rlbe;
pub mod rle;
pub mod sprintz;
pub mod zigzag;

use crate::config::TSFileConfig;
use crate::enums::{TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::utils::binary::Binary;

/// Property key for maximum string length (`Encoder.MAX_STRING_LENGTH`).
pub const MAX_STRING_LENGTH: &str = "max_string_length";
/// Property key for float/double quantization decimal digits (`Encoder.MAX_POINT_NUMBER`).
pub const MAX_POINT_NUMBER: &str = "max_point_number";

pub use bitpacking::{IntPacker, LongPacker};
pub use camel::{CamelDecoder, CamelEncoder};
pub use chimp::{
    DoublePrecisionChimpDecoder, DoublePrecisionChimpEncoder, IntChimpDecoder, IntChimpEncoder,
    LongChimpDecoder, LongChimpEncoder, SinglePrecisionChimpDecoder, SinglePrecisionChimpEncoder,
};
pub use delta::{
    DoubleTs2DiffDecoder, DoubleTs2DiffEncoder, FloatTs2DiffDecoder, FloatTs2DiffEncoder,
    IntDeltaDecoder, IntDeltaEncoder, LongDeltaDecoder, LongDeltaEncoder,
};
pub use dictionary::{DictionaryDecoder, DictionaryEncoder};
pub use float::{
    DoubleRleDecoder, DoubleRleEncoder, FloatRleDecoder, FloatRleEncoder, QuantizedFloatDecoder,
    QuantizedFloatEncoder,
};
pub use gorilla::{
    DoublePrecisionDecoderV1, DoublePrecisionDecoderV2, DoublePrecisionEncoderV1,
    DoublePrecisionEncoderV2, IntGorillaDecoder, IntGorillaEncoder, LongGorillaDecoder,
    LongGorillaEncoder, SinglePrecisionDecoderV1, SinglePrecisionDecoderV2,
    SinglePrecisionEncoderV1, SinglePrecisionEncoderV2,
};
pub use plain::{PlainDecoder, PlainEncoder};
pub use regular::{IntRegularDecoder, IntRegularEncoder, LongRegularDecoder, LongRegularEncoder};
pub use rlbe::{
    DoubleRlbeDecoder, DoubleRlbeEncoder, FloatRlbeDecoder, FloatRlbeEncoder, IntRlbeDecoder,
    IntRlbeEncoder, LongRlbeDecoder, LongRlbeEncoder,
};
pub use rle::{IntRleDecoder, IntRleEncoder, LongRleDecoder, LongRleEncoder};
pub use sprintz::{
    DoubleSprintzDecoder, DoubleSprintzEncoder, FloatSprintzDecoder, FloatSprintzEncoder, IntFire,
    IntSprintzDecoder, IntSprintzEncoder, LongFire, LongSprintzDecoder, LongSprintzEncoder,
    SprintzPredictScheme,
};
pub use zigzag::{IntZigzagDecoder, IntZigzagEncoder, LongZigzagDecoder, LongZigzagEncoder};

/// Common TsFile Encoder interface mirroring `org.apache.tsfile.encoding.encoder.Encoder`.
pub trait Encoder {
    fn encoding_type(&self) -> TSEncoding;

    fn encode_bool(&mut self, _value: bool, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support boolean",
            self.encoding_type()
        )))
    }

    fn encode_i16(&mut self, _value: i16, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support short",
            self.encoding_type()
        )))
    }

    fn encode_i32(&mut self, _value: i32, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support int",
            self.encoding_type()
        )))
    }

    fn encode_i64(&mut self, _value: i64, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support long",
            self.encoding_type()
        )))
    }

    fn encode_f32(&mut self, _value: f32, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support float",
            self.encoding_type()
        )))
    }

    fn encode_f64(&mut self, _value: f64, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support double",
            self.encoding_type()
        )))
    }

    fn encode_binary(&mut self, _value: &Binary, _out: &mut Vec<u8>) -> Result<()> {
        Err(TsFileError::Encoding(format!(
            "{:?} encoder does not support Binary",
            self.encoding_type()
        )))
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()>;

    fn one_item_max_size(&self) -> usize {
        0
    }

    fn max_byte_size(&self) -> usize {
        0
    }
}

/// Common TsFile Decoder interface mirroring `org.apache.tsfile.encoding.decoder.Decoder`.
pub trait Decoder {
    fn encoding_type(&self) -> TSEncoding;

    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool>;

    fn read_bool(&mut self, _buf: &mut &[u8]) -> Result<bool> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readBoolean",
            self.encoding_type()
        )))
    }

    fn read_i16(&mut self, _buf: &mut &[u8]) -> Result<i16> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readShort",
            self.encoding_type()
        )))
    }

    fn read_i32(&mut self, _buf: &mut &[u8]) -> Result<i32> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readInt",
            self.encoding_type()
        )))
    }

    fn read_i64(&mut self, _buf: &mut &[u8]) -> Result<i64> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readLong",
            self.encoding_type()
        )))
    }

    fn read_f32(&mut self, _buf: &mut &[u8]) -> Result<f32> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readFloat",
            self.encoding_type()
        )))
    }

    fn read_f64(&mut self, _buf: &mut &[u8]) -> Result<f64> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readDouble",
            self.encoding_type()
        )))
    }

    fn read_binary(&mut self, _buf: &mut &[u8]) -> Result<Binary> {
        Err(TsFileError::Encoding(format!(
            "{:?} decoder does not support readBinary",
            self.encoding_type()
        )))
    }

    fn reset(&mut self);
}

impl dyn Decoder {
    /// Factory method mirroring `Decoder.getDecoderByType(encoding, dataType)`.
    pub fn by_type(encoding: TSEncoding, data_type: TSDataType) -> Result<Box<dyn Decoder>> {
        get_decoder_by_type(encoding, data_type)
    }
}

/// Factory builder for creating typed [`Encoder`] instances, mirroring
/// `org.apache.tsfile.encoding.encoder.TSEncodingBuilder` and `EncodingTypeServices`.
#[derive(Debug, Clone)]
pub struct TSEncodingBuilder {
    encoding: TSEncoding,
    max_string_length: usize,
    max_point_number: i32,
    default_max_string_length: usize,
    default_float_precision: i32,
}

impl TSEncodingBuilder {
    /// Mirrors `TSEncodingBuilder.getEncodingBuilder(TSEncoding)` using default [`TSFileConfig`].
    pub fn get_encoding_builder(encoding: TSEncoding) -> Result<Self> {
        Self::with_config(encoding, &TSFileConfig::default())
    }

    /// Creates a builder bound to a specific [`TSFileConfig`].
    ///
    /// Matches Java defaults:
    /// - `RLE`: `max_point_number` defaults to `config.float_precision` (`2`).
    /// - `TS_2DIFF`: `max_point_number` defaults to `0` until [`Self::init_from_props`] is called.
    /// - `PLAIN`: `max_string_length` defaults to `config.max_string_length` (`128`).
    pub fn with_config(encoding: TSEncoding, config: &TSFileConfig) -> Result<Self> {
        if matches!(
            encoding,
            TSEncoding::Diff | TSEncoding::Bitmap | TSEncoding::Freq
        ) {
            return Err(TsFileError::Encoding(format!(
                "unsupported TSEncoding in TSEncodingBuilder: {encoding:?}"
            )));
        }
        let max_point_number = if encoding == TSEncoding::Ts2Diff {
            0
        } else {
            config.float_precision
        };
        Ok(Self {
            encoding,
            max_string_length: config.max_string_length,
            max_point_number,
            default_max_string_length: config.max_string_length,
            default_float_precision: config.float_precision,
        })
    }

    /// Applies optional encoding properties (`max_string_length`, `max_point_number`),
    /// mirroring `TSEncodingBuilder.initFromProps(Map<String, String>)`.
    pub fn init_from_props(&mut self, props: Option<&HashMap<String, String>>) -> &mut Self {
        match self.encoding {
            TSEncoding::Plain => match props.and_then(|p| p.get(MAX_STRING_LENGTH)) {
                None => self.max_string_length = self.default_max_string_length,
                Some(raw) => match raw.parse::<i32>() {
                    Ok(v) if v >= 0 => self.max_string_length = v as usize,
                    _ => self.max_string_length = self.default_max_string_length,
                },
            },
            TSEncoding::Rle | TSEncoding::Ts2Diff => {
                match props.and_then(|p| p.get(MAX_POINT_NUMBER)) {
                    None => self.max_point_number = self.default_float_precision,
                    Some(raw) => {
                        if let Ok(v) = raw.parse::<i32>() {
                            self.max_point_number = v;
                        }
                        if self.max_point_number < 0 {
                            self.max_point_number = self.default_float_precision;
                        }
                    }
                }
            }
            _ => {}
        }
        self
    }

    #[inline]
    pub const fn encoding(&self) -> TSEncoding {
        self.encoding
    }

    #[inline]
    pub const fn max_string_length(&self) -> usize {
        self.max_string_length
    }

    #[inline]
    pub const fn max_point_number(&self) -> i32 {
        self.max_point_number
    }

    /// Mirrors `TSEncodingBuilder.getEncoder(TSDataType)`.
    pub fn get_encoder(&self, data_type: TSDataType) -> Result<Box<dyn Encoder>> {
        let unsupported = || {
            Err(TsFileError::Encoding(format!(
                "encoding {:?} does not support data type {:?}",
                self.encoding, data_type
            )))
        };

        match self.encoding {
            TSEncoding::Plain => Ok(Box::new(PlainEncoder::new(
                data_type,
                self.max_string_length,
            ))),
            TSEncoding::Rle => match data_type {
                TSDataType::Boolean | TSDataType::Int32 | TSDataType::Date => {
                    Ok(Box::new(IntRleEncoder::new()))
                }
                TSDataType::Int64 | TSDataType::Timestamp => Ok(Box::new(LongRleEncoder::new())),
                TSDataType::Float => Ok(Box::new(FloatRleEncoder::new(
                    TSEncoding::Rle,
                    IntRleEncoder::new(),
                    self.max_point_number,
                ))),
                TSDataType::Double => Ok(Box::new(DoubleRleEncoder::new(
                    TSEncoding::Rle,
                    LongRleEncoder::new(),
                    self.max_point_number,
                ))),
                _ => unsupported(),
            },
            TSEncoding::Ts2Diff => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntDeltaEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => Ok(Box::new(LongDeltaEncoder::new())),
                TSDataType::Float => Ok(Box::new(FloatTs2DiffEncoder::with_precision(
                    self.max_point_number,
                ))),
                TSDataType::Double => Ok(Box::new(DoubleTs2DiffEncoder::with_precision(
                    self.max_point_number,
                ))),
                _ => unsupported(),
            },
            TSEncoding::GorillaV1 => match data_type {
                TSDataType::Float => Ok(Box::new(SinglePrecisionEncoderV1::new())),
                TSDataType::Double => Ok(Box::new(DoublePrecisionEncoderV1::new())),
                _ => unsupported(),
            },
            TSEncoding::Gorilla => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntGorillaEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => {
                    Ok(Box::new(LongGorillaEncoder::new()))
                }
                TSDataType::Float => Ok(Box::new(SinglePrecisionEncoderV2::new())),
                TSDataType::Double => Ok(Box::new(DoublePrecisionEncoderV2::new())),
                _ => unsupported(),
            },
            TSEncoding::Regular => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntRegularEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => {
                    Ok(Box::new(LongRegularEncoder::new()))
                }
                _ => unsupported(),
            },
            TSEncoding::Dictionary => match data_type {
                TSDataType::Text | TSDataType::String => Ok(Box::new(DictionaryEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Zigzag => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntZigzagEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => Ok(Box::new(LongZigzagEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Chimp => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntChimpEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => Ok(Box::new(LongChimpEncoder::new())),
                TSDataType::Float => Ok(Box::new(SinglePrecisionChimpEncoder::new())),
                TSDataType::Double => Ok(Box::new(DoublePrecisionChimpEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Sprintz => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntSprintzEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => {
                    Ok(Box::new(LongSprintzEncoder::new()))
                }
                TSDataType::Float => Ok(Box::new(FloatSprintzEncoder::new())),
                TSDataType::Double => Ok(Box::new(DoubleSprintzEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Rlbe => match data_type {
                TSDataType::Int32 | TSDataType::Date => Ok(Box::new(IntRlbeEncoder::new())),
                TSDataType::Int64 | TSDataType::Timestamp => Ok(Box::new(LongRlbeEncoder::new())),
                TSDataType::Float => Ok(Box::new(FloatRlbeEncoder::new())),
                TSDataType::Double => Ok(Box::new(DoubleRlbeEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Camel => match data_type {
                TSDataType::Double => Ok(Box::new(CamelEncoder::new())),
                _ => unsupported(),
            },
            TSEncoding::Diff | TSEncoding::Bitmap | TSEncoding::Freq => unsupported(),
        }
    }
}

/// Convenience wrapper for `TSEncodingBuilder::get_encoding_builder(encoding)?.get_encoder(data_type)`.
pub fn get_encoder(encoding: TSEncoding, data_type: TSDataType) -> Result<Box<dyn Encoder>> {
    TSEncodingBuilder::get_encoding_builder(encoding)?.get_encoder(data_type)
}

/// Alias of [`get_encoder`] mirroring [`get_decoder_by_type`].
pub fn get_encoder_by_type(
    encoding: TSEncoding,
    data_type: TSDataType,
) -> Result<Box<dyn Encoder>> {
    get_encoder(encoding, data_type)
}

/// Mirrors `Decoder.getDecoderByType(TSEncoding, TSDataType)` (`Type.fromTsDataType(dt).getDecoder(enc)`).
pub fn get_decoder_by_type(
    encoding: TSEncoding,
    data_type: TSDataType,
) -> Result<Box<dyn Decoder>> {
    match (encoding, data_type) {
        (TSEncoding::Plain, _) => Ok(Box::new(PlainDecoder::new())),
        (TSEncoding::Dictionary, _) => Ok(Box::new(DictionaryDecoder::new())),

        (TSEncoding::Rle, TSDataType::Boolean | TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntRleDecoder::new()))
        }
        (TSEncoding::Rle, TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Vector) => {
            Ok(Box::new(LongRleDecoder::new()))
        }
        (TSEncoding::Rle, TSDataType::Float) => Ok(Box::new(FloatRleDecoder::new_rle())),
        (TSEncoding::Rle, TSDataType::Double) => Ok(Box::new(DoubleRleDecoder::new_rle())),

        (TSEncoding::Ts2Diff, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntDeltaDecoder::new()))
        }
        (TSEncoding::Ts2Diff, TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Vector) => {
            Ok(Box::new(LongDeltaDecoder::new()))
        }
        (TSEncoding::Ts2Diff, TSDataType::Float) => {
            Ok(Box::new(FloatTs2DiffDecoder::new_ts2diff()))
        }
        (TSEncoding::Ts2Diff, TSDataType::Double) => {
            Ok(Box::new(DoubleTs2DiffDecoder::new_ts2diff()))
        }

        (TSEncoding::Regular, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntRegularDecoder::new()))
        }
        (TSEncoding::Regular, TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Vector) => {
            Ok(Box::new(LongRegularDecoder::new()))
        }

        (TSEncoding::GorillaV1, TSDataType::Float) => Ok(Box::new(SinglePrecisionDecoderV1::new())),
        (TSEncoding::GorillaV1, TSDataType::Double) => {
            Ok(Box::new(DoublePrecisionDecoderV1::new()))
        }

        (TSEncoding::Gorilla, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntGorillaDecoder::new()))
        }
        (TSEncoding::Gorilla, TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Vector) => {
            Ok(Box::new(LongGorillaDecoder::new()))
        }
        (TSEncoding::Gorilla, TSDataType::Float) => Ok(Box::new(SinglePrecisionDecoderV2::new())),
        (TSEncoding::Gorilla, TSDataType::Double) => Ok(Box::new(DoublePrecisionDecoderV2::new())),

        (TSEncoding::Zigzag, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntZigzagDecoder::new()))
        }
        (TSEncoding::Zigzag, TSDataType::Int64 | TSDataType::Timestamp) => {
            Ok(Box::new(LongZigzagDecoder::new()))
        }

        (TSEncoding::Chimp, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntChimpDecoder::new()))
        }
        (TSEncoding::Chimp, TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Vector) => {
            Ok(Box::new(LongChimpDecoder::new()))
        }
        (TSEncoding::Chimp, TSDataType::Float) => Ok(Box::new(SinglePrecisionChimpDecoder::new())),
        (TSEncoding::Chimp, TSDataType::Double) => Ok(Box::new(DoublePrecisionChimpDecoder::new())),

        (TSEncoding::Sprintz, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntSprintzDecoder::new()))
        }
        (TSEncoding::Sprintz, TSDataType::Int64 | TSDataType::Timestamp) => {
            Ok(Box::new(LongSprintzDecoder::new()))
        }
        (TSEncoding::Sprintz, TSDataType::Float) => Ok(Box::new(FloatSprintzDecoder::new())),
        (TSEncoding::Sprintz, TSDataType::Double) => Ok(Box::new(DoubleSprintzDecoder::new())),

        (TSEncoding::Rlbe, TSDataType::Int32 | TSDataType::Date) => {
            Ok(Box::new(IntRlbeDecoder::new()))
        }
        (TSEncoding::Rlbe, TSDataType::Int64 | TSDataType::Timestamp) => {
            Ok(Box::new(LongRlbeDecoder::new()))
        }
        (TSEncoding::Rlbe, TSDataType::Float) => Ok(Box::new(FloatRlbeDecoder::new())),
        (TSEncoding::Rlbe, TSDataType::Double) => Ok(Box::new(DoubleRlbeDecoder::new())),

        (TSEncoding::Camel, TSDataType::Double) => Ok(Box::new(CamelDecoder::new())),

        _ => Err(TsFileError::Encoding(format!(
            "decoder not found for encoding {encoding:?} and data type {data_type:?}"
        ))),
    }
}
