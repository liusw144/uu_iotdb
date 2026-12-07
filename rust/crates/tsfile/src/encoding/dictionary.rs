// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DictionaryEncoder.java#DictionaryEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DictionaryDecoder.java#DictionaryDecoder

use std::collections::HashMap;

use crate::encoding::rle::{IntRleDecoder, IntRleEncoder};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::binary::Binary;
use crate::utils::varint::{put_var_int, read_var_int_slice};

/// Dictionary encoder for `TEXT` / `STRING`:
/// `<map length: varInt> ([<entry length: varInt> <entry bytes>])* <IntRle-encoded indexes>`.
#[derive(Debug, Clone, Default)]
pub struct DictionaryEncoder {
    entry_index: HashMap<Binary, i32>,
    index_entry: Vec<Binary>,
    values_encoder: IntRleEncoder,
    map_size: usize,
}

impl DictionaryEncoder {
    pub fn new() -> Self {
        Self::default()
    }

    fn reset(&mut self) {
        self.entry_index.clear();
        self.index_entry.clear();
        self.map_size = 0;
    }
}

impl Encoder for DictionaryEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Dictionary
    }

    fn encode_binary(&mut self, value: &Binary, out: &mut Vec<u8>) -> Result<()> {
        let idx = match self.entry_index.get(value) {
            Some(&i) => i,
            None => {
                // Java: index = entryIndex.size() *before* insertion
                let i = self.entry_index.len() as i32;
                self.entry_index.insert(value.clone(), i);
                self.index_entry.push(value.clone());
                self.map_size += value.len();
                i
            }
        };
        self.values_encoder.encode_i32(idx, out)
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        put_var_int(self.index_entry.len() as i32, out);
        for v in &self.index_entry {
            put_var_int(v.len() as i32, out);
            out.extend_from_slice(v.values());
        }
        self.values_encoder.flush(out)?;
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        12
    }

    fn max_byte_size(&self) -> usize {
        4 + self.map_size + self.values_encoder.max_byte_size()
    }
}

/// Dictionary decoder (`TEXT` / `STRING`).
#[derive(Debug, Clone, Default)]
pub struct DictionaryDecoder {
    entries: Option<Vec<Binary>>,
    value_decoder: IntRleDecoder,
}

impl DictionaryDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    fn init_map(&mut self, buf: &mut &[u8]) -> Result<()> {
        let length = read_var_int_slice(buf)?;
        if length < 0 {
            return Err(TsFileError::Corrupted(format!(
                "negative dictionary size: {length}"
            )));
        }
        let mut entries = Vec::with_capacity((length as usize).min(buf.len()));
        for _ in 0..length {
            let len = read_var_int_slice(buf)?;
            if len < 0 || buf.len() < len as usize {
                return Err(TsFileError::UnexpectedEof {
                    needed: len.max(0) as usize,
                    remaining: buf.len(),
                });
            }
            let len = len as usize;
            entries.push(Binary::new(buf[..len].to_vec()));
            *buf = &buf[len..];
        }
        self.entries = Some(entries);
        Ok(())
    }
}

impl Decoder for DictionaryDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Dictionary
    }

    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if self.entries.is_none() {
            if buf.is_empty() {
                return Ok(false);
            }
            self.init_map(buf)?;
        }
        self.value_decoder.has_next(buf)
    }

    fn read_binary(&mut self, buf: &mut &[u8]) -> Result<Binary> {
        if self.entries.is_none() {
            self.init_map(buf)?;
        }
        let code = self.value_decoder.read_i32(buf)?;
        let entries = self.entries.as_ref().expect("initialized above");
        usize::try_from(code)
            .ok()
            .and_then(|i| entries.get(i))
            .cloned()
            .ok_or_else(|| TsFileError::Corrupted(format!("dictionary index out of range: {code}")))
    }

    fn reset(&mut self) {
        self.entries = None;
        self.value_decoder.reset();
    }
}
