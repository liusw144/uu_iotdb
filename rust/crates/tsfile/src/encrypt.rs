// Ported from Apache TsFile 2.5.0:
// - org.apache.tsfile.encrypt.EncryptParameter / IEncryptor / IDecryptor
// - org.apache.tsfile.encrypt.AES128Encryptor / SM4128Encryptor
//! Transparent chunk-level at-rest encryption for TsFile (`AES-128-CTR` and `SM4-CTR`).
//!
//! Pure Rust, zero external C/assembly dependencies, `#![forbid(unsafe_code)]`-compatible so all
//! cross-compilation targets (Windows x64, Linux x64/ARM64/RISC-V 64, macOS) remain self-contained.
//! File-level encryption headers are recorded in `TsFileMetadata.ts_file_properties`:
//! - `encrypt_type`: `"AES128"` or `"SM4128"`
//! - `encrypt_iv`: 16-byte initialization vector
//! - `encrypt_key_check`: 16-byte encrypted sentinel verifying key correctness on open.

use crate::error::{Result, TsFileError};

pub const PROP_ENCRYPT_TYPE: &str = "encrypt_type";
pub const PROP_ENCRYPT_IV: &str = "encrypt_iv";
pub const PROP_ENCRYPT_KEY_CHECK: &str = "encrypt_key_check";

const KEY_CHECK_SENTINEL: [u8; 16] = *b"TSFILE_KEY_CHECK";

/// Supported TsFile transparent encryption algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptAlgorithm {
    Unencrypted,
    Aes128Ctr,
    Sm4Ctr,
}

impl EncryptAlgorithm {
    pub fn as_property_str(self) -> &'static str {
        match self {
            Self::Unencrypted => "UNENCRYPTED",
            Self::Aes128Ctr => "AES128",
            Self::Sm4Ctr => "SM4128",
        }
    }

    pub fn from_property_str(raw: &str) -> Result<Self> {
        let up = raw.trim().to_ascii_uppercase();
        match up.as_str() {
            "" | "UNENCRYPTED" | "NONE" => Ok(Self::Unencrypted),
            "AES128" | "AES-128" | "AES-128-CTR" | "AES128CTR" => Ok(Self::Aes128Ctr),
            "SM4" | "SM4128" | "SM4-CTR" | "SM4128CTR" => Ok(Self::Sm4Ctr),
            other => Err(TsFileError::InvalidArgument(format!(
                "unsupported TsFile encryption algorithm: {other}"
            ))),
        }
    }
}

/// Configuration for encrypting or decrypting a TsFile's chunk payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptConfig {
    pub algorithm: EncryptAlgorithm,
    pub key: [u8; 16],
    pub iv: [u8; 16],
}

impl EncryptConfig {
    pub fn aes128(key: [u8; 16], iv: [u8; 16]) -> Self {
        Self {
            algorithm: EncryptAlgorithm::Aes128Ctr,
            key,
            iv,
        }
    }

    pub fn sm4(key: [u8; 16], iv: [u8; 16]) -> Self {
        Self {
            algorithm: EncryptAlgorithm::Sm4Ctr,
            key,
            iv,
        }
    }

    /// Computes the 16-byte key verification token stored in `TsFileMetadata.ts_file_properties`.
    pub fn key_check_token(&self) -> [u8; 16] {
        match self.algorithm {
            EncryptAlgorithm::Unencrypted => [0u8; 16],
            EncryptAlgorithm::Aes128Ctr => aes128_encrypt_block(&self.key, &KEY_CHECK_SENTINEL),
            EncryptAlgorithm::Sm4Ctr => sm4_encrypt_block(&self.key, &KEY_CHECK_SENTINEL),
        }
    }

    /// Encrypts or decrypts (symmetric CTR mode) a chunk's payload bytes anchored at `chunk_offset`.
    ///
    /// Uses a collision-free 64+64 bit partitioned counter:
    /// - High 64 bits: `u64::from_be_bytes(iv[0..8]) ^ chunk_offset` (unique per chunk in the file)
    /// - Low 64 bits: `u64::from_be_bytes(iv[8..16]).wrapping_add(block_index)` (unique per block in chunk)
    ///
    /// Because `chunk_offset` is strictly unique across chunks in a TsFile and `block_index` only
    /// advances the low 64-bit word, keystream counters across distinct chunks are provably disjoint.
    pub fn apply_ctr(&self, chunk_offset: u64, data: &[u8]) -> Vec<u8> {
        if self.algorithm == EncryptAlgorithm::Unencrypted || data.is_empty() {
            return data.to_vec();
        }
        let mut out = data.to_vec();
        let mut iv_hi = [0u8; 8];
        let mut iv_lo = [0u8; 8];
        iv_hi.copy_from_slice(&self.iv[..8]);
        iv_lo.copy_from_slice(&self.iv[8..]);
        let hi_word = u64::from_be_bytes(iv_hi) ^ chunk_offset;
        let mut lo_word = u64::from_be_bytes(iv_lo);
        let mut ctr_bytes = [0u8; 16];
        ctr_bytes[..8].copy_from_slice(&hi_word.to_be_bytes());
        for block in out.chunks_mut(16) {
            ctr_bytes[8..].copy_from_slice(&lo_word.to_be_bytes());
            let keystream = match self.algorithm {
                EncryptAlgorithm::Aes128Ctr => aes128_encrypt_block(&self.key, &ctr_bytes),
                EncryptAlgorithm::Sm4Ctr => sm4_encrypt_block(&self.key, &ctr_bytes),
                EncryptAlgorithm::Unencrypted => unreachable!(),
            };
            for (b, k) in block.iter_mut().zip(keystream.iter()) {
                *b ^= *k;
            }
            lo_word = lo_word.wrapping_add(1);
        }
        out
    }
}

// ===========================================================================
// Pure-Rust FIPS-197 AES-128 Block Cipher (GF(2^8) algebraic S-box)
// ===========================================================================

fn gf_mul(mut a: u8, mut b: u8) -> u8 {
    let mut p = 0u8;
    for _ in 0..8 {
        if (b & 1) != 0 {
            p ^= a;
        }
        let hi = a & 0x80;
        a <<= 1;
        if hi != 0 {
            a ^= 0x1B;
        }
        b >>= 1;
    }
    p
}

fn gf_inv(a: u8) -> u8 {
    if a == 0 {
        return 0;
    }
    // a^254 in GF(2^8)
    let mut res = 1u8;
    let mut base = a;
    let mut exp = 254u8;
    while exp > 0 {
        if (exp & 1) != 0 {
            res = gf_mul(res, base);
        }
        base = gf_mul(base, base);
        exp >>= 1;
    }
    res
}

fn aes_sbox(x: u8) -> u8 {
    let y = gf_inv(x);
    y ^ y.rotate_left(1) ^ y.rotate_left(2) ^ y.rotate_left(3) ^ y.rotate_left(4) ^ 0x63
}

fn aes128_key_expansion(key: &[u8; 16]) -> [[u8; 16]; 11] {
    let mut w = [[0u8; 4]; 44];
    for i in 0..4 {
        w[i] = [key[4 * i], key[4 * i + 1], key[4 * i + 2], key[4 * i + 3]];
    }
    let mut rcon = 1u8;
    for i in 4..44 {
        let mut temp = w[i - 1];
        if i % 4 == 0 {
            temp = [
                aes_sbox(temp[1]) ^ rcon,
                aes_sbox(temp[2]),
                aes_sbox(temp[3]),
                aes_sbox(temp[0]),
            ];
            rcon = gf_mul(rcon, 2);
        }
        for j in 0..4 {
            w[i][j] = w[i - 4][j] ^ temp[j];
        }
    }
    let mut round_keys = [[0u8; 16]; 11];
    for r in 0..11 {
        for c in 0..4 {
            round_keys[r][4 * c..4 * c + 4].copy_from_slice(&w[4 * r + c]);
        }
    }
    round_keys
}

/// Encrypts a single 16-byte block using FIPS-197 AES-128.
pub fn aes128_encrypt_block(key: &[u8; 16], input: &[u8; 16]) -> [u8; 16] {
    let rks = aes128_key_expansion(key);
    let mut s = *input;

    // Initial AddRoundKey
    for i in 0..16 {
        s[i] ^= rks[0][i];
    }

    for (round, rk) in rks.iter().enumerate().skip(1) {
        // SubBytes
        for b in &mut s {
            *b = aes_sbox(*b);
        }
        // ShiftRows (column-major state)
        let t = s;
        s[1] = t[5];
        s[5] = t[9];
        s[9] = t[13];
        s[13] = t[1];

        s[2] = t[10];
        s[6] = t[14];
        s[10] = t[2];
        s[14] = t[6];

        s[3] = t[15];
        s[7] = t[3];
        s[11] = t[7];
        s[15] = t[11];

        // MixColumns (rounds 1..=9)
        if round < 10 {
            for c in 0..4 {
                let i = 4 * c;
                let a0 = s[i];
                let a1 = s[i + 1];
                let a2 = s[i + 2];
                let a3 = s[i + 3];
                s[i] = gf_mul(a0, 2) ^ gf_mul(a1, 3) ^ a2 ^ a3;
                s[i + 1] = a0 ^ gf_mul(a1, 2) ^ gf_mul(a2, 3) ^ a3;
                s[i + 2] = a0 ^ a1 ^ gf_mul(a2, 2) ^ gf_mul(a3, 3);
                s[i + 3] = gf_mul(a0, 3) ^ a1 ^ a2 ^ gf_mul(a3, 2);
            }
        }

        // AddRoundKey
        for i in 0..16 {
            s[i] ^= rk[i];
        }
    }
    s
}

// ===========================================================================
// Pure-Rust GB/T 32907-2016 SM4 Block Cipher (algebraic GF(2^8) S-box)
// ===========================================================================

fn sm4_gf_mul(mut a: u8, mut b: u8) -> u8 {
    // Irreducible polynomial x^8 + x^7 + x^6 + x^5 + x^4 + x^2 + 1 = 0x1F5
    let mut p = 0u8;
    for _ in 0..8 {
        if (b & 1) != 0 {
            p ^= a;
        }
        let hi = a & 0x80;
        a <<= 1;
        if hi != 0 {
            a ^= 0xF5;
        }
        b >>= 1;
    }
    p
}

fn sm4_gf_inv(a: u8) -> u8 {
    if a == 0 {
        return 0;
    }
    let mut res = 1u8;
    let mut base = a;
    let mut exp = 254u8;
    while exp > 0 {
        if (exp & 1) != 0 {
            res = sm4_gf_mul(res, base);
        }
        base = sm4_gf_mul(base, base);
        exp >>= 1;
    }
    res
}

fn sm4_affine(x: u8) -> u8 {
    // GB/T 32907 affine transform over GF(2): circulant matrix A1 * x + 0xD3
    // LSB-first row 0 is 0xA7, each subsequent row rotated left by 1.
    let mut out = 0u8;
    for i in 0..8 {
        let row = 0xA7u8.rotate_left(i as u32);
        let bit = (row & x).count_ones() as u8 & 1;
        out |= bit << i;
    }
    out ^ 0xD3
}

fn sm4_sbox(x: u8) -> u8 {
    sm4_affine(sm4_gf_inv(sm4_affine(x)))
}

fn sm4_tau(a: u32) -> u32 {
    let b = a.to_be_bytes();
    u32::from_be_bytes([
        sm4_sbox(b[0]),
        sm4_sbox(b[1]),
        sm4_sbox(b[2]),
        sm4_sbox(b[3]),
    ])
}

fn sm4_l(b: u32) -> u32 {
    b ^ b.rotate_left(2) ^ b.rotate_left(10) ^ b.rotate_left(18) ^ b.rotate_left(24)
}

fn sm4_l_prime(b: u32) -> u32 {
    b ^ b.rotate_left(13) ^ b.rotate_left(23)
}

fn sm4_ck(i: usize) -> u32 {
    let mut bytes = [0u8; 4];
    for (j, byte) in bytes.iter_mut().enumerate() {
        *byte = (((4 * i + j) * 7) & 0xFF) as u8;
    }
    u32::from_be_bytes(bytes)
}

fn sm4_key_schedule(key: &[u8; 16]) -> [u32; 32] {
    const FK: [u32; 4] = [0xA3B1_BAC6, 0x56AA_3350, 0x677D_9197, 0xB270_22DC];
    let mut k = [0u32; 36];
    for i in 0..4 {
        let mk = u32::from_be_bytes([key[4 * i], key[4 * i + 1], key[4 * i + 2], key[4 * i + 3]]);
        k[i] = mk ^ FK[i];
    }
    let mut rk = [0u32; 32];
    for i in 0..32 {
        let tmp = k[i + 1] ^ k[i + 2] ^ k[i + 3] ^ sm4_ck(i);
        k[i + 4] = k[i] ^ sm4_l_prime(sm4_tau(tmp));
        rk[i] = k[i + 4];
    }
    rk
}

/// Encrypts a single 16-byte block using GB/T 32907-2016 SM4.
pub fn sm4_encrypt_block(key: &[u8; 16], input: &[u8; 16]) -> [u8; 16] {
    let rk = sm4_key_schedule(key);
    let mut x = [0u32; 36];
    for i in 0..4 {
        x[i] = u32::from_be_bytes([
            input[4 * i],
            input[4 * i + 1],
            input[4 * i + 2],
            input[4 * i + 3],
        ]);
    }
    for i in 0..32 {
        let tmp = x[i + 1] ^ x[i + 2] ^ x[i + 3] ^ rk[i];
        x[i + 4] = x[i] ^ sm4_l(sm4_tau(tmp));
    }
    let mut out = [0u8; 16];
    for (idx, word) in [x[35], x[34], x[33], x[32]].iter().enumerate() {
        out[4 * idx..4 * idx + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aes128_matches_nist_fips_197_vector() {
        let key = [
            0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf,
            0x4f, 0x3c,
        ];
        let pt = [
            0x32, 0x43, 0xf6, 0xa8, 0x88, 0x5a, 0x30, 0x8d, 0x31, 0x31, 0x98, 0xa2, 0xe0, 0x37,
            0x07, 0x34,
        ];
        let expected = [
            0x39, 0x25, 0x84, 0x1d, 0x02, 0xdc, 0x09, 0xfb, 0xdc, 0x11, 0x85, 0x97, 0x19, 0x6a,
            0x0b, 0x32,
        ];
        assert_eq!(aes128_encrypt_block(&key, &pt), expected);
    }

    #[test]
    fn sm4_matches_gbt_32907_vector() {
        let key = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ];
        let pt = key;
        let expected = [
            0x68, 0x1e, 0xdf, 0x34, 0xd2, 0x06, 0x96, 0x5e, 0x86, 0xb3, 0xe9, 0x4f, 0x53, 0x6e,
            0x42, 0x46,
        ];
        assert_eq!(sm4_encrypt_block(&key, &pt), expected);
    }

    #[test]
    fn ctr_roundtrip_aes_and_sm4() {
        let msg = b"Apache IoTDB 2.0.12 transparent TsFile encryption payload!";
        for cfg in [
            EncryptConfig::aes128([0x11; 16], [0x22; 16]),
            EncryptConfig::sm4([0x33; 16], [0x44; 16]),
        ] {
            let ct = cfg.apply_ctr(1024, msg);
            assert_ne!(&ct[..], msg);
            let pt = cfg.apply_ctr(1024, &ct);
            assert_eq!(&pt[..], msg);
        }
    }
}
