//! Deterministic Bloom filter using FNV-1a + SplitMix64 double hashing.
//!
//! No randomized `HashState` is used so SSTable filter bytes are 100%
//! reproducible across runs and platforms.

use bytes::{BufMut, Bytes, BytesMut};

use crate::error::{Result, StorageError};

/// Compact bit-array Bloom filter attached to every SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bits: Bytes,
    num_bits: usize,
    num_hashes: u8,
}

impl BloomFilter {
    /// Builds a Bloom filter for `keys` using `bits_per_key` bits per entry
    /// (10 bits/key yields ~1% false-positive rate with 7 hash probes).
    #[must_use]
    pub fn build(keys: &[&[u8]], bits_per_key: usize) -> Self {
        let bits_per_key = bits_per_key.max(2);
        let raw_bits = (keys.len() * bits_per_key).max(64);
        let num_bytes = raw_bits.div_ceil(8);
        let num_bits = num_bytes * 8;
        // Optimal k ~= (bits_per_key) * ln(2) ~= 0.69 * bits_per_key, clamped to [1, 30].
        let num_hashes = ((bits_per_key * 69) / 100).clamp(1, 30) as u8;

        let mut bitset = vec![0u8; num_bytes];
        for key in keys {
            let (h1, h2) = hash_pair(key);
            for i in 0..u64::from(num_hashes) {
                let combined = h1.wrapping_add(i.wrapping_mul(h2));
                let bit_idx = (combined as usize) % num_bits;
                bitset[bit_idx / 8] |= 1u8 << (bit_idx % 8);
            }
        }

        Self {
            bits: Bytes::from(bitset),
            num_bits,
            num_hashes,
        }
    }

    /// Tests whether `key` might exist in the SSTable.
    /// Returns `false` only when the key is definitively absent.
    #[must_use]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.num_bits == 0 {
            return false;
        }
        let (h1, h2) = hash_pair(key);
        for i in 0..u64::from(self.num_hashes) {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let bit_idx = (combined as usize) % self.num_bits;
            if (self.bits[bit_idx / 8] & (1u8 << (bit_idx % 8))) == 0 {
                return false;
            }
        }
        true
    }

    /// Serializes the Bloom filter as `[num_hashes: u8][bitset bytes...]`.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(1 + self.bits.len());
        out.put_u8(self.num_hashes);
        out.extend_from_slice(&self.bits);
        out.freeze()
    }

    /// Decodes a Bloom filter from its serialized bytes.
    pub fn decode(data: &Bytes) -> Result<Self> {
        if data.len() < 2 {
            return Err(StorageError::Corruption {
                context: "bloom",
                detail: "bloom filter block too short".to_string(),
            });
        }
        let num_hashes = data[0];
        let bits = data.slice(1..);
        let num_bits = bits.len() * 8;
        Ok(Self {
            bits,
            num_bits,
            num_hashes,
        })
    }
}

/// Deterministic 128-bit hash split into two 64-bit hashes (FNV-1a + SplitMix64 avalanche).
fn hash_pair(data: &[u8]) -> (u64, u64) {
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h1 ^= u64::from(b);
        h1 = h1.wrapping_mul(0x0100_0000_01b3);
    }
    let h2 = splitmix64(h1 ^ 0x9e37_79b9_7f4a_7c15) | 1; // ensure odd delta
    (splitmix64(h1), h2)
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bloom_zero_false_negatives() {
        let keys: Vec<Vec<u8>> = (0..1_000u32).map(|i| i.to_be_bytes().to_vec()).collect();
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let filter = BloomFilter::build(&key_refs, 10);

        for k in &key_refs {
            assert!(filter.may_contain(k));
        }

        let encoded = filter.encode();
        let decoded = BloomFilter::decode(&encoded).unwrap();
        assert_eq!(filter, decoded);

        let mut false_positives = 0;
        for i in 1_000..2_000u32 {
            if decoded.may_contain(&i.to_be_bytes()) {
                false_positives += 1;
            }
        }
        assert!(
            false_positives < 40,
            "unexpectedly high FP count: {false_positives}/1000"
        );
    }
}
