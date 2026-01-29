//! Common utilities for moka benchmarks.
//!
//! This module provides a Zipfian key generator and shared constants used across
//! all benchmark files.

// Allow dead_code because this module is included in multiple benchmarks,
// and not all benchmarks use all utilities (e.g., cache_eviction doesn't use Zipfian).
#![allow(dead_code)]

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use rand_distr::Zipf;
use std::hash::{Hash, Hasher};

/// Default cache capacity used in benchmarks.
pub const CACHE_SIZE: u64 = 32_768;

/// Total number of unique keys in the key space.
pub const NUM_KEYS: usize = 1_048_576;

/// Zipfian exponent controlling the skewness of the distribution.
/// Higher values mean more skewed access patterns (more hot keys).
const ZIPFIAN_EXPONENT: f64 = 0.99;

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;

/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x100000001b3;

/// A Zipfian generator that produces scrambled keys following a power-law distribution.
///
/// This mirrors the behavior of Caffeine's ScrambledZipfianGenerator, which:
/// 1. Generates a Zipfian-distributed rank
/// 2. Scrambles it using FNV hash to spread hot keys across the key space
///
/// The scrambling ensures that hot keys are not clustered at low indices,
/// which better simulates real-world cache access patterns.
pub struct ScrambledZipfianGenerator {
    keys: Vec<u64>,
}

impl ScrambledZipfianGenerator {
    /// Creates a new generator with pre-generated keys.
    ///
    /// # Arguments
    /// * `num_keys` - Size of the key space
    /// * `count` - Number of keys to pre-generate
    /// * `seed` - Random seed for reproducibility
    pub fn new(num_keys: usize, count: usize, seed: u64) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let zipf = Zipf::new(num_keys as u64, ZIPFIAN_EXPONENT).unwrap();

        let keys: Vec<u64> = (0..count)
            .map(|_| {
                let rank: f64 = rng.sample(zipf);
                scramble_fnv(rank as u64)
            })
            .collect();

        Self { keys }
    }

    /// Returns the pre-generated keys slice.
    pub fn keys(&self) -> &[u64] {
        &self.keys
    }
}

/// Scrambles a value using FNV-1a hash.
///
/// This spreads Zipfian ranks across the key space to avoid clustering
/// of hot keys at low indices.
#[inline]
fn scramble_fnv(value: u64) -> u64 {
    let mut hasher = FnvHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Simple FNV-1a hasher for key scrambling.
struct FnvHasher {
    state: u64,
}

impl FnvHasher {
    fn new() -> Self {
        Self {
            state: FNV_OFFSET_BASIS,
        }
    }
}

impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.state
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.state ^= *byte as u64;
            self.state = self.state.wrapping_mul(FNV_PRIME);
        }
    }
}

#[cfg(test)]
mod tests {
    #[allow(unused_imports)]
    use super::{ScrambledZipfianGenerator, NUM_KEYS};

    #[test]
    fn test_generator_produces_deterministic_keys() {
        let gen1 = ScrambledZipfianGenerator::new(NUM_KEYS, 100, 42);
        let gen2 = ScrambledZipfianGenerator::new(NUM_KEYS, 100, 42);

        assert_eq!(gen1.keys(), gen2.keys());
    }
}
