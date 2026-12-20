// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's random number generator, `XORShiftRandom`, so that functions with a seed give Spark's
//! values. Spark seeds it with the seed plus the index of the partition. A function here does not
//! know the partition, so it gives the values of the first one.

/// Spark's `XORShiftRandom`, with the methods of `java.util.Random` that its functions use.
pub struct XorShift {
    seed: i64,
    next_gaussian: Option<f64>,
}

impl XorShift {
    pub fn new(seed: i64) -> Self {
        Self {
            seed: hash_seed(seed),
            next_gaussian: None,
        }
    }

    fn next(&mut self, bits: u32) -> i32 {
        let mut seed = self.seed ^ (self.seed << 21);
        seed ^= ((seed as u64) >> 35) as i64;
        seed ^= seed << 4;
        self.seed = seed;
        (seed & ((1i64 << bits) - 1)) as i32
    }

    pub fn next_int(&mut self) -> i32 {
        self.next(32)
    }

    /// Uniform in [0, 1).
    pub fn next_double(&mut self) -> f64 {
        let high = i64::from(self.next(26)) << 27;
        (high + i64::from(self.next(27))) as f64 * f64::powi(2.0, -53)
    }

    /// Standard normal, by Java's polar method, which makes two values at a time.
    pub fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.next_gaussian.take() {
            return value;
        }
        loop {
            let v1 = 2.0 * self.next_double() - 1.0;
            let v2 = 2.0 * self.next_double() - 1.0;
            let s = v1 * v1 + v2 * v2;
            if s < 1.0 && s != 0.0 {
                let multiplier = (-2.0 * s.ln() / s).sqrt();
                self.next_gaussian = Some(v2 * multiplier);
                return v1 * multiplier;
            }
        }
    }
}

/// Scala's `MurmurHash3.arraySeed`.
const ARRAY_SEED: u32 = 0x3c07_4a61;

fn hash_seed(seed: i64) -> i64 {
    let bytes = seed.to_be_bytes();
    let low = bytes_hash(&bytes, ARRAY_SEED);
    let high = bytes_hash(&bytes, low);
    ((u64::from(high) << 32) | u64::from(low)) as i64
}

/// Scala's `MurmurHash3.bytesHash`, for 8 bytes.
fn bytes_hash(bytes: &[u8; 8], seed: u32) -> u32 {
    let mut h = seed;
    for word in bytes.as_chunks::<4>().0 {
        let mut k = u32::from_le_bytes(*word);
        k = k
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593);
        h ^= k;
        h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    h ^= bytes.len() as u32;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// Spark's `randstr`: characters from 0-9, a-z and A-Z.
pub fn random_string(rng: &mut XorShift, length: usize) -> String {
    let characters = (0..length).map(|_| {
        let v = (rng.next_int() % 62).unsigned_abs() as u8;
        char::from(match v {
            0..10 => b'0' + v,
            10..36 => b'a' + v - 10,
            _ => b'A' + v - 36,
        })
    });
    characters.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_of_spark() {
        assert_eq!(random_string(&mut XorShift::new(0), 10), "ceV0PXaR2I");
        let mut rng = XorShift::new(7);
        assert_eq!(random_string(&mut rng, 6).to_uppercase(), "6OGZ59");
    }
}
