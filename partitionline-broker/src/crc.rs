//! CRC-32C of record payloads, and joining values without reading the bytes again.
//!
//! [`hash`] uses carry-less multiplication, about four times as fast as the
//! `crc32c` crate on a batch where the CPU has AVX-512.
//!
//! `crc32c::crc32c_combine` squares a 32 by 32 bit matrix for every bit of the
//! length, which costs more than hashing a small batch. Advancing a CRC over
//! `n` zero bytes is a multiplication by `x^(8n)` modulo the polynomial, and
//! the powers `x^(2^k)` are known at compile time.

/// Castagnoli polynomial, lowest power in the highest bit.
const POLYNOMIAL: u32 = 0x82f6_3b78;
/// `x^0` in the same bit order.
const ONE: u32 = 1 << 31;
/// Powers needed for any byte length: `8 * n` has at most `usize::BITS + 3` bits.
const POWERS: [u32; usize::BITS as usize + 3] = powers();

/// Product of two polynomials modulo [`POLYNOMIAL`].
const fn multiply(a: u32, mut b: u32) -> u32 {
    let mut product = 0;
    let mut bit = ONE;
    while bit != 0 {
        // Masks instead of branches: the bits are random.
        product ^= b & ((a & bit != 0) as u32).wrapping_neg();
        b = (b >> 1) ^ (POLYNOMIAL & (b & 1).wrapping_neg());
        bit >>= 1;
    }
    product
}

/// `powers[k]` is `x^(2^k)`.
const fn powers() -> [u32; usize::BITS as usize + 3] {
    let mut table = [ONE >> 1; usize::BITS as usize + 3];
    let mut k = 1;
    while k < table.len() {
        table[k] = multiply(table[k - 1], table[k - 1]);
        k += 1;
    }
    table
}

/// CRC-32C of a payload. Call the `crc32c` crate directly for a short header.
pub(crate) fn hash(bytes: &[u8]) -> u32 {
    // A 32-bit algorithm keeps its value in the low half.
    crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, bytes) as u32
}

/// CRC-32C of `A` followed by `bytes`, from the CRC of `A`.
pub(crate) fn extend(first: u32, bytes: &[u8]) -> u32 {
    combine(first, hash(bytes), bytes.len())
}

/// CRC-32C of `A` followed by `B`, from each part's CRC and the length of `B`.
pub(crate) fn combine(first: u32, second: u32, second_len: usize) -> u32 {
    let mut shifted = first;
    let mut left = second_len;
    while left != 0 {
        // Three more powers turn bytes into bits.
        let k = left.trailing_zeros() as usize + 3;
        shifted = multiply(POWERS[k], shifted);
        left &= left - 1;
    }
    shifted ^ second
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combined_crcs_match_hashing_the_joined_bytes() {
        let bytes: Vec<u8> = (0..70_000u32).map(|i| (i * 31 + (i >> 7)) as u8).collect();
        for split in [0, 1, 21, 300] {
            for len in [0, 1, 2, 3, 7, 8, 255, 256, 4095, 65_536, 69_000] {
                let (first, second) = (&bytes[..split], &bytes[split..split + len]);
                assert_eq!(hash(second), crc32c::crc32c(second), "length {len}");
                assert_eq!(
                    extend(hash(first), second),
                    crc32c::crc32c(&bytes[..split + len])
                );
                assert_eq!(
                    combine(crc32c::crc32c(first), crc32c::crc32c(second), len),
                    crc32c::crc32c(&bytes[..split + len]),
                    "split {split}, length {len}"
                );
            }
        }
    }

    #[test]
    fn long_lengths_match_the_matrix_version() {
        for len in [1 << 20, (1 << 30) + 12_345, u32::MAX as usize] {
            let (first, second) = (0x1234_5678, 0x9abc_def0);
            assert_eq!(
                combine(first, second, len),
                crc32c::crc32c_combine(first, second, len)
            );
        }
    }
}
