//! The `farm_fingerprint` SQL function: BigQuery's `FARM_FINGERPRINT`, so a query can reproduce a
//! bucket BigQuery computes, such as `abs(farm_fingerprint(key)) % 300`.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayAccessor, ArrayBuilder, AsArray, Int64Array, Int64Builder, downcast_run_array,
    },
    datatypes::{ArrowNativeType, DataType},
};
use datafusion::{
    common::{Result, exec_err, types::logical_string},
    logical_expr::{
        Coercion, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        TypeSignature, TypeSignatureClass, Volatility,
    },
};

// FarmHash Fingerprint64.
//
// Ported from Google's FarmHash, https://github.com/google/farmhash, `src/farmhash.cc`:
// `Fingerprint64`, which is `farmhashna::Hash64`, and the helpers it calls. The `farmhash` crate
// 1.1.5 ports the same code but runs its long-input loop `len / 64` times where the C++ runs it
// `(len - 1) / 64` times, so it disagrees with BigQuery at 128, 192, 256, ... bytes. This port
// keeps the C++ bound.
//
// Copyright (c) 2014 Google, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of this software
// and associated documentation files (the "Software"), to deal in the Software without
// restriction, including without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all copies or
// substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING
// BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

// Primes between 2^63 and 2^64.
const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;

/// Little-endian `u64` at `s[at..at + 8]`.
fn fetch64(s: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(s[at..at + 8].try_into().expect("an 8-byte slice"))
}

/// Little-endian `u32` at `s[at..at + 4]`, widened.
fn fetch32(s: &[u8], at: usize) -> u64 {
    u64::from(u32::from_le_bytes(
        s[at..at + 4].try_into().expect("a 4-byte slice"),
    ))
}

fn shift_mix(value: u64) -> u64 {
    value ^ (value >> 47)
}

fn hash_len_16(u: u64, v: u64, mul: u64) -> u64 {
    let mut a = (u ^ v).wrapping_mul(mul);
    a ^= a >> 47;
    let mut b = (v ^ a).wrapping_mul(mul);
    b ^= b >> 47;
    b.wrapping_mul(mul)
}

fn hash_len_0_to_16(s: &[u8]) -> u64 {
    let len = s.len();
    if len >= 8 {
        let mul = K2.wrapping_add(len as u64 * 2);
        let a = fetch64(s, 0).wrapping_add(K2);
        let b = fetch64(s, len - 8);
        let c = b.rotate_right(37).wrapping_mul(mul).wrapping_add(a);
        let d = a.rotate_right(25).wrapping_add(b).wrapping_mul(mul);
        return hash_len_16(c, d, mul);
    }
    if len >= 4 {
        let mul = K2.wrapping_add(len as u64 * 2);
        let a = fetch32(s, 0);
        return hash_len_16(len as u64 + (a << 3), fetch32(s, len - 4), mul);
    }
    if len > 0 {
        let a = u64::from(s[0]);
        let b = u64::from(s[len >> 1]);
        let c = u64::from(s[len - 1]);
        let y = a + (b << 8);
        let z = len as u64 + (c << 2);
        return shift_mix(y.wrapping_mul(K2) ^ z.wrapping_mul(K0)).wrapping_mul(K2);
    }
    K2
}

fn hash_len_17_to_32(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = fetch64(s, 0).wrapping_mul(K1);
    let b = fetch64(s, 8);
    let c = fetch64(s, len - 8).wrapping_mul(mul);
    let d = fetch64(s, len - 16).wrapping_mul(K2);
    hash_len_16(
        a.wrapping_add(b)
            .rotate_right(43)
            .wrapping_add(c.rotate_right(30))
            .wrapping_add(d),
        a.wrapping_add(b.wrapping_add(K2).rotate_right(18))
            .wrapping_add(c),
        mul,
    )
}

fn hash_len_33_to_64(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = fetch64(s, 0).wrapping_mul(K2);
    let b = fetch64(s, 8);
    let c = fetch64(s, len - 8).wrapping_mul(mul);
    let d = fetch64(s, len - 16).wrapping_mul(K2);
    let y = a
        .wrapping_add(b)
        .rotate_right(43)
        .wrapping_add(c.rotate_right(30))
        .wrapping_add(d);
    let z = hash_len_16(
        y,
        a.wrapping_add(b.wrapping_add(K2).rotate_right(18))
            .wrapping_add(c),
        mul,
    );
    let e = fetch64(s, 16).wrapping_mul(mul);
    let f = fetch64(s, 24);
    let g = y.wrapping_add(fetch64(s, len - 32)).wrapping_mul(mul);
    let h = z.wrapping_add(fetch64(s, len - 24)).wrapping_mul(mul);
    hash_len_16(
        e.wrapping_add(f)
            .rotate_right(43)
            .wrapping_add(g.rotate_right(30))
            .wrapping_add(h),
        e.wrapping_add(f.wrapping_add(a).rotate_right(18))
            .wrapping_add(g),
        mul,
    )
}

/// A 16-byte hash of `s[at..at + 32]`, `a` and `b`.
fn weak_hash_len_32_with_seeds(s: &[u8], at: usize, a: u64, b: u64) -> (u64, u64) {
    let (w, x, y, z) = (
        fetch64(s, at),
        fetch64(s, at + 8),
        fetch64(s, at + 16),
        fetch64(s, at + 24),
    );
    let mut a = a.wrapping_add(w);
    let mut b = b.wrapping_add(a).wrapping_add(z).rotate_right(21);
    let c = a;
    a = a.wrapping_add(x).wrapping_add(y);
    b = b.wrapping_add(a.rotate_right(44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

/// FarmHash `Fingerprint64(s)`.
fn fingerprint64(s: &[u8]) -> u64 {
    let len = s.len();
    if len <= 16 {
        return hash_len_0_to_16(s);
    }
    if len <= 32 {
        return hash_len_17_to_32(s);
    }
    if len <= 64 {
        return hash_len_33_to_64(s);
    }

    const SEED: u64 = 81;
    let mut x = SEED;
    let mut y = SEED.wrapping_mul(K1).wrapping_add(113);
    let mut z = shift_mix(y.wrapping_mul(K2).wrapping_add(113)).wrapping_mul(K2);
    let mut v = (0_u64, 0_u64);
    let mut w = (0_u64, 0_u64);
    x = x.wrapping_mul(K2).wrapping_add(fetch64(s, 0));

    let mut remaining = s;
    while remaining.len() > 64 {
        let (block, rest) = remaining.split_at(64);
        remaining = rest;
        x = x
            .wrapping_add(y)
            .wrapping_add(v.0)
            .wrapping_add(fetch64(block, 8))
            .rotate_right(37)
            .wrapping_mul(K1);
        y = y
            .wrapping_add(v.1)
            .wrapping_add(fetch64(block, 48))
            .rotate_right(42)
            .wrapping_mul(K1);
        x ^= w.1;
        y = y.wrapping_add(v.0).wrapping_add(fetch64(block, 40));
        z = z.wrapping_add(w.0).rotate_right(33).wrapping_mul(K1);
        v = weak_hash_len_32_with_seeds(block, 0, v.1.wrapping_mul(K1), x.wrapping_add(w.0));
        w = weak_hash_len_32_with_seeds(
            block,
            32,
            z.wrapping_add(w.1),
            y.wrapping_add(fetch64(block, 16)),
        );
        std::mem::swap(&mut z, &mut x);
    }

    // For non-multiples of 64, the final window overlaps the preceding block.
    let tail = &s[len - 64..];
    let mul = K1.wrapping_add((z & 0xff) << 1);
    w.0 = w.0.wrapping_add(((len - 1) & 63) as u64);
    v.0 = v.0.wrapping_add(w.0);
    w.0 = w.0.wrapping_add(v.0);
    x = x
        .wrapping_add(y)
        .wrapping_add(v.0)
        .wrapping_add(fetch64(tail, 8))
        .rotate_right(37)
        .wrapping_mul(mul);
    y = y
        .wrapping_add(v.1)
        .wrapping_add(fetch64(tail, 48))
        .rotate_right(42)
        .wrapping_mul(mul);
    x ^= w.1.wrapping_mul(9);
    y = y
        .wrapping_add(v.0.wrapping_mul(9))
        .wrapping_add(fetch64(tail, 40));
    z = z.wrapping_add(w.0).rotate_right(33).wrapping_mul(mul);
    v = weak_hash_len_32_with_seeds(tail, 0, v.1.wrapping_mul(mul), x.wrapping_add(w.0));
    w = weak_hash_len_32_with_seeds(
        tail,
        32,
        z.wrapping_add(w.1),
        y.wrapping_add(fetch64(tail, 16)),
    );
    std::mem::swap(&mut z, &mut x);
    hash_len_16(
        hash_len_16(v.0, w.0, mul)
            .wrapping_add(shift_mix(y).wrapping_mul(K0))
            .wrapping_add(z),
        hash_len_16(v.1, w.1, mul).wrapping_add(x),
        mul,
    )
}

/// BigQuery's `FARM_FINGERPRINT(value)`: FarmHash Fingerprint64 of a string's or a binary
/// value's bytes, read as a signed 64-bit integer. NULL in, NULL out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FarmFingerprint {
    signature: Signature,
}

impl FarmFingerprint {
    fn new() -> Self {
        Self {
            // Matching logical types keeps arbitrary binary dictionary values out of UTF-8 casts.
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Native(logical_string()),
                    )]),
                    TypeSignature::Coercible(vec![Coercion::new_exact(TypeSignatureClass::Binary)]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

/// The `farm_fingerprint` SQL function, for `--query`.
pub(super) fn farm_fingerprint_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(FarmFingerprint::new())
}

fn signed(bytes: &[u8]) -> i64 {
    fingerprint64(bytes).cast_signed()
}

fn hash_array<A: ArrayAccessor>(array: A) -> Int64Array
where
    A::Item: AsRef<[u8]>,
{
    let Some(nulls) = array.nulls().filter(|nulls| nulls.null_count() > 0) else {
        return Int64Array::from_unary(array, |value| signed(value.as_ref()));
    };

    // IPC writers can retain the physical value buffer under the validity bitmap.
    let mut hashes = vec![0; array.len()];
    for (start, end) in nulls.valid_slices() {
        for (slot, index) in hashes[start..end].iter_mut().zip(start..end) {
            *slot = signed(array.value(index).as_ref());
        }
    }
    Int64Array::new(hashes.into(), Some(nulls.clone()))
}

fn fingerprint_column(array: &dyn Array) -> Result<Int64Array> {
    Ok(downcast_run_array! {
        array => {
            // Hash each visible run once, even when a batch starts or ends mid-run.
            let hashes = fingerprint_column(array.values_slice().as_ref())?;
            if hashes.len() == array.len() {
                return Ok(hashes);
            }
            let mut output = Int64Builder::with_capacity(array.len());
            for (end, hash) in array.run_ends().sliced_values().zip(&hashes) {
                let count = end.as_usize() - output.len();
                match hash {
                    Some(value) => output.append_value_n(value, count),
                    None => output.append_nulls(count),
                }
            }
            output.finish()
        }
        DataType::Utf8 => hash_array(array.as_string::<i32>()),
        DataType::LargeUtf8 => hash_array(array.as_string::<i64>()),
        DataType::Utf8View => hash_array(array.as_string_view()),
        DataType::Binary => hash_array(array.as_binary::<i32>()),
        DataType::LargeBinary => hash_array(array.as_binary::<i64>()),
        DataType::BinaryView => hash_array(array.as_binary_view()),
        DataType::FixedSizeBinary(_) => hash_array(array.as_fixed_size_binary()),
        DataType::Dictionary(_, value_type) => {
            let decoded = arrow::compute::cast(array, value_type)?;
            fingerprint_column(decoded.as_ref())?
        }
        other => return exec_err!("farm_fingerprint does not take {other}"),
    })
}

impl ScalarUDFImpl for FarmFingerprint {
    fn name(&self) -> &str {
        "farm_fingerprint"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return exec_err!("farm_fingerprint takes one argument");
        };
        let array = input.to_array(args.number_rows)?;
        let hashes = fingerprint_column(array.as_ref())?;
        Ok(ColumnarValue::Array(Arc::new(hashes)))
    }
}

#[cfg(test)]
mod google_vectors;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_values_have_zero_hash_slots() {
        use arrow::{
            array::{Array, StringArray},
            buffer::NullBuffer,
        };

        let input = StringArray::from(vec!["prefix", "", "masked", "hello world"]);
        let (offsets, bytes, _) = input.into_parts();
        let validity = NullBuffer::from(vec![true, true, false, true]);
        let sliced = StringArray::new(offsets, bytes, Some(validity)).slice(1, 3);
        let hashes = hash_array(&sliced);

        assert!(hashes.is_null(1));
        assert_eq!(
            hashes.values().as_ref(),
            &[signed(b""), 0, signed(b"hello world")]
        );
    }

    #[test]
    fn fingerprint_sliced_binary_runs() {
        use arrow::{
            array::{BinaryDictionaryBuilder, Int16Array, RunArray},
            datatypes::{Int16Type, Int32Type},
        };

        let mut dictionary = BinaryDictionaryBuilder::<Int32Type>::new();
        dictionary.append(b"outside").unwrap();
        dictionary.append(b"left").unwrap();
        dictionary.append_null();
        dictionary.append([0xff]).unwrap();
        let runs = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![2, 5, 7, 12]),
            &dictionary.finish(),
        )
        .unwrap();

        let hashes = fingerprint_column(&runs.slice(4, 5)).unwrap();
        assert_eq!(
            hashes.iter().collect::<Vec<_>>(),
            [
                Some(signed(b"left")),
                None,
                None,
                Some(signed(&[0xff])),
                Some(signed(&[0xff])),
            ]
        );
        assert_eq!(&hashes.values()[1..3], &[0, 0]);
    }

    /// Values BigQuery returns for `FARM_FINGERPRINT`, one for each length branch of the hash.
    #[test]
    fn matches_bigquery() {
        let cases: [(&str, i64); 12] = [
            ("", -7_286_425_919_675_154_353),
            ("a", -5_528_939_962_900_187_677),
            ("abc", 2_640_714_258_260_161_385),
            ("abcd", 1_897_425_971_756_105_985),
            ("abcdefgh", -78_300_442_537_744_119),
            ("hello world", 6_381_520_714_923_946_011),
            ("abcdefghijklmnop", 6_080_716_761_534_418_621),
            ("abcdefghijklmnopq", -7_052_348_088_954_416_216),
            ("abcdefghijklmnopqrstuvwxyz012345", 934_449_955_909_727_258),
            (
                "abcdefghijklmnopqrstuvwxyz0123456",
                -820_024_252_881_666_549,
            ),
            ("e4d909c290d0fb1ca068ffaddf22cbd0", -409_546_095_460_790_309),
            ("héllo wörld ✓", 276_027_234_456_023_084),
        ];
        for (input, expected) in cases {
            assert_eq!(
                signed(input.as_bytes()),
                expected,
                "FARM_FINGERPRINT({input:?})"
            );
        }
    }

    /// Distinct bytes expose an off-by-one in the tail that repeated bytes would hide.
    #[test]
    fn overlapping_tail_matches_google_fingerprint64() {
        let input = (0_u8..=128).collect::<Vec<_>>();
        assert_eq!(signed(&input), -3_563_574_961_234_704_322);
    }

    /// Values BigQuery returns for `FARM_FINGERPRINT(REPEAT('a', n))` over 64 bytes, on both sides
    /// of each multiple of 64, where the long-input loop runs one more block.
    #[test]
    fn matches_bigquery_past_64_bytes() {
        let cases: [(usize, i64); 10] = [
            (64, 5_893_282_057_753_879_417),
            (65, 7_778_058_094_944_459_892),
            (127, 7_531_535_164_187_061_522),
            (128, -4_747_627_967_806_356_490),
            (129, -266_561_011_801_984_384),
            (191, 4_209_133_491_494_754_004),
            (192, -3_225_629_899_330_117_175),
            (193, 5_374_493_453_501_306_999),
            (256, 8_352_177_767_980_763_459),
            (1000, 2_248_803_365_057_215_855),
        ];
        for (len, expected) in cases {
            assert_eq!(signed(&vec![b'a'; len]), expected, "{len} bytes");
        }
    }

    #[tokio::test]
    async fn runs_in_a_query() {
        use datafusion::prelude::{SessionContext, lit};

        let session = SessionContext::new();
        let udf = farm_fingerprint_udf();
        let batches = session
            .read_empty()
            .unwrap()
            .select(vec![
                udf.call(vec![lit("hello world")]).alias("hash"),
                udf.call(vec![lit(datafusion::common::ScalarValue::Utf8(None))])
                    .alias("missing"),
            ])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = &batches[0];
        let hash = batch
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>();
        assert_eq!(hash.value(0), 6_381_520_714_923_946_011);
        assert!(batch.column(1).is_null(0));
    }
}
