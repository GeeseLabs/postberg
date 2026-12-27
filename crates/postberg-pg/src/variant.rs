// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Apache Parquet Variant v1 binary encoding and decoding for Iceberg v3 `variant` columns.

use std::collections::BTreeSet;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use serde_json::Map;
use serde_json::Number;
use serde_json::Value;

use crate::PgError;
use crate::Result;

/// Canonical Arrow extension type name for Parquet/Iceberg UUID columns.
pub const UUID_EXTENSION_NAME: &str = "arrow.uuid";

/// Canonical Arrow extension type name for unshredded Parquet Variant columns.
pub const VARIANT_EXTENSION_NAME: &str = "parquet.variant";

/// Empty Parquet Variant v1 metadata (`version=1, sorted=1, offset_size=1, dict_size=0,
/// offset=[0]`).
pub const EMPTY_VARIANT_METADATA: &[u8] = &[0x11, 0x00, 0x00];

/// Parquet Variant v1 encoded JSON `null` primitive (`(0 << 2) | 0`).
pub const NULL_VARIANT_VALUE: &[u8] = &[0x00];

const MAX_DEPTH: usize = 128;

fn byte_width(max_val: usize) -> Result<usize> {
    if max_val <= 0xFF {
        Ok(1)
    } else if max_val <= 0xFFFF {
        Ok(2)
    } else if max_val <= 0x00FF_FFFF {
        Ok(3)
    } else if u32::try_from(max_val).is_ok() {
        Ok(4)
    } else {
        bail!(PgError::new("Parquet Variant offset exceeds 4-byte limit"))
    }
}

fn push_uint(out: &mut Vec<u8>, val: usize, width: usize) {
    let bytes = (val as u32).to_le_bytes();
    out.extend_from_slice(&bytes[..width]);
}

fn collect_keys<'a>(value: &'a Value, keys: &mut BTreeSet<&'a str>, depth: usize) -> Result<()> {
    ensure!(
        depth <= MAX_DEPTH,
        PgError::new("JSON nesting depth exceeds Parquet Variant limit")
    );
    match value {
        Value::Array(items) => {
            for item in items {
                collect_keys(item, keys, depth + 1)?;
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                keys.insert(k.as_str());
                collect_keys(v, keys, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn encode_metadata(keys: &[&str]) -> Result<Vec<u8>> {
    if keys.is_empty() {
        return Ok(EMPTY_VARIANT_METADATA.to_vec());
    }
    let total_bytes: usize = keys.iter().map(|k| k.len()).sum();
    let width = byte_width(keys.len().max(total_bytes))?;
    // version = 1 (bits 0..4), sorted_strings = 1 (bit 4), offset_size_minus_one (bits 6..8).
    let header = 0x01u8 | 0x10u8 | (((width - 1) as u8) << 6);
    let mut out = Vec::with_capacity(1 + width + (keys.len() + 1) * width + total_bytes);
    out.push(header);
    push_uint(&mut out, keys.len(), width);
    let mut offset = 0usize;
    push_uint(&mut out, offset, width);
    for key in keys {
        offset = offset
            .checked_add(key.len())
            .ok_or_raise(|| PgError::new("Parquet Variant dictionary length overflow"))?;
        push_uint(&mut out, offset, width);
    }
    for key in keys {
        out.extend_from_slice(key.as_bytes());
    }
    Ok(out)
}

fn encode_value(value: &Value, keys: &[&str], out: &mut Vec<u8>, depth: usize) -> Result<()> {
    ensure!(
        depth <= MAX_DEPTH,
        PgError::new("JSON nesting depth exceeds Parquet Variant limit")
    );
    match value {
        Value::Null => out.push(0x00),
        Value::Bool(true) => out.push(1 << 2),
        Value::Bool(false) => out.push(2 << 2),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(v) = i8::try_from(i) {
                    out.push(3 << 2);
                    out.push(v as u8);
                } else if let Ok(v) = i16::try_from(i) {
                    out.push(4 << 2);
                    out.extend_from_slice(&v.to_le_bytes());
                } else if let Ok(v) = i32::try_from(i) {
                    out.push(5 << 2);
                    out.extend_from_slice(&v.to_le_bytes());
                } else {
                    out.push(6 << 2);
                    out.extend_from_slice(&i.to_le_bytes());
                }
            } else if let Some(u) = n.as_u64() {
                // Parquet Variant has no unsigned integer primitive; encode u64 > i64::MAX
                // losslessly as Decimal16(scale=0) so full 64-bit precision survives round-trips.
                out.push(10 << 2);
                out.push(0u8);
                out.extend_from_slice(&i128::from(u).to_le_bytes());
            } else if let Some(f) = n.as_f64() {
                ensure!(
                    f.is_finite(),
                    PgError::new("non-finite JSON number is not valid in Parquet Variant")
                );
                out.push(7 << 2);
                out.extend_from_slice(&f.to_le_bytes());
            } else {
                bail!(PgError::new("unsupported JSON number for Parquet Variant"));
            }
        }
        Value::String(s) => {
            let bytes = s.as_bytes();
            if bytes.len() < 64 {
                out.push(((bytes.len() as u8) << 2) | 1);
                out.extend_from_slice(bytes);
            } else {
                let len = u32::try_from(bytes.len())
                    .or_raise(|| PgError::new("Parquet Variant string exceeds 4 GiB"))?;
                out.push(16 << 2);
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
        Value::Array(items) => {
            let mut payload = Vec::new();
            let mut offsets = Vec::with_capacity(items.len() + 1);
            offsets.push(0usize);
            for item in items {
                encode_value(item, keys, &mut payload, depth + 1)?;
                offsets.push(payload.len());
            }
            let offset_width = byte_width(payload.len())?;
            let is_large = items.len() > 255;
            let count_u32 = u32::try_from(items.len())
                .or_raise(|| PgError::new("Parquet Variant array exceeds u32 length"))?;
            let header = ((offset_width - 1) as u8) | if is_large { 0x04 } else { 0 };
            out.push((header << 2) | 3);
            if is_large {
                out.extend_from_slice(&count_u32.to_le_bytes());
            } else {
                out.push(items.len() as u8);
            }
            for offset in offsets {
                push_uint(out, offset, offset_width);
            }
            out.extend_from_slice(&payload);
        }
        Value::Object(map) => {
            let mut entries: Vec<(&str, &Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let mut field_ids = Vec::with_capacity(entries.len());
            let mut offsets = Vec::with_capacity(entries.len() + 1);
            let mut payload = Vec::new();
            offsets.push(0usize);
            for (key, val) in entries {
                let id = keys
                    .binary_search(&key)
                    .ok()
                    .ok_or_raise(|| PgError::new("missing Parquet Variant dictionary key"))?;
                field_ids.push(id);
                encode_value(val, keys, &mut payload, depth + 1)?;
                offsets.push(payload.len());
            }
            let max_id = field_ids.iter().copied().max().unwrap_or(0);
            let id_width = byte_width(max_id)?;
            let offset_width = byte_width(payload.len())?;
            let is_large = field_ids.len() > 255;
            let count_u32 = u32::try_from(field_ids.len())
                .or_raise(|| PgError::new("Parquet Variant object exceeds u32 field count"))?;
            let header = ((offset_width - 1) as u8)
                | (((id_width - 1) as u8) << 2)
                | if is_large { 0x10 } else { 0 };
            out.push((header << 2) | 2);
            if is_large {
                out.extend_from_slice(&count_u32.to_le_bytes());
            } else {
                out.push(field_ids.len() as u8);
            }
            for id in field_ids {
                push_uint(out, id, id_width);
            }
            for offset in offsets {
                push_uint(out, offset, offset_width);
            }
            out.extend_from_slice(&payload);
        }
    }
    Ok(())
}

/// Encode a JSON text string into unshredded Parquet Variant v1 `(metadata, value)` binary blobs.
pub fn encode_json_str(json: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let parsed: Value = serde_json::from_str(json)
        .or_raise(|| PgError::new("invalid JSON text for Parquet Variant encoding"))?;
    encode_json_value(&parsed)
}

/// Encode a `serde_json::Value` into unshredded Parquet Variant v1 `(metadata, value)` binary
/// blobs.
pub fn encode_json_value(value: &Value) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut key_set = BTreeSet::new();
    collect_keys(value, &mut key_set, 0)?;
    let keys: Vec<&str> = key_set.into_iter().collect();
    let metadata = encode_metadata(&keys)?;
    let mut out = Vec::new();
    encode_value(value, &keys, &mut out, 0)?;
    Ok((metadata, out))
}

fn invalid_variant() -> PgError {
    PgError::new("invalid Parquet Variant binary encoding")
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = input.split_at_checked(n).ok_or_raise(invalid_variant)?;
    *input = tail;
    Ok(head)
}

fn read_uint(bytes: &[u8]) -> usize {
    let mut word = [0u8; 4];
    word[..bytes.len()].copy_from_slice(bytes);
    u32::from_le_bytes(word) as usize
}

fn read_word<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    take(input, N)?
        .try_into()
        .map_err(|_| exn::Exn::new(invalid_variant()))
}

fn read_utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).or_raise(invalid_variant)
}

struct VariantDictionary<'a> {
    width: usize,
    offsets: &'a [u8],
    strings: &'a [u8],
}

impl<'a> VariantDictionary<'a> {
    fn parse(mut bytes: &'a [u8]) -> Result<Self> {
        let [header] = read_word(&mut bytes)?;
        ensure!(header & 0x0F == 1, invalid_variant());
        let width = usize::from(header >> 6) + 1;
        let count = read_uint(take(&mut bytes, width)?);
        if count == 0 && bytes.is_empty() {
            return Ok(Self {
                width,
                offsets: &[],
                strings: &[],
            });
        }
        let offsets_len = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(width))
            .ok_or_raise(invalid_variant)?;
        let offsets = take(&mut bytes, offsets_len)?;
        ensure!(
            read_uint(&offsets[..width]) == 0
                && read_uint(&offsets[offsets.len() - width..]) == bytes.len(),
            invalid_variant()
        );
        Ok(Self {
            width,
            offsets,
            strings: bytes,
        })
    }

    fn key(&self, id: usize) -> Result<&'a str> {
        let pos = id.checked_mul(self.width).ok_or_raise(invalid_variant)?;
        let pair = self
            .offsets
            .get(pos..)
            .and_then(|s| s.get(..self.width * 2))
            .ok_or_raise(invalid_variant)?;
        let start = read_uint(&pair[..self.width]);
        let end = read_uint(&pair[self.width..]);
        read_utf8(self.strings.get(start..end).ok_or_raise(invalid_variant)?)
    }
}

fn format_scaled_decimal(unscaled: i128, scale: u8) -> String {
    let neg = unscaled < 0;
    let abs = unscaled.unsigned_abs();
    let s = usize::from(scale);
    let raw = abs.to_string();
    let body = if s == 0 {
        raw
    } else if raw.len() <= s {
        format!("0.{}{raw}", "0".repeat(s - raw.len()))
    } else {
        let split = raw.len() - s;
        format!("{}.{}", &raw[..split], &raw[split..])
    };
    if neg { format!("-{body}") } else { body }
}

fn decode_value_rec(mut bytes: &[u8], dict: &VariantDictionary<'_>, depth: usize) -> Result<Value> {
    ensure!(depth <= MAX_DEPTH, invalid_variant());
    let [tag] = read_word(&mut bytes)?;
    let kind = tag & 0x03;
    let header = tag >> 2;
    let val = match kind {
        0 => decode_primitive(header, &mut bytes)?,
        1 => Value::String(read_utf8(take(&mut bytes, usize::from(header))?)?.to_owned()),
        2 | 3 => {
            let is_object = kind == 2;
            let offset_width = usize::from(header & 0x03) + 1;
            let large_bit = if is_object { 0x10 } else { 0x04 };
            let count = read_uint(take(
                &mut bytes,
                if header & large_bit != 0 { 4 } else { 1 },
            )?);
            let id_width = usize::from((header >> 2) & 0x03) + 1;
            let ids = if is_object {
                take(
                    &mut bytes,
                    count.checked_mul(id_width).ok_or_raise(invalid_variant)?,
                )?
            } else {
                &[]
            };
            let offsets_len = count
                .checked_add(1)
                .and_then(|n| n.checked_mul(offset_width))
                .ok_or_raise(invalid_variant)?;
            let offsets = take(&mut bytes, offsets_len)?;
            let end = read_uint(&offsets[offsets.len() - offset_width..]);
            let payload = take(&mut bytes, end)?;
            if is_object {
                let mut fields = Vec::with_capacity(count);
                let mut prev: Option<&str> = None;
                for (id_chunk, off_chunk) in ids
                    .chunks_exact(id_width)
                    .zip(offsets.chunks_exact(offset_width))
                {
                    let name = dict.key(read_uint(id_chunk))?;
                    ensure!(prev.is_none_or(|p| p < name), invalid_variant());
                    prev = Some(name);
                    fields.push((read_uint(off_chunk), name));
                }
                fields.sort_unstable_by_key(|(offset, _)| *offset);
                ensure!(fields.first().map_or(end, |f| f.0) == 0, invalid_variant());
                let mut map = Map::with_capacity(count);
                for (idx, &(start, key)) in fields.iter().enumerate() {
                    let stop = fields.get(idx + 1).map_or(end, |f| f.0);
                    let child = payload.get(start..stop).ok_or_raise(invalid_variant)?;
                    map.insert(key.to_owned(), decode_value_rec(child, dict, depth + 1)?);
                }
                Value::Object(map)
            } else {
                ensure!(read_uint(&offsets[..offset_width]) == 0, invalid_variant());
                let mut arr = Vec::with_capacity(count);
                for idx in 0..count {
                    let pair = &offsets[idx * offset_width..(idx + 2) * offset_width];
                    let start = read_uint(&pair[..offset_width]);
                    let stop = read_uint(&pair[offset_width..]);
                    let child = payload.get(start..stop).ok_or_raise(invalid_variant)?;
                    arr.push(decode_value_rec(child, dict, depth + 1)?);
                }
                Value::Array(arr)
            }
        }
        _ => unreachable!(),
    };
    ensure!(bytes.is_empty(), invalid_variant());
    Ok(val)
}

fn decode_primitive(prim: u8, bytes: &mut &[u8]) -> Result<Value> {
    Ok(match prim {
        0 => Value::Null,
        1 => Value::Bool(true),
        2 => Value::Bool(false),
        3 => Value::Number(Number::from(i8::from_le_bytes(read_word(bytes)?))),
        4 => Value::Number(Number::from(i16::from_le_bytes(read_word(bytes)?))),
        5 => Value::Number(Number::from(i32::from_le_bytes(read_word(bytes)?))),
        6 => Value::Number(Number::from(i64::from_le_bytes(read_word(bytes)?))),
        7 => {
            let f = f64::from_le_bytes(read_word(bytes)?);
            Value::Number(Number::from_f64(f).ok_or_raise(invalid_variant)?)
        }
        8..=10 => {
            let [scale] = read_word(bytes)?;
            ensure!(scale <= 38, invalid_variant());
            let n = match prim {
                8 => i128::from(i32::from_le_bytes(read_word(bytes)?)),
                9 => i128::from(i64::from_le_bytes(read_word(bytes)?)),
                _ => i128::from_le_bytes(read_word(bytes)?),
            };
            if scale == 0 {
                if let Ok(i) = i64::try_from(n) {
                    Value::Number(Number::from(i))
                } else if let Ok(u) = u64::try_from(n) {
                    Value::Number(Number::from(u))
                } else {
                    Value::String(format_scaled_decimal(n, 0))
                }
            } else {
                Value::String(format_scaled_decimal(n, scale))
            }
        }
        11 => Value::Number(Number::from(i32::from_le_bytes(read_word(bytes)?))),
        12 | 13 | 17 | 18 | 19 => {
            Value::Number(Number::from(i64::from_le_bytes(read_word(bytes)?)))
        }
        14 => {
            let f = f32::from_le_bytes(read_word(bytes)?);
            Value::Number(Number::from_f64(f64::from(f)).ok_or_raise(invalid_variant)?)
        }
        15 => {
            let len = read_uint(take(bytes, 4)?);
            Value::String(hex::encode(take(bytes, len)?))
        }
        16 => {
            let len = read_uint(take(bytes, 4)?);
            Value::String(read_utf8(take(bytes, len)?)?.to_owned())
        }
        20 => {
            let raw = read_word::<16>(bytes)?;
            Value::String(uuid::Uuid::from_bytes(raw).hyphenated().to_string())
        }
        _ => bail!(invalid_variant()),
    })
}

/// Decode unshredded Parquet Variant v1 `(metadata, value)` binary blobs into a
/// `serde_json::Value`.
pub fn decode_to_json_value(metadata: &[u8], value: &[u8]) -> Result<Value> {
    let dict = VariantDictionary::parse(metadata)?;
    decode_value_rec(value, &dict, 0)
}

/// Decode unshredded Parquet Variant v1 `(metadata, value)` binary blobs into canonical JSON text.
pub fn decode_to_json_string(metadata: &[u8], value: &[u8]) -> Result<String> {
    let val = decode_to_json_value(metadata, value)?;
    serde_json::to_string(&val).or_raise(invalid_variant)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn round_trips_all_json_variant_types_and_boundaries() -> Result<()> {
        let long_str = "x".repeat(100);
        let big_array: Vec<Value> = (0..300).map(|i| json!(i)).collect();
        let mut big_obj = Map::new();
        for i in 0..300 {
            big_obj.insert(format!("k_{i:03}"), json!(i));
        }
        let cases = vec![
            json!(null),
            json!(true),
            json!(false),
            json!(0),
            json!(-128),
            json!(127),
            json!(-32768),
            json!(32767),
            json!(i32::MIN),
            json!(i32::MAX),
            json!(i64::MIN),
            json!(i64::MAX),
            json!(u64::MAX),
            json!(3.25),
            json!(""),
            json!("short"),
            json!(long_str),
            json!([]),
            json!({}),
            json!({"z": 1, "a": [true, null, {"nested": "value"}]}),
            Value::Array(big_array),
            Value::Object(big_obj),
        ];
        for expected in cases {
            let (meta, val) = encode_json_value(&expected)?;
            let decoded = decode_to_json_value(&meta, &val)?;
            assert_eq!(decoded, expected);
        }
        Ok(())
    }

    #[test]
    fn rejects_corrupt_variant_binaries() {
        assert!(decode_to_json_value(&[], &[0x00]).is_err());
        assert!(decode_to_json_value(&[0x02, 0x00, 0x00], &[0x00]).is_err());
        assert!(decode_to_json_value(EMPTY_VARIANT_METADATA, &[]).is_err());
        assert!(decode_to_json_value(EMPTY_VARIANT_METADATA, &[0x00, 0x00]).is_err());
        assert!(encode_json_str("{not valid json").is_err());
    }
}
