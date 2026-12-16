// Copyright 2026 Postberg Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use arrow_array::*;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::civil::DateTime;
use jiff::fmt::temporal::Pieces;
use jiff::tz::Offset;
use uuid::Uuid;

use super::Column;
use super::Datum;
use super::PgError;
use super::Reader;
use super::Relation;
use super::Result;
use super::Tuple;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum PgValue {
    Null,
    Unchanged,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(#[serde(with = "float32")] f32),
    F64(#[serde(with = "float64")] f64),
    Decimal(i128),
    Text(String),
    Bytes(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    Uuid([u8; 16]),
}
// JSON scratch records must preserve infinities, NaN payloads and -0.
macro_rules! float_bits {
    ($module:ident,$float:ty,$bits:ty) => {
        mod $module {
            use serde::Deserialize;
            use serde::Serialize;
            pub fn serialize<S: serde::Serializer>(
                value: &$float,
                s: S,
            ) -> Result<S::Ok, S::Error> {
                value.to_bits().serialize(s)
            }
            pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<$float, D::Error> {
                Ok(<$float>::from_bits(<$bits>::deserialize(d)?))
            }
        }
    };
}
float_bits!(float32, f32, u32);
float_bits!(float64, f64, u64);
pub type PgTuple = Vec<PgValue>;
use PgValue as V;

const UNIX_EPOCH_DATE: Date = Date::constant(1970, 1, 1);

fn parse_pg_date(t: &str) -> Result<i32> {
    let pieces = Pieces::parse(t)
        .or_raise(|| PgError::new(format!("invalid PostgreSQL DATE text '{t}'")))?;
    ensure!(
        pieces.time().is_none()
            && pieces.offset().is_none()
            && pieces.time_zone_annotation().is_none(),
        PgError::new(format!("invalid PostgreSQL DATE text '{t}'"))
    );
    let days = pieces
        .date()
        .since(UNIX_EPOCH_DATE)
        .or_raise(|| PgError::new(format!("PostgreSQL DATE out of range '{t}'")))?
        .get_days();
    Ok(days)
}

fn parse_pg_timestamp(t: &str) -> Result<i64> {
    let pieces = Pieces::parse(t)
        .or_raise(|| PgError::new(format!("invalid PostgreSQL TIMESTAMP text '{t}'")))?;
    ensure!(
        pieces.offset().is_none() && pieces.time_zone_annotation().is_none(),
        PgError::new(format!(
            "unexpected timezone offset on PostgreSQL TIMESTAMP text '{t}'"
        ))
    );
    let time = pieces
        .time()
        .ok_or_raise(|| PgError::new(format!("missing time in PostgreSQL TIMESTAMP text '{t}'")))?;
    let dt = DateTime::from_parts(pieces.date(), time);
    let ts = Offset::UTC
        .to_timestamp(dt)
        .or_raise(|| PgError::new(format!("PostgreSQL TIMESTAMP out of range '{t}'")))?;
    Ok(ts.as_microsecond())
}

fn parse_pg_timestamptz(t: &str) -> Result<i64> {
    let ts = t
        .parse::<Timestamp>()
        .or_raise(|| PgError::new(format!("invalid PostgreSQL TIMESTAMPTZ text '{t}'")))?;
    Ok(ts.as_microsecond())
}

fn decimal_spec(typmod: i32) -> Result<(u8, i8)> {
    if typmod < 4 {
        return Ok((38, 10));
    }
    let p = (typmod - 4) >> 16;
    let s = (((typmod - 4) & 2047) ^ 1024) - 1024;
    ensure!(
        p <= 38 && (0..=p).contains(&s),
        PgError::new(format!("unsupported decimal({p},{s})"))
    );
    Ok((p as u8, s as i8))
}
fn decimal(text: &str, scale: i8) -> Result<i128> {
    let (whole, fraction) = text
        .trim_start_matches(['+', '-'])
        .split_once('.')
        .unwrap_or((text.trim_start_matches(['+', '-']), ""));
    let fraction = fraction.trim_end_matches('0');
    ensure!(
        fraction.len() <= scale as usize,
        PgError::new("decimal scale loss")
    );
    let n = format!("{whole}{fraction}")
        .parse::<i128>()
        .or_raise(|| PgError::new(format!("invalid decimal '{text}'")))?
        .checked_mul(10i128.pow(scale as u32 - fraction.len() as u32))
        .ok_or_raise(|| PgError::new("decimal overflow"))?;
    Ok(if text.starts_with('-') { -n } else { n })
}
fn numeric(b: &[u8], scale: i8) -> Result<i128> {
    let mut r = Reader(b);
    let count = r.short()? as i32;
    let weight = r.short()? as i16 as i32;
    let sign = r.short()?;
    r.short()?;
    ensure!(
        matches!(sign, 0 | 0x4000) && r.0.len() == count as usize * 2,
        PgError::new("invalid or non-finite numeric")
    );
    let mut n = 0i128;
    for i in 0..count {
        let d = r.short()? as i128;
        ensure!(d < 10000, PgError::new("invalid numeric digit"));
        if d == 0 {
            continue;
        }
        let exponent = 4 * (weight - i) + scale as i32;
        let factor = 10i128
            .checked_pow(exponent.unsigned_abs())
            .ok_or_raise(|| PgError::new("decimal out of range"))?;
        let part = if exponent < 0 {
            ensure!(d % factor == 0, PgError::new("decimal scale loss"));
            d / factor
        } else {
            d.checked_mul(factor)
                .ok_or_raise(|| PgError::new("decimal overflow"))?
        };
        n = n
            .checked_add(part)
            .ok_or_raise(|| PgError::new("decimal overflow"))?;
    }
    Ok(if sign == 0 { n } else { -n })
}
impl Column {
    pub fn data_type(&self) -> Result<DataType> {
        Ok(match self.oid {
            16 => DataType::Boolean,
            21 => DataType::Int16,
            23 => DataType::Int32,
            20 => DataType::Int64,
            700 => DataType::Float32,
            701 => DataType::Float64,
            1700 => {
                let (p, s) = decimal_spec(self.typmod)?;
                DataType::Decimal128(p, s)
            }
            17 => DataType::Binary,
            1082 => DataType::Date32,
            1114 | 1184 => DataType::Timestamp(
                TimeUnit::Microsecond,
                (self.oid == 1184).then(|| "UTC".into()),
            ),
            2950 => DataType::FixedSizeBinary(16),
            25 | 1042 | 1043 | 114 | 3802 => DataType::Utf8,
            oid => bail!(PgError::new(format!(
                "unsupported PostgreSQL type OID {oid} for {}",
                self.name
            ))),
        })
    }
    pub fn iceberg_type(&self) -> Result<String> {
        Ok(match self.data_type()? {
            DataType::Boolean => "boolean",
            DataType::Int16 | DataType::Int32 => "int",
            DataType::Int64 => "long",
            DataType::Float32 => "float",
            DataType::Float64 => "double",
            DataType::Binary => "binary",
            DataType::Date32 => "date",
            DataType::Timestamp(_, Some(_)) => "timestamptz",
            DataType::Timestamp(_, None) => "timestamp",
            DataType::Decimal128(p, s) => return Ok(format!("decimal({p}, {s})")),
            DataType::FixedSizeBinary(_) => "fixed[16]",
            _ => "string",
        }
        .into())
    }
    pub fn value(&self, d: &Datum) -> Result<V> {
        const UNIX_TO_PG: i64 = 946684800000000;
        Ok(match d {
            Datum::Null => V::Null,
            Datum::Unchanged => V::Unchanged,
            Datum::Text(t) => match self.oid {
                16 => V::Bool(match t.as_str() {
                    "t" | "true" => true,
                    "f" | "false" => false,
                    _ => bail!(PgError::new("invalid bool")),
                }),
                21 => V::I16(t.parse::<i16>().or_raise(|| PgError::new("invalid int2"))?),
                23 => V::I32(t.parse::<i32>().or_raise(|| PgError::new("invalid int4"))?),
                20 => V::I64(t.parse::<i64>().or_raise(|| PgError::new("invalid int8"))?),
                700 => V::F32(
                    t.parse::<f32>()
                        .or_raise(|| PgError::new("invalid float4"))?,
                ),
                701 => V::F64(
                    t.parse::<f64>()
                        .or_raise(|| PgError::new("invalid float8"))?,
                ),
                1700 => V::Decimal(decimal(t, decimal_spec(self.typmod)?.1)?),
                17 => V::Bytes(
                    hex::decode(
                        t.strip_prefix("\\x")
                            .ok_or_raise(|| PgError::new("expected hex bytea"))?,
                    )
                    .or_raise(|| PgError::new("invalid hex bytea"))?,
                ),
                1082 => V::Date(parse_pg_date(t)?),
                1114 => V::Timestamp(parse_pg_timestamp(t)?),
                1184 => V::Timestamp(parse_pg_timestamptz(t)?),
                2950 => V::Uuid(
                    Uuid::parse_str(t)
                        .or_raise(|| PgError::new("invalid uuid"))?
                        .into_bytes(),
                ),
                25 | 1042 | 1043 | 114 | 3802 => V::Text(t.clone()),
                oid => bail!(PgError::new(format!("unsupported OID {oid}"))),
            },
            Datum::Binary(bytes) => {
                let b = bytes.as_slice();
                match self.oid {
                    16 => V::Bool(match b {
                        [1] => true,
                        [0] => false,
                        _ => bail!(PgError::new("invalid bool")),
                    }),
                    21 => V::I16(i16::from_be_bytes(
                        <[u8; 2]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary int2 length"))?,
                    )),
                    23 => V::I32(i32::from_be_bytes(
                        <[u8; 4]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary int4 length"))?,
                    )),
                    20 => V::I64(i64::from_be_bytes(
                        <[u8; 8]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary int8 length"))?,
                    )),
                    700 => V::F32(f32::from_be_bytes(
                        <[u8; 4]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary float4 length"))?,
                    )),
                    701 => V::F64(f64::from_be_bytes(
                        <[u8; 8]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary float8 length"))?,
                    )),
                    1700 => V::Decimal(numeric(b, decimal_spec(self.typmod)?.1)?),
                    17 => V::Bytes(bytes.clone()),
                    1082 => V::Date(
                        i32::from_be_bytes(
                            <[u8; 4]>::try_from(b)
                                .or_raise(|| PgError::new("invalid binary date length"))?,
                        )
                        .checked_add(10957)
                        .ok_or_raise(|| PgError::new("date overflow"))?,
                    ),
                    1114 | 1184 => V::Timestamp(
                        i64::from_be_bytes(
                            <[u8; 8]>::try_from(b)
                                .or_raise(|| PgError::new("invalid binary timestamp length"))?,
                        )
                        .checked_add(UNIX_TO_PG)
                        .ok_or_raise(|| PgError::new("timestamp overflow"))?,
                    ),
                    2950 => V::Uuid(
                        <[u8; 16]>::try_from(b)
                            .or_raise(|| PgError::new("invalid binary uuid length"))?,
                    ),
                    3802 => V::Text(
                        std::str::from_utf8(
                            b.strip_prefix(&[1])
                                .ok_or_raise(|| PgError::new("JSONB version"))?,
                        )
                        .or_raise(|| PgError::new("invalid UTF-8 in binary jsonb"))?
                        .into(),
                    ),
                    25 | 1042 | 1043 | 114 => V::Text(
                        std::str::from_utf8(b)
                            .or_raise(|| PgError::new("invalid UTF-8 in binary text"))?
                            .into(),
                    ),
                    oid => bail!(PgError::new(format!("unsupported OID {oid}"))),
                }
            }
        })
    }
}
impl Relation {
    pub fn values(&self, t: &Tuple) -> Result<PgTuple> {
        ensure!(
            t.len() == self.columns.len(),
            PgError::new("tuple width mismatch")
        );
        self.columns
            .iter()
            .zip(t)
            .map(|(c, d)| c.value(d).or_raise(|| PgError::new(c.name.clone())))
            .collect()
    }
    pub fn batch(&self, rows: &[PgTuple]) -> Result<RecordBatch> {
        ensure!(
            rows.iter().all(|r| r.len() == self.columns.len()),
            PgError::new("row width mismatch")
        );
        let mut fields = vec![];
        let mut arrays: Vec<ArrayRef> = vec![];
        for (i, c) in self.columns.iter().enumerate() {
            let dt = c.data_type()?;
            fields.push(Field::new(&c.name, dt.clone(), !c.key).with_metadata(
                std::collections::HashMap::from([(
                    "PARQUET:field_id".to_string(),
                    c.id.to_string(),
                )]),
            ));
            macro_rules! vals {
                ($tag:ident) => {
                    rows.iter()
                        .map(|r| match &r[i] {
                            V::Null => Ok(None),
                            V::$tag(x) => Ok(Some(x.clone())),
                            _ => bail!(PgError::new(format!(
                                "wrong type or unresolved TOAST for {}",
                                c.name
                            ))),
                        })
                        .collect::<Result<Vec<_>>>()?
                };
            }
            arrays.push(match dt {
                DataType::Boolean => Arc::new(BooleanArray::from(vals!(Bool))),
                DataType::Int16 => Arc::new(Int16Array::from(vals!(I16))),
                DataType::Int32 => Arc::new(Int32Array::from(vals!(I32))),
                DataType::Int64 => Arc::new(Int64Array::from(vals!(I64))),
                DataType::Float32 => Arc::new(Float32Array::from(vals!(F32))),
                DataType::Float64 => Arc::new(Float64Array::from(vals!(F64))),
                DataType::Decimal128(p, s) => {
                    let a = Decimal128Array::from(vals!(Decimal))
                        .with_precision_and_scale(p, s)
                        .or_raise(|| PgError::new(format!("invalid decimal({p},{s}) array")))?;
                    a.validate_decimal_precision(p)
                        .or_raise(|| PgError::new(format!("decimal precision({p}) overflow")))?;
                    Arc::new(a)
                }
                DataType::Utf8 => Arc::new(StringArray::from(vals!(Text))),
                DataType::Binary => Arc::new(BinaryArray::from_iter(vals!(Bytes))),
                DataType::Date32 => Arc::new(Date32Array::from(vals!(Date))),
                DataType::Timestamp(_, tz) => Arc::new(
                    TimestampMicrosecondArray::from(vals!(Timestamp)).with_timezone_opt(tz),
                ),
                DataType::FixedSizeBinary(16) => Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                        vals!(Uuid).into_iter(),
                        16,
                    )
                    .or_raise(|| PgError::new("failed to build UUID Arrow array"))?,
                ),
                _ => bail!(PgError::new("unsupported Arrow type")),
            });
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .or_raise(|| PgError::new("failed to construct Arrow RecordBatch"))
    }
    /// Project historical Parquet schemas by field ID, even after a drop and re-add.
    pub fn row(&self, b: &RecordBatch, n: usize) -> Result<PgTuple> {
        ensure!(n < b.num_rows(), PgError::new("row out of range"));
        let schema = b.schema();
        self.columns
            .iter()
            .map(|c| {
                let id = c.id.to_string();
                let Some(i) = schema
                    .fields
                    .iter()
                    .position(|f| f.metadata().get("PARQUET:field_id") == Some(&id))
                else {
                    ensure!(!c.key, PgError::new("missing PK column"));
                    return Ok(V::Null);
                };
                let a = b.column(i);
                if a.is_null(n) {
                    return Ok(V::Null);
                }
                macro_rules! get {
                    ($ty:ty) => {
                        a.as_any()
                            .downcast_ref::<$ty>()
                            .ok_or_raise(|| PgError::new("column type mismatch"))?
                            .value(n)
                    };
                }
                Ok(match a.data_type() {
                    DataType::Boolean => V::Bool(get!(BooleanArray)),
                    DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                        let v = match a.data_type() {
                            DataType::Int16 => get!(Int16Array) as i64,
                            DataType::Int32 => get!(Int32Array) as i64,
                            _ => get!(Int64Array),
                        };
                        match c.oid {
                            21 => V::I16(
                                i16::try_from(v)
                                    .or_raise(|| PgError::new("int16 narrowing overflow"))?,
                            ),
                            23 => V::I32(
                                i32::try_from(v)
                                    .or_raise(|| PgError::new("int32 narrowing overflow"))?,
                            ),
                            _ => V::I64(v),
                        }
                    }
                    DataType::Float32 if c.oid == 701 => V::F64(get!(Float32Array) as f64),
                    DataType::Float32 => V::F32(get!(Float32Array)),
                    DataType::Float64 => V::F64(get!(Float64Array)),
                    DataType::Decimal128(..) => V::Decimal(get!(Decimal128Array)),
                    DataType::Utf8 => V::Text(get!(StringArray).into()),
                    DataType::Binary => V::Bytes(get!(BinaryArray).into()),
                    DataType::Date32 => V::Date(get!(Date32Array)),
                    DataType::Timestamp(..) => V::Timestamp(get!(TimestampMicrosecondArray)),
                    DataType::FixedSizeBinary(16) => V::Uuid(
                        <[u8; 16]>::try_from(get!(FixedSizeBinaryArray))
                            .or_raise(|| PgError::new("invalid stored uuid length"))?,
                    ),
                    other => bail!(PgError::new(format!("unsupported stored type {other}"))),
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(oid: u32) -> Column {
        Column {
            name: format!("c_{oid}"),
            oid,
            typmod: -1,
            key: false,
            id: 1,
        }
    }

    #[test]
    fn pg_date_text_parsing_with_jiff() -> Result<()> {
        let c = col(1082);
        assert_eq!(c.value(&Datum::Text("1970-01-01".into()))?, V::Date(0));
        assert_eq!(c.value(&Datum::Text("1969-12-31".into()))?, V::Date(-1));
        assert_eq!(c.value(&Datum::Text("2000-01-01".into()))?, V::Date(10_957));
        assert_eq!(c.value(&Datum::Text("2024-02-29".into()))?, V::Date(19_782));
        assert_eq!(
            c.value(&Datum::Text("1900-01-01".into()))?,
            V::Date(-25_567)
        );
        for invalid in [
            "2024-02-30",
            "2024-01-01 00:00:00",
            "2024-01-01T00:00:00Z",
            "not-a-date",
        ] {
            assert!(
                c.value(&Datum::Text(invalid.into())).is_err(),
                "expected DATE parse error for {invalid}"
            );
        }
        Ok(())
    }

    #[test]
    fn pg_timestamp_text_parsing_with_jiff() -> Result<()> {
        let c = col(1114);
        assert_eq!(
            c.value(&Datum::Text("1970-01-01 00:00:00".into()))?,
            V::Timestamp(0)
        );
        assert_eq!(
            c.value(&Datum::Text("2000-01-01 00:00:00".into()))?,
            V::Timestamp(946_684_800_000_000)
        );
        assert_eq!(
            c.value(&Datum::Text("2000-01-01 00:00:00.5".into()))?,
            V::Timestamp(946_684_800_500_000)
        );
        assert_eq!(
            c.value(&Datum::Text("2000-01-01 00:00:00.123456".into()))?,
            V::Timestamp(946_684_800_123_456)
        );
        assert_eq!(
            c.value(&Datum::Text("1969-12-31 23:59:59.500000".into()))?,
            V::Timestamp(-500_000)
        );
        for invalid in [
            "2000-01-01",
            "2000-01-01 00:00:00+00",
            "2000-01-01 00:00:00Z",
            "2000-01-01 25:00:00",
        ] {
            assert!(
                c.value(&Datum::Text(invalid.into())).is_err(),
                "expected TIMESTAMP parse error for {invalid}"
            );
        }
        Ok(())
    }

    #[test]
    fn pg_timestamptz_text_parsing_covers_short_and_full_offsets_with_jiff() -> Result<()> {
        let c = col(1184);
        let pg_epoch_us = 946_684_800_000_000i64;
        for (input, expected) in [
            ("2000-01-01 00:00:00+00", pg_epoch_us),
            ("2000-01-01 01:00:00+01", pg_epoch_us),
            ("1999-12-31 19:00:00-05", pg_epoch_us),
            ("2000-01-01 08:00:00+08:00", pg_epoch_us),
            ("1999-12-31 18:30:00-05:30", pg_epoch_us),
            ("2000-01-01 08:00:00.123456+08:00", pg_epoch_us + 123_456),
            ("1999-12-31 18:30:00.5-05:30", pg_epoch_us + 500_000),
            ("2000-01-01 00:00:00.000001+00", pg_epoch_us + 1),
            ("2000-01-01T00:00:00Z", pg_epoch_us),
            ("2000-01-01 05:30:00+0530", pg_epoch_us),
            ("2000-01-01 00:09:21+00:09:21", pg_epoch_us),
            ("1969-12-31 23:59:59.500000+00", -500_000),
            ("1970-01-01 07:59:59.5+08:00", -500_000),
        ] {
            assert_eq!(
                c.value(&Datum::Text(input.into()))?,
                V::Timestamp(expected),
                "TIMESTAMPTZ parse mismatch for {input}"
            );
        }
        // Missing offset or invalid timestamp must fail and preserve underlying jiff::Error frame.
        let err = c
            .value(&Datum::Text("2000-01-01 00:00:00".into()))
            .unwrap_err();
        assert!(
            err.frame()
                .children()
                .iter()
                .any(|child| child.error().is::<jiff::Error>()),
            "expected underlying jiff::Error frame, got: {err:?}"
        );
        Ok(())
    }
}
