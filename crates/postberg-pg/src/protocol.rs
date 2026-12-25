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

//! pgoutput protocol version 2. Streamed messages carry an extra subtransaction XID.
use std::collections::BTreeMap;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use serde::Deserialize;
use serde::Serialize;

use crate::PgError;
use crate::PgValue;
use crate::Result;

fn is_zero_i16(v: &i16) -> bool {
    *v == 0
}

/// Bit-exact wrapper around [`PgValue`] for persisted column initial defaults
/// so [`Column`] and [`Relation`] retain [`Eq`] even for floating-point defaults.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ColumnDefault(pub PgValue);

impl PartialEq for ColumnDefault {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (PgValue::F32(a), PgValue::F32(b)) => a.to_bits() == b.to_bits(),
            (PgValue::F64(a), PgValue::F64(b)) => a.to_bits() == b.to_bits(),
            (a, b) => a == b,
        }
    }
}

impl Eq for ColumnDefault {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub oid: u32,
    pub typmod: i32,
    pub key: bool,
    pub id: i32,
    #[serde(default, skip_serializing_if = "is_zero_i16")]
    pub attnum: i16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_default: Option<ColumnDefault>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    pub identity: u8,
    pub columns: Vec<Column>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attnum_field_ids: BTreeMap<i16, i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relfilenode: Option<u32>,
    /// Authoritative PostgreSQL primary-key column order (`pg_index.indkey[0:indnkeyatts-1]`).
    /// Empty only on raw wire descriptors or legacy checkpoints before PK ordering was recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pk_attnums: Vec<i16>,
}

impl Relation {
    /// Return primary-key indices into [`Self::columns`] in authoritative PostgreSQL
    /// primary-key index order (`pk_attnums` when populated, else `key == true` column order).
    /// Fails closed if `pk_attnums` is malformed or disagrees with `Column::key`.
    pub fn pk_column_indices(&self) -> Result<Vec<usize>> {
        if self.pk_attnums.is_empty() {
            let indices: Vec<usize> = self
                .columns
                .iter()
                .enumerate()
                .filter_map(|(i, c)| c.key.then_some(i))
                .collect();
            ensure!(!indices.is_empty(), PgError::new("primary key required"));
            return Ok(indices);
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut indices = Vec::with_capacity(self.pk_attnums.len());
        for &att in &self.pk_attnums {
            ensure!(
                att > 0 && seen.insert(att),
                PgError::new(format!("invalid or duplicate PK attnum {att}"))
            );
            let idx = self
                .columns
                .iter()
                .position(|c| c.attnum == att && c.key)
                .ok_or_raise(|| {
                    PgError::new(format!("PK attnum {att} missing or not marked key"))
                })?;
            indices.push(idx);
        }
        let key_count = self.columns.iter().filter(|c| c.key).count();
        ensure!(
            indices.len() == key_count,
            PgError::new("pk_attnums disagrees with key columns")
        );
        Ok(indices)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Datum {
    Null,
    Unchanged,
    Text(String),
    Binary(Vec<u8>),
}
pub type Tuple = Vec<Datum>;
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    pub xid: Option<u32>,
    pub event: Event,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Relation(Relation),
    Begin {
        final_lsn: u64,
        time: i64,
        xid: u32,
    },
    Commit {
        lsn: u64,
        end: u64,
        time: i64,
    },
    Insert {
        rel: u32,
        new: Tuple,
    },
    Update {
        rel: u32,
        old: Option<Tuple>,
        key_only: bool,
        new: Tuple,
    },
    Delete {
        rel: u32,
        old: Tuple,
        key_only: bool,
    },
    Truncate {
        cascade: bool,
        restart_identity: bool,
        relations: Vec<u32>,
    },
    StreamStart {
        xid: u32,
        first: bool,
    },
    StreamStop,
    StreamCommit {
        xid: u32,
        lsn: u64,
        end: u64,
        time: i64,
    },
    StreamAbort {
        xid: u32,
        subxid: u32,
    },
    Message {
        transactional: bool,
        lsn: u64,
        prefix: String,
        data: Vec<u8>,
    },
    Origin {
        lsn: u64,
        name: String,
    },
    Type {
        oid: u32,
        namespace: String,
        name: String,
    },
}
pub(crate) struct Reader<'a>(pub &'a [u8]);
impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (part, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_raise(|| PgError::new("short PostgreSQL frame"))?;
        self.0 = rest;
        Ok(part)
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn short(&mut self) -> Result<u16> {
        let bytes =
            <[u8; 2]>::try_from(self.take(2)?).or_raise(|| PgError::new("short u16 field"))?;
        Ok(u16::from_be_bytes(bytes))
    }
    pub fn int(&mut self) -> Result<u32> {
        let bytes =
            <[u8; 4]>::try_from(self.take(4)?).or_raise(|| PgError::new("short u32 field"))?;
        Ok(u32::from_be_bytes(bytes))
    }
    pub fn long(&mut self) -> Result<u64> {
        let bytes =
            <[u8; 8]>::try_from(self.take(8)?).or_raise(|| PgError::new("short u64 field"))?;
        Ok(u64::from_be_bytes(bytes))
    }
    fn string(&mut self) -> Result<String> {
        let n = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or_raise(|| PgError::new("unterminated string"))?;
        Ok(std::str::from_utf8(&self.take(n + 1)?[..n])
            .or_raise(|| PgError::new("invalid UTF-8 in pgoutput string"))?
            .into())
    }
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.int()?;
        self.take(n as usize)
    }
    fn tuple(&mut self) -> Result<Tuple> {
        (0..self.short()?)
            .map(|_| {
                Ok(match self.byte()? {
                    b'n' => Datum::Null,
                    b'u' => Datum::Unchanged,
                    b't' => Datum::Text(
                        std::str::from_utf8(self.bytes()?)
                            .or_raise(|| PgError::new("invalid UTF-8 in tuple text datum"))?
                            .into(),
                    ),
                    b'b' => Datum::Binary(self.bytes()?.into()),
                    t => bail!(PgError::new(format!("bad tuple tag {t}"))),
                })
            })
            .collect()
    }
}
pub fn decode(bytes: &[u8], streaming: bool) -> Result<Frame> {
    let mut r = Reader(bytes);
    let tag = r.byte()?;
    let xid = if streaming && b"RYIUDTM".contains(&tag) {
        Some(r.int()?)
    } else {
        None
    };
    let event = match tag {
        b'R' => {
            let mut rel = Relation {
                id: r.int()?,
                namespace: r.string()?,
                name: r.string()?,
                identity: r.byte()?,
                columns: vec![],
                attnum_field_ids: BTreeMap::new(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            };
            for i in 0..r.short()? {
                rel.columns.push(Column {
                    key: r.byte()? & 1 != 0,
                    name: r.string()?,
                    oid: r.int()?,
                    typmod: r.int()? as i32,
                    id: i as i32 + 1,
                    attnum: 0,
                    initial_default: None,
                });
            }
            Event::Relation(rel)
        }
        b'B' => Event::Begin {
            final_lsn: r.long()?,
            time: r.long()? as i64,
            xid: r.int()?,
        },
        b'C' | b'c' => {
            let xid = if tag == b'c' { Some(r.int()?) } else { None };
            ensure!(r.byte()? == 0, PgError::new("unknown commit flags"));
            let (lsn, end, time) = (r.long()?, r.long()?, r.long()? as i64);
            if let Some(xid) = xid {
                Event::StreamCommit {
                    xid,
                    lsn,
                    end,
                    time,
                }
            } else {
                Event::Commit { lsn, end, time }
            }
        }
        b'I' => {
            let rel = r.int()?;
            ensure!(r.byte()? == b'N', PgError::new("missing new tuple"));
            Event::Insert {
                rel,
                new: r.tuple()?,
            }
        }
        b'U' => {
            let rel = r.int()?;
            let mut kind = r.byte()?;
            let key_only = kind == b'K';
            let old = if matches!(kind, b'K' | b'O') {
                let t = r.tuple()?;
                kind = r.byte()?;
                Some(t)
            } else {
                None
            };
            ensure!(kind == b'N', PgError::new("missing new tuple"));
            Event::Update {
                rel,
                old,
                key_only,
                new: r.tuple()?,
            }
        }
        b'D' => {
            let rel = r.int()?;
            let k = r.byte()?;
            ensure!(matches!(k, b'K' | b'O'), PgError::new("missing old tuple"));
            Event::Delete {
                rel,
                old: r.tuple()?,
                key_only: k == b'K',
            }
        }
        b'T' => {
            let n = r.int()?;
            let f = r.byte()?;
            ensure!(
                n as usize <= r.0.len() / 4,
                PgError::new("invalid truncate length")
            );
            Event::Truncate {
                cascade: f & 1 != 0,
                restart_identity: f & 2 != 0,
                relations: (0..n).map(|_| r.int()).collect::<Result<_>>()?,
            }
        }
        b'S' => Event::StreamStart {
            xid: r.int()?,
            first: r.byte()? != 0,
        },
        b'E' => Event::StreamStop,
        b'A' => Event::StreamAbort {
            xid: r.int()?,
            subxid: r.int()?,
        },
        b'M' => Event::Message {
            transactional: r.byte()? & 1 != 0,
            lsn: r.long()?,
            prefix: r.string()?,
            data: r.bytes()?.into(),
        },
        b'O' => Event::Origin {
            lsn: r.long()?,
            name: r.string()?,
        },
        b'Y' => Event::Type {
            oid: r.int()?,
            namespace: r.string()?,
            name: r.string()?,
        },
        _ => bail!(PgError::new(format!("unsupported pgoutput tag {tag}"))),
    };
    ensure!(
        r.0.is_empty(),
        PgError::new("trailing bytes in pgoutput frame")
    );
    Ok(Frame { xid, event })
}
