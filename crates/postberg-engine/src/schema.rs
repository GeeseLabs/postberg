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

use exn::ensure;
use postberg_iceberg::State;
use postberg_pg::Column;
use postberg_pg::Relation;
use serde_json::json;

use crate::EngineError;
use crate::Result;
use crate::error::failure;
use crate::error::from_exn;

fn safe(a: &Column, b: &Column) -> Result<bool> {
    if a.oid == 1700 && b.oid == 1700 {
        return Ok(a.typmod == b.typmod
            || (a.typmod >= 4 && b.typmod >= a.typmod && (a.typmod & 2047) == (b.typmod & 2047)));
    }
    Ok(
        a.data_type().map_err(from_exn)? == b.data_type().map_err(from_exn)?
            || matches!((a.oid, b.oid), (21, 23 | 20) | (23, 20) | (700, 701)),
    )
}
pub(crate) fn evolve(s: &mut State, mut rel: Relation) -> Result<Relation> {
    if !s.relation.is_null() {
        let old: Relation = serde_json::from_value(s.relation.clone()).map_err(failure)?;
        ensure!(
            old.id == rel.id && old.name == rel.name && old.namespace == rel.namespace,
            EngineError::new("source table changed")
        );
        // REPLICA IDENTITY FULL marks every column, not just the primary key.
        if rel.identity == b'f' {
            for c in &mut rel.columns {
                c.key = old.columns.iter().any(|o| o.key && o.name == c.name)
            }
        }
        let keys = |r: &Relation| {
            r.columns
                .iter()
                .filter(|c| c.key)
                .map(|c| (c.name.clone(), c.oid))
                .collect::<Vec<_>>()
        };
        ensure!(
            keys(&old) == keys(&rel),
            EngineError::new("primary key change requires resnapshot")
        );
        for c in &mut rel.columns {
            if let Some(o) = old.columns.iter().find(|o| o.name == c.name) {
                ensure!(
                    safe(o, c)?,
                    EngineError::new(format!("incompatible type change for {}", c.name))
                );
                c.id = o.id;
            } else {
                s.last_column += 1;
                c.id = s.last_column
            }
        }
        if rel == old {
            return Ok(old);
        }
        s.epoch += 1;
    } else {
        for c in &mut rel.columns {
            s.last_column += 1;
            c.id = s.last_column
        }
    }
    ensure!(
        rel.columns.iter().any(|c| c.key),
        EngineError::new("primary key required")
    );
    let mut fields = vec![];
    let mut keys = vec![];
    for c in &rel.columns {
        ensure!(
            !matches!(
                c.name.as_str(),
                "_row_id"
                    | "_last_updated_sequence_number"
                    | "_file"
                    | "_pos"
                    | "_deleted"
                    | "_partition"
                    | "_spec_id"
            ),
            EngineError::new(format!("reserved Iceberg column {}", c.name))
        );
        if c.key {
            ensure!(
                matches!(c.oid, 20 | 21 | 23 | 25 | 1043 | 2950),
                EngineError::new(format!("unsupported PK type {}", c.oid))
            );
            keys.push(c.id)
        }
        fields.push(json!({"name":c.name,"id":c.id,"required":c.key,"type":c.iceberg_type().map_err(from_exn)?}));
    }
    s.schema =
        json!({"type":"struct","schema-id":s.epoch,"fields":fields,"identifier-field-ids":keys});
    s.relation = serde_json::to_value(&rel).map_err(failure)?;
    Ok(rel)
}
