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

use std::collections::BTreeSet;

use exn::bail;
use exn::ensure;
use postberg_iceberg::State;
use postberg_pg::ColumnDefault;
use postberg_pg::PgValue;
use postberg_pg::Relation;
use serde_json::json;

use crate::EngineError;
use crate::Result;
use crate::error::failure;
use crate::error::from_exn;

pub(crate) fn evolve(s: &mut State, mut rel: Relation) -> Result<Relation> {
    if !s.relation.is_null() {
        let old: Relation = serde_json::from_value(s.relation.clone()).map_err(failure)?;
        ensure!(
            old.id == rel.id && old.name == rel.name && old.namespace == rel.namespace,
            EngineError::new("source table changed")
        );
        ensure!(
            matches!(rel.identity, b'd' | b'f'),
            EngineError::new("unsupported replica identity requires resnapshot")
        );
        let mut attnum_field_ids = old.attnum_field_ids.clone();
        for o in &old.columns {
            if o.attnum > 0 {
                attnum_field_ids.entry(o.attnum).or_insert(o.id);
            }
        }
        let mut max_id = s
            .last_column
            .max(attnum_field_ids.values().copied().max().unwrap_or(0))
            .max(old.columns.iter().map(|c| c.id).max().unwrap_or(0));
        let use_attnum = !old.columns.is_empty()
            && old.columns.iter().all(|c| c.attnum > 0)
            && !rel.columns.is_empty()
            && rel.columns.iter().all(|c| c.attnum > 0);
        // REPLICA IDENTITY FULL marks every wire column as key=true when coming
        // from raw pgoutput without catalog resolution. Preserve primary key
        // membership by pg_attnum (or name for legacy attnum=0 relations).
        if rel.identity == b'f'
            && rel.columns.iter().all(|c| c.key)
            && old.columns.iter().any(|o| !o.key)
        {
            for c in &mut rel.columns {
                c.key = if use_attnum {
                    old.columns.iter().any(|o| o.key && o.attnum == c.attnum)
                } else {
                    old.columns.iter().any(|o| o.key && o.name == c.name)
                };
            }
            if rel.pk_attnums.is_empty() && !old.pk_attnums.is_empty() {
                rel.pk_attnums = old.pk_attnums.clone();
            }
        }
        let old_pk_idx = old.pk_column_indices().map_err(from_exn)?;
        let new_pk_idx = rel.pk_column_indices().map_err(from_exn)?;
        if use_attnum {
            let old_keys: Vec<(i16, u32, i32)> = old_pk_idx
                .iter()
                .map(|&i| {
                    let c = &old.columns[i];
                    (c.attnum, c.oid, c.typmod)
                })
                .collect();
            let new_keys: Vec<(i16, u32, i32)> = new_pk_idx
                .iter()
                .map(|&i| {
                    let c = &rel.columns[i];
                    (c.attnum, c.oid, c.typmod)
                })
                .collect();
            ensure!(
                old_keys == new_keys,
                EngineError::new("primary key change requires resnapshot")
            );
        } else {
            let old_keys: Vec<(&str, u32, i32)> = old_pk_idx
                .iter()
                .map(|&i| {
                    let c = &old.columns[i];
                    (c.name.as_str(), c.oid, c.typmod)
                })
                .collect();
            let new_keys: Vec<(&str, u32, i32)> = new_pk_idx
                .iter()
                .map(|&i| {
                    let c = &rel.columns[i];
                    (c.name.as_str(), c.oid, c.typmod)
                })
                .collect();
            ensure!(
                old_keys == new_keys,
                EngineError::new("primary key change requires resnapshot")
            );
        }
        let mut seen_attnums = BTreeSet::new();
        for c in &mut rel.columns {
            if c.attnum > 0 {
                ensure!(
                    seen_attnums.insert(c.attnum),
                    EngineError::new(format!("duplicate pg_attnum {} for {}", c.attnum, c.name))
                );
            }
            if c.initial_default
                .as_ref()
                .is_some_and(|d| d.0 == PgValue::Null)
            {
                c.initial_default = None;
            }
            let matched = if use_attnum {
                old.columns.iter().find(|o| o.attnum == c.attnum)
            } else {
                old.columns.iter().find(|o| o.name == c.name)
            };
            if let Some(o) = matched {
                ensure!(
                    postberg_pg::safe_type_evolution(o.oid, o.typmod, c.oid, c.typmod)
                        .map_err(from_exn)?,
                    EngineError::new(format!(
                        "incompatible type change for column '{}' (OID {} -> {}); resnapshot required",
                        c.name, o.oid, c.oid
                    ))
                );
                c.id = o.id;
                c.initial_default = o
                    .initial_default
                    .as_ref()
                    .map(|d| d.0.widen(o, c).map(ColumnDefault).map_err(from_exn))
                    .transpose()?;
                if c.attnum > 0 {
                    attnum_field_ids.insert(c.attnum, c.id);
                }
            } else {
                if c.attnum > 0 {
                    ensure!(
                        !attnum_field_ids.contains_key(&c.attnum),
                        EngineError::new(format!(
                            "reused dropped pg_attnum {} for column '{}', resnapshot required",
                            c.attnum, c.name
                        ))
                    );
                }
                c.data_type().map_err(from_exn)?;
                if s.version == 2 && c.initial_default.is_some() && !s.files.is_empty() {
                    bail!(EngineError::new(format!(
                        "column '{}' has a non-null default which requires Iceberg format-version 3 or resnapshot",
                        c.name
                    )));
                }
                max_id += 1;
                c.id = max_id;
                if c.attnum > 0 {
                    attnum_field_ids.insert(c.attnum, c.id);
                }
            }
        }
        s.last_column = max_id;
        rel.attnum_field_ids = attnum_field_ids;
        rel.relfilenode = rel.relfilenode.or(old.relfilenode);
        if rel.columns == old.columns && rel.attnum_field_ids == old.attnum_field_ids {
            if rel != old {
                s.relation = serde_json::to_value(&rel).map_err(failure)?;
            }
            return Ok(rel);
        }
        s.epoch += 1;
    } else {
        let mut attnum_field_ids = rel.attnum_field_ids.clone();
        let mut seen_attnums = BTreeSet::new();
        for c in &mut rel.columns {
            if c.attnum > 0 {
                ensure!(
                    seen_attnums.insert(c.attnum),
                    EngineError::new(format!("duplicate pg_attnum {} for {}", c.attnum, c.name))
                );
            }
            if c.initial_default
                .as_ref()
                .is_some_and(|d| d.0 == PgValue::Null)
            {
                c.initial_default = None;
            }
            s.last_column += 1;
            c.id = s.last_column;
            if c.attnum > 0 {
                attnum_field_ids.insert(c.attnum, c.id);
            }
        }
        rel.attnum_field_ids = attnum_field_ids;
    }
    ensure!(
        rel.columns.iter().any(|c| c.key),
        EngineError::new("primary key required")
    );
    let _ = rel.pk_column_indices().map_err(from_exn)?;
    let existing_field_types: std::collections::BTreeMap<i32, String> = s.schema["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let id = i32::try_from(f["id"].as_i64()?).ok()?;
            let ty = f["type"].as_str()?.to_owned();
            Some((id, ty))
        })
        .collect();
    let mut seen_names = BTreeSet::new();
    let mut fields = vec![];
    let mut keys = vec![];
    for c in &rel.columns {
        ensure!(
            seen_names.insert(c.name.as_str()),
            EngineError::new(format!("duplicate column '{}'", c.name))
        );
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
                matches!(
                    c.oid,
                    17 | 20 | 21 | 23 | 25 | 1043 | 1082 | 1114 | 1184 | 2950
                ),
                EngineError::new(format!("unsupported PK type {}", c.oid))
            );
            keys.push(c.id);
        }
        // Preserve legacy Iceberg v3 `"string"` type for pre-existing JSON/JSONB columns
        // so upgraded tables never attempt an illegal `"string" -> "variant"` promotion.
        let field_type = if s.version >= 3
            && c.is_json()
            && existing_field_types.get(&c.id).map(String::as_str) == Some("string")
        {
            "string".to_owned()
        } else {
            c.iceberg_type_for_version(s.version).map_err(from_exn)?
        };
        let mut field = json!({
            "name": c.name,
            "id": c.id,
            "required": c.key,
            "type": field_type,
        });
        if s.version == 3
            && let Some(default_val) = &c.initial_default
            && let Some(default_json) = default_val
                .0
                .to_iceberg_default_json_for_version(c, if field_type == "variant" { 3 } else { 2 })
                .map_err(from_exn)?
        {
            field["initial-default"] = default_json.clone();
            field["write-default"] = default_json;
        }
        fields.push(field);
    }
    s.schema = json!({
        "type": "struct",
        "schema-id": s.epoch,
        "fields": fields,
        "identifier-field-ids": keys,
    });
    s.relation = serde_json::to_value(&rel).map_err(failure)?;
    Ok(rel)
}
