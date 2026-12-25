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

use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::checkpoint::*;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::Store;
use postberg_index::PkIndex;
use postberg_pg::Column;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use serde_json::Value;

pub fn relation() -> Relation {
    Relation {
        id: 7,
        namespace: "public".into(),
        name: "events".into(),
        identity: b'd',
        columns: ["pk", "toast"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Column {
                name: name.into(),
                oid: 25,
                id: i as i32 + 1,
                key: i == 0,
                typmod: -1,
                attnum: 0,
                initial_default: None,
            })
            .collect(),
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    }
}
pub fn text(s: &str) -> V {
    V::Text(s.into())
}
pub fn row(s: &str) -> Vec<V> {
    vec![text(s), text("payload")]
}
pub fn slot() -> SlotIncarnation {
    SlotIncarnation {
        slot_name: "slot".into(),
        creation_consistent_point_lsn: 10,
        created_at: 42,
        source_system_id: "pg".into(),
        database_oid: 2,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        attributes: Default::default(),
        tables: [("events".into(), 7)].into(),
    }
}
pub fn binding() -> Binding {
    Binding {
        source_relation_incarnation: SourceRelationIncarnation {
            source_system_id: "pg".into(),
            database_oid: 2,
            table_oid: 7,
            topology_generation: 1,
        },
        membership_epoch: 1,
        destination_catalog_id: "rest".into(),
        table_uuid: String::new(),
        target_ref: "main".into(),
        destination_generation: 1,
        activation_id: "initial".into(),
    }
}
pub fn managed(
    cat: Arc<dyn IcebergCatalog>,
    cp: Arc<Checkpoint>,
    index: Arc<dyn PkIndex>,
) -> Result<Coordinator> {
    Ok(Coordinator::open_managed(
        cat,
        index,
        Some(relation()),
        "slot",
        3,
        cp,
        binding(),
    )?)
}
pub fn records(store: &dyn Store, path: &Value) -> Result<Vec<Value>> {
    let bytes = store.get(path.as_str().unwrap())?;
    apache_avro::Reader::new(bytes.as_ref())?
        .map(|v| Ok(Value::try_from(v?)?))
        .collect()
}
