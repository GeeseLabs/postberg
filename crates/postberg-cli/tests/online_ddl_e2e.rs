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

use std::collections::BTreeMap;
use std::sync::Arc;

use postberg_engine::Coordinator;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::RestCatalog;
use postberg_iceberg::S3Store;
use postberg_index::InMemoryPkIndex;
use postberg_pg::PgValue as V;
use serde_json::Value;

type TestResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn format_value(v: &V, oid: u32, typmod: i32) -> Value {
    match v {
        V::Null => Value::Null,
        V::Bool(b) => Value::Bool(*b),
        V::I16(x) => Value::String(x.to_string()),
        V::I32(x) => Value::String(x.to_string()),
        V::I64(x) => Value::String(x.to_string()),
        V::F32(x) => Value::String(format!("{x}")),
        V::F64(x) => Value::String(format!("{x}")),
        V::Decimal(x) => {
            let (_, scale) = postberg_pg::decimal_spec(typmod).unwrap_or((38, 10));
            let neg = *x < 0;
            let abs = x.unsigned_abs().to_string();
            let s = scale.max(0) as usize;
            let body = if s == 0 {
                abs
            } else if abs.len() <= s {
                format!("0.{}{abs}", "0".repeat(s - abs.len()))
            } else {
                let split = abs.len() - s;
                format!("{}.{}", &abs[..split], &abs[split..])
            };
            Value::String(if neg { format!("-{body}") } else { body })
        }
        V::Text(s) => Value::String(s.clone()),
        V::Bytes(b) => Value::String(format!("\\x{}", hex::encode(b))),
        V::Date(d) => Value::String(d.to_string()),
        V::Timestamp(ts) => Value::String(format!("{oid}:{ts}")),
        V::Uuid(u) => Value::String(hex::encode(u)),
        V::Unchanged => Value::String("<unchanged>".into()),
    }
}

/// Live Iceberg REST + S3 table reader verifier invoked by `tests/e2e/ddl_evolution.py`.
///
/// Opens the real REST catalog table, reconstructs live rows across mixed-epoch Parquet
/// files and Puffin delete vectors using `PARQUET:field_id` + `initial_default`, and prints
/// a JSON map of `id -> [col_values...]` (sorted by primary key) for exact comparison
/// against PostgreSQL.
#[test]
#[ignore = "invoked by tests/e2e/ddl_evolution.py against live Docker PG16 + REST + MinIO"]
fn verify_rest_iceberg_live_rows() -> TestResult<()> {
    let tables_url = std::env::var("POSTBERG_E2E_TABLES_URL")?;
    let table_name = std::env::var("POSTBERG_E2E_TABLE")?;
    let location = std::env::var("POSTBERG_E2E_LOCATION")?;
    let endpoint = std::env::var("POSTBERG_E2E_S3_ENDPOINT")?;
    let slot = std::env::var("POSTBERG_E2E_SLOT")?;
    let expected_json = std::env::var("POSTBERG_E2E_EXPECTED_JSON")?;
    let expected: Vec<Vec<Value>> = serde_json::from_str(&expected_json)?;

    let store = Arc::new(S3Store::new(&endpoint, "us-east-1", &location)?);
    let catalog = Arc::new(RestCatalog::new(store, tables_url, table_name, None));
    let meta = catalog.metadata()?;
    let version = meta["format-version"]
        .as_u64()
        .ok_or("missing format-version")? as u8;
    let coord = Coordinator::open(
        catalog,
        Arc::new(InMemoryPkIndex::default()),
        None,
        &slot,
        version,
    )?;
    let rel = coord.relation();
    let live = coord.live()?;
    let mut by_id = BTreeMap::<i64, Vec<Value>>::new();
    for row in live.into_values() {
        let id = match &row[0] {
            V::I64(n) => *n,
            V::I32(n) => i64::from(*n),
            other => return Err(format!("unexpected PK value {other:?}").into()),
        };
        let encoded: Vec<Value> = rel
            .columns
            .iter()
            .zip(&row)
            .map(|(c, v)| format_value(v, c.oid, c.typmod))
            .collect();
        by_id.insert(id, encoded);
    }
    let actual: Vec<Vec<Value>> = by_id.into_values().collect();
    assert_eq!(
        actual, expected,
        "Iceberg live rows mismatch PostgreSQL!\nactual:   {actual:?}\nexpected: {expected:?}"
    );
    Ok(())
}
