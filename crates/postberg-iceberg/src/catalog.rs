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
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use reqwest::blocking::Client;
use reqwest::blocking::RequestBuilder;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use uuid::Uuid;

use crate::AimdError;
use crate::IcebergError;
use crate::LocalStore;
use crate::PermitPool;
use crate::RequestSemantics;
use crate::Result;
use crate::S3AimdLimiter;
use crate::Store;
use crate::aimd::parse_retry_after;
use crate::manifest;
use crate::store::atomic;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct DeleteFile {
    pub path: String,
    pub count: u64,
    pub size: u64,
    pub offset: usize,
    pub length: usize,
    pub snapshot: u64,
    pub sequence: u64,
    #[serde(default)]
    /// The physical file sequence can differ from the data sequence in `sequence`.
    pub file_sequence_number: Option<u64>,
}
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct DataFile {
    pub path: String,
    pub count: u64,
    pub size: u64,
    pub first_row: Option<u64>,
    pub snapshot: u64,
    pub sequence: u64,
    #[serde(default)]
    /// The physical file sequence can differ from the data sequence in `sequence`.
    pub file_sequence_number: Option<u64>,
    pub lsn: u64,
    pub delete: Option<DeleteFile>,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct State {
    #[serde(default)]
    pub stats: BTreeMap<u32, FileStats>,
    #[serde(default)]
    pub partitions: BTreeMap<String, (u64, Value)>,
    #[serde(default)]
    pub additional_positions: BTreeMap<String, Vec<DeleteFile>>,
    #[serde(skip)]
    pub inherited: std::collections::BTreeSet<u32>,
    pub id: u64,
    pub sequence: u64,
    pub lsn: u64,
    pub slot: String,
    pub version: u8,
    pub next_file: u32,
    pub files: BTreeMap<u32, DataFile>,
    #[serde(skip)]
    pub removed: Vec<DataFile>,
    #[serde(skip)]
    pub raw_dictionary: bool,
    #[serde(skip)]
    pub index_identity: [u8; 32],
    #[serde(skip)]
    pub masks: crate::Vectors,
    #[serde(skip)]
    pub staging_id: Option<String>,
    #[serde(skip)]
    pub pinned: std::collections::BTreeSet<u64>,
    #[serde(skip)]
    pub catalog_retention: bool,
    #[serde(skip)]
    pub expire_policy: Option<crate::ExpirePolicy>,
    #[serde(default)]
    pub reset_generation: u64,
    pub epoch: u32,
    pub last_column: i32,
    pub schema: Value,
    pub relation: Value,
    pub first_row: Option<u64>,
    pub next_row: u64,
}

#[derive(Serialize, Deserialize, Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum Tier {
    #[default]
    L0,
    L1,
    L2,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct FileStats {
    pub tier: Tier,
    pub min_pk: Vec<u8>,
    pub max_pk: Vec<u8>,
    pub deleted: u64,
    pub dv_count: u32,
    pub fingerprint: [u8; 32],
}
impl FileStats {
    pub fn set_mask(&mut self, mask: &crate::Roaring64Bitmap, count: u32) {
        use sha2::Digest;
        self.deleted = mask.len();
        self.dv_count = count;
        let mut hash = sha2::Sha256::new();
        for pos in mask {
            hash.update(pos.to_be_bytes());
        }
        self.fingerprint = hash.finalize().into();
    }
}

impl State {
    /// Rebase both sequences and the three-level row allocation on this
    /// attempt's table metadata. Existing explicit assignments stay fixed.
    pub fn allocate(&mut self, meta: &Value) -> Result<()> {
        self.sequence = meta["last-sequence-number"]
            .as_u64()
            .and_then(|n| n.checked_add(1))
            .ok_or_raise(|| IcebergError::new("invalid sequence"))?;
        // A failed attempt did not assign these ranges. Recompute
        // existing and added entries together on the next attempt.
        for id in std::mem::take(&mut self.inherited) {
            if let Some(f) = self.files.get_mut(&id) {
                f.first_row = None;
            }
        }
        if self.version == 3 {
            self.next_row = meta["next-row-id"]
                .as_u64()
                .ok_or_raise(|| IcebergError::new("missing next-row-id"))?;
            self.first_row = Some(self.next_row);
        }
        for d in self
            .additional_positions
            .values_mut()
            .flatten()
            .filter(|d| d.snapshot == self.id)
        {
            d.sequence = self.sequence;
            d.file_sequence_number = Some(self.sequence);
        }
        for (&id, f) in &mut self.files {
            if f.snapshot == self.id {
                f.sequence = self.sequence;
                f.file_sequence_number = Some(self.sequence);
            }
            if let Some(d) = &mut f.delete
                && d.snapshot == self.id
            {
                d.sequence = self.sequence;
                d.file_sequence_number = Some(self.sequence);
            }
            if self.version == 3 && (f.snapshot == self.id || f.first_row.is_none()) {
                self.inherited.insert(id);
                f.first_row = Some(self.next_row);
                self.next_row = self
                    .next_row
                    .checked_add(f.count)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or_raise(|| IcebergError::new("row ID overflow"))?;
            }
        }
        Ok(())
    }
    pub fn successor(&self) -> Self {
        let mut s = self.clone();
        s.id = (Uuid::new_v4().as_u128() as u64 & i64::MAX as u64).max(1);
        s.removed.clear();
        s.inherited.clear();
        s.masks.clear();
        s.staging_id = None;
        s.pinned.clear();
        s.sequence += 1;
        s.first_row = (s.version == 3).then_some(s.next_row);
        s
    }
}
#[derive(Debug)]
pub struct CatalogRejection(pub String);
impl std::fmt::Display for CatalogRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for CatalogRejection {}
/// Protocol errors require an explicit restart and reconciliation. Never
/// promote a redirect or malformed success to success in the POST path.
#[derive(Debug)]
pub struct InvalidCommitResponse;
impl std::fmt::Display for InvalidCommitResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid catalog commit response")
    }
}
impl std::error::Error for InvalidCommitResponse {}
pub(crate) fn catalog_json(reader: impl std::io::Read) -> Result<Value> {
    serde_json::from_slice(&crate::store::read_bounded(reader, METADATA_LIMIT)?)
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))
}
pub const METADATA_LIMIT: usize = 16 << 20;

// Both REST transports use this decoder. A gateway status alone says
// nothing about a request that may already have reached the catalog.
fn definitive_error(reader: impl std::io::Read, status: u16) -> Result<bool> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        error: ErrorBody,
    }
    #[derive(Deserialize)]
    struct ErrorBody {
        code: u16,
        message: String,
        r#type: String,
    }
    let Envelope { error } = serde_json::from_slice(&crate::store::read_bounded(reader, 64 << 10)?)
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
    Ok(error.code == status
        && !error.message.trim().is_empty()
        && matches!(
            (status, error.r#type.as_str()),
            (400, "BadRequestException" | "ValidationException")
                | (401, "NotAuthorizedException")
                | (403, "ForbiddenException")
                | (404, "NoSuchTableException")
                | (409, "CommitFailedException")
        ))
}

pub(crate) fn submitted(response: reqwest::blocking::Response, body: &Value) -> Result<()> {
    let status = response.status();
    if matches!(status.as_u16(), 400 | 401 | 403 | 404 | 409) {
        ensure!(
            definitive_error(response, status.as_u16())
                .or_raise(|| IcebergError::new(format!("ambiguous catalog error {status}")))?,
            IcebergError::new(format!("ambiguous catalog error {status}"))
        );
        return Err(crate::error::failure(CatalogRejection(format!(
            "catalog rejected proposal: {status}"
        ))));
    }
    if status.is_redirection() {
        return Err(exn::Exn::new(IcebergError::new(format!(
            "catalog commit redirect forbidden: {status}"
        ))))
        .or_raise(|| InvalidCommitResponse)
        .or_raise(|| IcebergError::new(InvalidCommitResponse.to_string()));
    }
    ensure!(
        status.as_u16() == 200,
        IcebergError::new(format!("ambiguous catalog response {status}"))
    );
    validate_commit_response(response, body)
        .or_raise(|| InvalidCommitResponse)
        .or_raise(|| IcebergError::new(InvalidCommitResponse.to_string()))
}
fn validate_commit_response(response: reqwest::blocking::Response, body: &Value) -> Result<()> {
    let result = catalog_json(response)?;
    ensure!(
        result["metadata-location"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        IcebergError::new("missing commit metadata-location")
    );
    let meta = &result["metadata"];
    validate_descriptor(meta)?;
    let updates = body["updates"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing updates"))?;
    ensure!(
        meta["table-uuid"] == body["requirements"][0]["uuid"],
        IcebergError::new("commit table UUID mismatch")
    );
    if let Some(proposed) = updates
        .iter()
        .find(|u| u["action"] == "add-snapshot")
        .map(|u| &u["snapshot"])
    {
        let id = proposed["snapshot-id"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("invalid proposal"))?;
        ensure!(
            head(meta)? == Some(id)
                && meta["last-sequence-number"] == proposed["sequence-number"]
                && meta["current-schema-id"] == proposed["schema-id"],
            IcebergError::new("commit head mismatch")
        );
        if meta["format-version"] == 3 {
            let next = proposed["first-row-id"]
                .as_u64()
                .zip(proposed["added-rows"].as_u64())
                .and_then(|(a, b)| a.checked_add(b));
            ensure!(
                next == meta["next-row-id"].as_u64(),
                IcebergError::new("commit row allocator mismatch")
            );
        } else {
            ensure!(
                proposed["first-row-id"].is_null(),
                IcebergError::new("commit format changed")
            );
        }
        let snap = meta["snapshots"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing snapshots"))?
            .iter()
            .find(|s| s["snapshot-id"] == id)
            .ok_or_raise(|| IcebergError::new("missing committed snapshot"))?;
        ensure!(
            matches_proposal(snap, proposed),
            IcebergError::new("commit intent or lineage mismatch")
        );
    } else {
        let mut removed = std::collections::BTreeSet::new();
        for update in updates {
            ensure!(
                update["action"] == "remove-snapshots",
                IcebergError::new("missing proposal")
            );
            for id in update["snapshot-ids"]
                .as_array()
                .ok_or_raise(|| IcebergError::new("missing expired IDs"))?
            {
                removed.insert(
                    id.as_u64()
                        .ok_or_raise(|| IcebergError::new("invalid expired ID"))?,
                );
            }
        }
        ensure!(!removed.is_empty(), IcebergError::new("missing proposal"));
        if let Some(req_head) = body["requirements"]
            .as_array()
            .and_then(|reqs| {
                reqs.iter()
                    .find(|r| r["type"] == "assert-ref-snapshot-id" && r["ref"] == "main")
            })
            .map(|r| r["snapshot-id"].as_u64())
        {
            ensure!(
                head(meta)? == req_head,
                IcebergError::new("commit head mismatch")
            );
        }
        let remaining = meta["snapshots"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing snapshots"))?;
        ensure!(
            remaining.iter().all(|s| {
                s["snapshot-id"]
                    .as_u64()
                    .is_none_or(|id| !removed.contains(&id))
            }),
            IcebergError::new("expired snapshot still present")
        );
    }
    Ok(())
}

pub fn matches_proposal(actual: &Value, proposed: &Value) -> bool {
    [
        "snapshot-id",
        "parent-snapshot-id",
        "manifest-list",
        "sequence-number",
        "schema-id",
        "first-row-id",
        "added-rows",
    ]
    .iter()
    .all(|&k| actual[k] == proposed[k])
        && proposed["summary"]
            .as_object()
            .is_some_and(|summary| summary.iter().all(|(k, v)| actual["summary"][k] == *v))
}

/// Iceberg uses -1 (or absence) for an empty ref. An explicit zero is
/// never accepted as proof that an existing branch is empty.
pub fn head(meta: &Value) -> Result<Option<u64>> {
    let id = match meta.get("current-snapshot-id") {
        None | Some(Value::Null) => None,
        Some(v) if *v == -1 => None,
        Some(v) => Some(
            v.as_u64()
                .filter(|n| *n > 0 && *n <= i64::MAX as u64)
                .ok_or_raise(|| IcebergError::new("invalid snapshot ID"))?,
        ),
    };
    if let Some(main) = meta["refs"].get("main") {
        ensure!(
            id.is_some() && main["type"] == "branch" && main["snapshot-id"].as_u64() == id,
            IcebergError::new("main ref mismatch")
        );
    }
    Ok(id)
}
pub fn validate_descriptor(meta: &Value) -> Result<()> {
    let id = head(meta)?;
    ensure!(
        matches!(meta["format-version"].as_u64(), Some(2 | 3))
            && meta["table-uuid"].as_str().is_some_and(|s| !s.is_empty())
            && meta["location"].as_str().is_some_and(|s| !s.is_empty())
            && meta["last-updated-ms"].is_u64()
            && meta["last-sequence-number"].is_u64()
            && meta["last-partition-id"].is_u64()
            && meta["current-schema-id"].is_u64()
            && meta["default-spec-id"] == 0
            && meta["default-sort-order-id"] == 0,
        IcebergError::new("missing or unsupported Iceberg descriptors")
    );
    for (list, key) in [("partition-specs", "spec-id"), ("sort-orders", "order-id")] {
        ensure!(
            meta[list]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|s| s[key] == 0 && s["fields"] == json!([]))),
            IcebergError::new(format!("unsupported {list}"))
        );
    }
    let last = meta["last-column-id"]
        .as_u64()
        .ok_or_raise(|| IcebergError::new("missing last-column-id"))?;
    let schemas = meta["schemas"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing schemas"))?;
    ensure!(
        schemas
            .iter()
            .any(|s| s["schema-id"] == meta["current-schema-id"]),
        IcebergError::new("unknown current schema")
    );
    for schema in schemas {
        for field in schema["fields"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing schema fields"))?
        {
            ensure!(
                field["id"].as_u64().is_some_and(|n| n <= last),
                IcebergError::new("invalid last-column-id")
            );
        }
    }
    if meta["format-version"] == 3 {
        let next = meta["next-row-id"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing next-row-id"))?;
        for snap in meta["snapshots"].as_array().into_iter().flatten() {
            if !snap["first-row-id"].is_null() || !snap["added-rows"].is_null() {
                ensure!(
                    snap["first-row-id"]
                        .as_u64()
                        .zip(snap["added-rows"].as_u64())
                        .and_then(|(a, b)| a.checked_add(b))
                        .is_some_and(|n| n <= next),
                    IcebergError::new("invalid row allocation")
                );
            } else {
                ensure!(
                    (snap["summary"]["postberg.intent_id"].is_null()
                        && snap["summary"]["postberg.format-version"].is_null())
                        || snap["summary"]["postberg.format-version"] == "2",
                    IcebergError::new("missing v3 lineage")
                );
            }
        }
    }
    if let Some(id) = id {
        let snaps = meta["snapshots"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing snapshots"))?;
        let mut heads = snaps.iter().filter(|s| s["snapshot-id"] == id);
        let current = heads
            .next()
            .ok_or_raise(|| IcebergError::new("missing head"))?;
        ensure!(
            heads.next().is_none()
                && current["sequence-number"]
                    .as_u64()
                    .is_some_and(|n| Some(n) <= meta["last-sequence-number"].as_u64()),
            IcebergError::new("ambiguous or stale head")
        );
    } else {
        ensure!(
            meta["last-sequence-number"] == 0
                && meta["snapshots"].as_array().is_none_or(Vec::is_empty),
            IcebergError::new("lost catalog head")
        );
    }
    Ok(())
}

pub trait IcebergCatalog: Send + Sync {
    /// Called before relying on a retained snapshot or starting staging.
    fn retention(&self) -> Option<crate::Retention> {
        None
    }
    /// Whether this catalog operates exclusively over a local filesystem with
    /// no external orphan-removal service.
    fn is_exclusive_local(&self) -> bool {
        false
    }
    fn acquire(&self, snapshot: u64) -> Result<()> {
        if let Some(policy @ crate::Retention::Catalog { .. }) = self.retention() {
            policy.acquire(
                &self.metadata()?,
                snapshot,
                u64::try_from(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .or_raise(|| IcebergError::new("invalid system time"))?
                        .as_millis(),
                )
                .or_raise(|| IcebergError::new("integer out of range"))?,
            )?;
        }
        Ok(())
    }
    fn store(&self) -> Arc<dyn Store>;
    /// Establish the initial schema and managed location before staging any objects.
    fn prepare(&self, _initial: &State) -> Result<()> {
        Ok(())
    }
    fn load(&self) -> Result<Option<State>>;
    fn historical(&self, _id: u64) -> Result<Option<State>> {
        Ok(None)
    }
    fn metadata(&self) -> Result<Value>;
    /// Load table metadata along with the catalog's active `metadata-location` URI, when available.
    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        Ok((self.metadata()?, None))
    }
    /// Submit a previously staged immutable request. No regeneration on retry.
    fn submit(&self, body: &Value) -> Result<()>;
    fn commit(&self, expected: u64, s: &State, operation: &str) -> Result<()> {
        let body = stage(
            self.store().as_ref(),
            &self.metadata()?,
            expected,
            s,
            operation,
            true,
        )?;
        self.submit(&body)
    }
}
pub fn current(meta: &Value) -> u64 {
    meta["current-snapshot-id"].as_u64().unwrap_or(0)
}
pub(crate) fn load_state(store: &dyn Store, meta: &Value) -> Result<Option<State>> {
    if !meta.is_null() {
        validate_descriptor(meta)?;
    }
    let id = current(meta);
    let state = historical(store, meta, id)?;
    ensure!(
        id == 0 || state.is_some(),
        IcebergError::new("missing catalog head")
    );
    Ok(state)
}
pub(crate) fn historical(store: &dyn Store, meta: &Value, id: u64) -> Result<Option<State>> {
    if id == 0 {
        return Ok(None);
    }
    let Some(snap) = meta["snapshots"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing snapshots"))?
        .iter()
        .find(|s| s["snapshot-id"] == id)
    else {
        return Ok(None);
    };
    let Some(path) = snap["summary"]["postberg.state"].as_str() else {
        return Ok(Some(crate::raw::read_snapshot(store, meta, snap)?));
    };
    let state: State = match store.get_bounded(path, 32 << 20) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?,
        Err(_) => crate::raw::read_snapshot(store, meta, snap)?,
    };
    ensure!(
        state.id == id && snap["summary"]["postberg.lsn"] == lsn(state.lsn),
        IcebergError::new("inconsistent snapshot state")
    );
    Ok(Some(state))
}
fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}
fn snapshot(
    store: &dyn Store,
    meta: &Value,
    parent_snap: Option<&Value>,
    parent: u64,
    s: &State,
    op: &str,
    cache: bool,
) -> Result<Value> {
    let path = format!("{}/metadata/{}.state.json", store.root(), Uuid::new_v4());
    if cache {
        store.put(
            &path,
            serde_json::to_vec(s)
                .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?,
        )?;
    }
    let (list, paths, list_digest) =
        manifest::write_with_parent(store, Some(meta), parent_snap, s, parent)?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .or_raise(|| IcebergError::new("invalid system time"))?
        .as_millis() as u64;
    let mut snap = json!({"snapshot-id":s.id,"sequence-number":s.sequence,"timestamp-ms":timestamp,"schema-id":s.schema["schema-id"],"manifest-list":list,
        "summary":{"operation":op,"postberg.format-version":s.version.to_string(),"postberg.lsn":lsn(s.lsn),"postberg.schema_epoch":s.epoch.to_string(),"postberg.slot":s.slot,"postberg.relation":s.relation.to_string(),"postberg.reset_generation":s.reset_generation.to_string()}});
    snap["summary"]["postberg.manifest-list-sha256"] = json!(list_digest);
    if let Some(summary) = snap["summary"].as_object_mut() {
        crate::health::compute_physical_health(s).write_to_summary(summary);
    }
    if !cache {
        snap["summary"]["postberg.staged-manifests"] = json!(
            serde_json::to_string(&paths)
                .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?
        );
    }
    if cache {
        snap["summary"]["postberg.state"] = json!(path);
    }
    if parent != 0 {
        snap["parent-snapshot-id"] = json!(parent)
    }
    if s.version == 3 {
        snap["first-row-id"] = json!(s.first_row);
        snap["added-rows"] = json!(
            s.next_row
                .checked_sub(
                    s.first_row
                        .ok_or_raise(|| IcebergError::new("missing snapshot allocation"))?
                )
                .ok_or_raise(|| IcebergError::new("row allocator regression"))?
        )
    }
    Ok(snap)
}

pub struct LocalFsCatalog {
    retention: Option<crate::Retention>,
    dir: PathBuf,
    store: Arc<LocalStore>,
}
impl LocalFsCatalog {
    pub fn governed(mut self, policy: Option<crate::Retention>) -> Self {
        self.retention = policy;
        self
    }
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let dir = root.as_ref().join("metadata");
        crate::store::durable_directory(&dir)?;
        Ok(Self {
            dir,
            retention: None,
            store: Arc::new(LocalStore::new(root.as_ref())?),
        })
    }
    pub fn metadata(&self) -> Result<Value> {
        Ok(self.metadata_with_location()?.0)
    }
    pub fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        match File::open(self.dir.join("version-hint.text")) {
            Ok(file) => {
                let bytes = crate::store::read_bounded(file, 32)?;
                let version = std::str::from_utf8(&bytes)
                    .or_raise(|| IcebergError::new("invalid UTF-8"))?
                    .trim()
                    .parse::<u64>()
                    .or_raise(|| IcebergError::new("invalid integer"))?;
                let meta = catalog_json(
                    File::open(self.dir.join(format!("v{version}.metadata.json")))
                        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
                )?;
                let loc = format!("{}/metadata/v{version}.metadata.json", self.store.root());
                Ok((meta, Some(loc)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((Value::Null, None)),
            Err(e) => Err(crate::error::failure(e)),
        }
    }
}
impl IcebergCatalog for LocalFsCatalog {
    fn retention(&self) -> Option<crate::Retention> {
        self.retention
    }
    fn is_exclusive_local(&self) -> bool {
        true
    }
    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    fn load(&self) -> Result<Option<State>> {
        let meta = self.metadata()?;
        self.acquire(current(&meta))?;
        load_state(self.store.as_ref(), &meta)
    }
    fn historical(&self, id: u64) -> Result<Option<State>> {
        self.acquire(id)?;
        historical(self.store.as_ref(), &self.metadata()?, id)
    }
    fn metadata(&self) -> Result<Value> {
        self.metadata()
    }
    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        self.metadata_with_location()
    }
    fn prepare(&self, s: &State) -> Result<()> {
        let _lock = self.lock()?;
        let meta = self.metadata()?;
        if meta.is_null() {
            let meta = initial_table_metadata(self.store.root(), s)?;
            self.install(&meta)?;
        } else {
            check_postberg_ownership(self.store.root(), &meta)?;
        }
        Ok(())
    }
    fn submit(&self, body: &Value) -> Result<()> {
        let _lock = self.lock()?;
        let mut meta = self.metadata()?;
        apply_catalog_updates(self.store.root(), &mut meta, body, None)?;
        self.install(&meta)
    }
}

pub(crate) fn postberg_write_origin() -> WriteOrigin {
    WriteOrigin::managed(MANAGED_BY_POSTBERG)
}

pub(crate) fn initial_table_properties(version: u8) -> serde_json::Map<String, Value> {
    let mut properties = serde_json::Map::new();
    properties.insert(
        "format-version".to_owned(),
        Value::String(version.to_string()),
    );
    properties.insert(
        MANAGED_BY_PROPERTY.to_owned(),
        Value::String(MANAGED_BY_POSTBERG.to_owned()),
    );
    properties
}

/// Build the Iceberg REST `CreateTable` request payload with Postberg ownership properties.
pub fn rest_create_table_payload(name: &str, location: &str, state: &State) -> Value {
    json!({
        "name": name,
        "location": location,
        "schema": state.schema,
        "properties": initial_table_properties(state.version),
    })
}

fn extract_properties(meta: &Value) -> BTreeMap<String, String> {
    meta.get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
        .collect()
}

/// Verify that Postberg is authorized to mutate `meta` under `goose.managed_by`.
///
/// Unmanaged tables (missing or blank property) and `"postberg"`-owned tables pass;
/// tables owned by another manager fail closed with [`crate::CatalogError::OwnershipConflict`].
pub fn check_postberg_ownership(table_name: &str, meta: &Value) -> Result<()> {
    if meta.is_null() {
        return Ok(());
    }
    let properties = extract_properties(meta);
    check_managed_write(table_name, &properties, &postberg_write_origin())
        .map_err(crate::error::failure)
}

pub(crate) fn ensure_postberg_managed_property(table_name: &str, meta: &mut Value) -> Result<()> {
    check_postberg_ownership(table_name, meta)?;
    let properties = meta
        .as_object_mut()
        .ok_or_raise(|| IcebergError::new("invalid table metadata object"))?
        .entry("properties")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if !properties.is_object() {
        *properties = Value::Object(serde_json::Map::new());
    }
    let map = properties
        .as_object_mut()
        .ok_or_raise(|| IcebergError::new("invalid table properties object"))?;
    let needs_stamp = map
        .get(MANAGED_BY_PROPERTY)
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    if needs_stamp {
        map.insert(
            MANAGED_BY_PROPERTY.to_owned(),
            Value::String(MANAGED_BY_POSTBERG.to_owned()),
        );
    }
    Ok(())
}

/// Iceberg `set-properties` update that stamps `goose.managed_by = "postberg"` on an
/// unmanaged table. Returns `None` when the table already carries an owner.
pub(crate) fn postberg_stamp_update(meta: &Value) -> Option<Value> {
    let unmanaged = extract_properties(meta)
        .get(MANAGED_BY_PROPERTY)
        .is_none_or(|owner| owner.trim().is_empty());
    unmanaged.then(|| {
        json!({
            "action": "set-properties",
            "updates": { MANAGED_BY_PROPERTY: MANAGED_BY_POSTBERG },
        })
    })
}

pub(crate) fn initial_table_metadata(location: &str, s: &State) -> Result<Value> {
    let mut properties = serde_json::Map::new();
    properties.insert(
        MANAGED_BY_PROPERTY.to_owned(),
        Value::String(MANAGED_BY_POSTBERG.to_owned()),
    );
    let mut meta = json!({
        "last-updated-ms": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or_raise(|| IcebergError::new("invalid system time"))?
            .as_millis() as u64,
        "format-version": s.version,
        "table-uuid": Uuid::new_v4().to_string(),
        "location": location,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "properties": properties,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "schemas": [s.schema],
        "current-schema-id": s.epoch,
        "last-column-id": s.last_column,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {},
        "last-sequence-number": 0,
    });
    if s.version == 3 {
        meta["next-row-id"] = json!(0);
    }
    Ok(meta)
}

const MAX_METADATA_LOG_ENTRIES: usize = 100;

pub(crate) fn apply_catalog_updates(
    table_name: &str,
    meta: &mut Value,
    body: &Value,
    prev_metadata_location: Option<&str>,
) -> Result<()> {
    ensure_postberg_managed_property(table_name, meta)?;
    let prev_updated = meta["last-updated-ms"].as_u64().unwrap_or(0);
    ensure!(
        body["requirements"] == requirements(meta, current(meta)),
        crate::error::failure(CatalogRejection("catalog CAS conflict".into()))
    );
    for u in body["updates"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing updates"))?
    {
        match u["action"].as_str() {
            Some("remove-snapshots") => {
                let ids = u["snapshot-ids"]
                    .as_array()
                    .ok_or_raise(|| IcebergError::new("missing expired IDs"))?
                    .iter()
                    .map(|id| {
                        id.as_u64()
                            .ok_or_raise(|| IcebergError::new("invalid expired ID"))
                    })
                    .collect::<Result<std::collections::BTreeSet<_>>>()?;
                let expired = |s: &Value| {
                    s["snapshot-id"]
                        .as_u64()
                        .is_some_and(|id| ids.contains(&id))
                };
                ensure!(
                    !ids.contains(&current(meta))
                        && !meta["refs"]
                            .as_object()
                            .into_iter()
                            .flat_map(|refs| refs.values())
                            .any(expired),
                    IcebergError::new("cannot expire a referenced snapshot")
                );
                meta["snapshots"]
                    .as_array_mut()
                    .ok_or_raise(|| IcebergError::new("missing snapshots"))?
                    .retain(|s| !expired(s));
                let log = meta["snapshot-log"]
                    .as_array_mut()
                    .ok_or_raise(|| IcebergError::new("missing snapshot log"))?;
                if let Some(last) = log.iter().rposition(expired) {
                    log.drain(..=last);
                }
            }
            Some("add-schema") => {
                let prev_last = meta["last-column-id"].as_u64().unwrap_or(0);
                let next_last = u["last-column-id"]
                    .as_u64()
                    .ok_or_raise(|| IcebergError::new("missing last-column-id"))?;
                ensure!(
                    next_last >= prev_last,
                    IcebergError::new("last-column-id regression")
                );
                let schemas = meta["schemas"]
                    .as_array_mut()
                    .ok_or_raise(|| IcebergError::new("missing schemas"))?;
                let next_schema_id = u["schema"]["schema-id"]
                    .as_u64()
                    .ok_or_raise(|| IcebergError::new("missing schema-id"))?;
                let prev_max_schema_id = schemas
                    .iter()
                    .filter_map(|schema| schema["schema-id"].as_u64())
                    .max();
                ensure!(
                    prev_max_schema_id.is_none_or(|max| next_schema_id > max),
                    IcebergError::new("non-monotonic schema-id")
                );
                schemas.push(u["schema"].clone());
                meta["last-column-id"] = json!(next_last);
            }
            Some("set-properties") => {
                let updates = u["updates"]
                    .as_object()
                    .ok_or_raise(|| IcebergError::new("missing property updates"))?;
                let properties = meta
                    .as_object_mut()
                    .ok_or_raise(|| IcebergError::new("invalid table metadata object"))?
                    .entry("properties")
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                if !properties.is_object() {
                    *properties = Value::Object(serde_json::Map::new());
                }
                let map = properties
                    .as_object_mut()
                    .ok_or_raise(|| IcebergError::new("invalid table properties object"))?;
                for (key, value) in updates {
                    if value.is_null() {
                        map.remove(key);
                    } else {
                        ensure!(
                            value.is_string(),
                            IcebergError::new("invalid property value")
                        );
                        map.insert(key.clone(), value.clone());
                    }
                }
            }
            Some("set-current-schema") => {
                meta["current-schema-id"] = if u["schema-id"] == -1 {
                    meta["schemas"].as_array().unwrap().last().unwrap()["schema-id"].clone()
                } else {
                    u["schema-id"].clone()
                };
            }
            Some("add-snapshot") => {
                let snap = &u["snapshot"];
                ensure!(
                    (meta["format-version"] != 3 || snap["first-row-id"] == meta["next-row-id"])
                        && snap["sequence-number"]
                            == meta["last-sequence-number"]
                                .as_u64()
                                .ok_or_raise(|| IcebergError::new("missing sequence"))?
                                + 1,
                    crate::error::failure(CatalogRejection("out of order snapshot".into()))
                );
                meta["last-sequence-number"] = snap["sequence-number"].clone();
                meta["last-updated-ms"] = snap["timestamp-ms"].clone();

                meta["snapshots"]
                    .as_array_mut()
                    .ok_or_raise(|| IcebergError::new("missing snapshots"))?
                    .push(snap.clone());
                if meta["format-version"] == 3 {
                    meta["next-row-id"] = json!(
                        snap["first-row-id"]
                            .as_u64()
                            .ok_or_raise(|| IcebergError::new("missing first-row-id"))?
                            + snap["added-rows"]
                                .as_u64()
                                .ok_or_raise(|| IcebergError::new("missing added-rows"))?
                    );
                }
            }
            Some("set-snapshot-ref") => {
                let name = u["ref-name"]
                    .as_str()
                    .ok_or_raise(|| IcebergError::new("missing ref name"))?;
                ensure!(
                    u["type"] == "branch"
                        && meta["snapshots"].as_array().is_some_and(|ss| ss
                            .iter()
                            .any(|s| s["snapshot-id"] == u["snapshot-id"])),
                    IcebergError::new("invalid branch head")
                );
                if name == "main" {
                    meta["current-snapshot-id"] = u["snapshot-id"].clone();
                    let entry = json!({
                        "snapshot-id": u["snapshot-id"],
                        "timestamp-ms": meta["last-updated-ms"],
                    });
                    meta["snapshot-log"]
                        .as_array_mut()
                        .ok_or_raise(|| IcebergError::new("missing log"))?
                        .push(entry);
                }
                meta["refs"][name] = json!({"snapshot-id": u["snapshot-id"], "type": "branch"});
            }
            _ => bail!(IcebergError::new("unknown update")),
        }
    }
    if meta["last-updated-ms"].as_u64().unwrap_or(0) <= prev_updated {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or_raise(|| IcebergError::new("invalid system time"))?
            .as_millis() as u64;
        meta["last-updated-ms"] = json!(now.max(prev_updated.saturating_add(1)));
    }
    if let Some(prev_loc) = prev_metadata_location {
        let log = meta
            .as_object_mut()
            .ok_or_raise(|| IcebergError::new("invalid table metadata object"))?
            .entry("metadata-log")
            .or_insert_with(|| json!([]));
        if let Some(entries) = log.as_array_mut() {
            entries.push(json!({
                "timestamp-ms": prev_updated,
                "metadata-file": prev_loc,
            }));
            if entries.len() > MAX_METADATA_LOG_ENTRIES {
                let drop_count = entries.len() - MAX_METADATA_LOG_ENTRIES;
                entries.drain(..drop_count);
            }
        }
    }
    Ok(())
}
impl LocalFsCatalog {
    fn lock(&self) -> Result<File> {
        let lock = File::options()
            .create(true)
            .append(true)
            .open(self.dir.join(".lock"))
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        lock.lock()
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        Ok(lock)
    }
    fn current_version_hint(&self) -> Result<Option<u64>> {
        match File::open(self.dir.join("version-hint.text")) {
            Ok(file) => {
                let bytes = crate::store::read_bounded(file, 32)?;
                let version = std::str::from_utf8(&bytes)
                    .or_raise(|| IcebergError::new("invalid UTF-8"))?
                    .trim()
                    .parse::<u64>()
                    .or_raise(|| IcebergError::new("invalid integer"))?;
                Ok(Some(version))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(crate::error::failure(e)),
        }
    }
    fn install(&self, meta: &Value) -> Result<()> {
        let last_seq = meta["last-sequence-number"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing sequence"))?;
        // Allocate a fresh metadata version independently of `last-sequence-number`
        // so metadata-only commits (such as snapshot expiration) publish a new
        // metadata URI instead of overwriting the active metadata file in place.
        let v = match self.current_version_hint()? {
            Some(cur) => cur
                .checked_add(1)
                .ok_or_raise(|| IcebergError::new("metadata version exhausted"))?
                .max(last_seq),
            None => last_seq,
        };
        let bytes = serde_json::to_vec(meta)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        ensure!(
            bytes.len() <= METADATA_LIMIT,
            IcebergError::new("catalog metadata capacity exceeded")
        );
        atomic(&self.dir.join(format!("v{v}.metadata.json")), &bytes)?;
        atomic(
            &self.dir.join("version-hint.text"),
            v.to_string().as_bytes(),
        )
    }
}

pub struct RestCatalog {
    retention: Option<crate::Retention>,
    store: Arc<dyn Store>,
    client: Client,
    aimd: Arc<S3AimdLimiter>,
    base: String,
    name: String,
    token: Option<String>,
}
impl RestCatalog {
    pub fn governed(mut self, policy: Option<crate::Retention>) -> Self {
        self.retention = policy;
        self
    }
    /// Attach a shared [`S3AimdLimiter`] to this catalog client.
    pub fn with_aimd(mut self, aimd: Arc<S3AimdLimiter>) -> Self {
        self.aimd = aimd;
        self
    }
    pub fn aimd(&self) -> &Arc<S3AimdLimiter> {
        &self.aimd
    }
    /// base is the namespace's tables collection, including any catalog prefix.
    pub fn new(store: Arc<dyn Store>, base: String, name: String, token: Option<String>) -> Self {
        Self {
            store,
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("REST HTTP client"),
            aimd: Arc::new(S3AimdLimiter::default()),
            retention: None,
            base: base.trim_end_matches('/').into(),
            name,
            token,
        }
    }
    fn url(&self) -> String {
        format!("{}/{}", self.base, self.name)
    }
    fn request(&self, r: RequestBuilder) -> RequestBuilder {
        if let Some(token) = &self.token {
            r.bearer_auth(token)
        } else {
            r
        }
    }
    fn send_create(&self, payload: &Value) -> Result<Value> {
        let pool = PermitPool::Control;
        let semantics = RequestSemantics::UnknownOutcome;
        let deadline = self.aimd.deadline();
        let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
        let remaining = self.aimd.remaining(deadline);
        if remaining.is_zero() {
            permit.record_timeout();
            return Err(crate::error::failure(AimdError::DeadlineExceeded {
                pool,
                semantics,
                detail: format!("catalog POST {}", self.base),
            }));
        }
        let response = match self
            .request(
                self.client
                    .post(&self.base)
                    .json(payload)
                    .timeout(remaining),
            )
            .send()
        {
            Ok(resp) => resp,
            Err(err) => {
                if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                    permit.record_timeout();
                    return Err(crate::error::transport_failure(
                        AimdError::DeadlineExceeded {
                            pool,
                            semantics,
                            detail: format!("catalog POST {}: {err}", self.base),
                        },
                        err,
                    ));
                }
                permit.release();
                return Err(crate::error::transport_failure(
                    AimdError::UnknownOutcome {
                        pool,
                        status: None,
                        detail: format!("catalog POST {}: {err}", self.base),
                    },
                    err,
                ));
            }
        };
        let status = response.status();
        let code = status.as_u16();
        if S3AimdLimiter::is_throttle_status(code) {
            let _ = permit.record_throttle(0, parse_retry_after(&response));
            return Err(crate::error::failure(AimdError::UnknownOutcome {
                pool,
                status: Some(code),
                detail: format!("catalog POST {} throttled with HTTP {code}", self.base),
            }));
        }
        if code != 200 {
            permit.release();
            bail!(IcebergError::new(format!(
                "catalog request failed: {status}"
            )))
        }
        let result = catalog_json(response);
        if result.is_ok() {
            permit.record_success();
        } else {
            permit.release();
        }
        result
    }
    fn load_metadata(&self) -> Result<(Value, Option<String>)> {
        let pool = PermitPool::Control;
        let semantics = RequestSemantics::Idempotent;
        let deadline = self.aimd.deadline();
        let mut attempt = 0usize;
        loop {
            let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
            let remaining = self.aimd.remaining(deadline);
            if remaining.is_zero() {
                permit.record_timeout();
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool,
                    semantics,
                    detail: format!("catalog GET {}", self.url()),
                }));
            }
            let r = match self
                .request(
                    self.client
                        .get(self.url())
                        .header("Cache-Control", "no-cache")
                        .timeout(remaining),
                )
                .send()
            {
                Ok(resp) => resp,
                Err(err) => {
                    if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                        permit.record_timeout();
                        return Err(crate::error::transport_failure(
                            AimdError::DeadlineExceeded {
                                pool,
                                semantics,
                                detail: format!("catalog GET {}: {err}", self.url()),
                            },
                            err,
                        ));
                    }
                    permit.release();
                    if attempt < self.aimd.config().max_idempotent_retries {
                        let backoff = self.aimd.backoff_duration(attempt, None);
                        let remaining = self.aimd.remaining(deadline);
                        if remaining.is_zero() || backoff >= remaining {
                            self.aimd.record_timeout_counter(pool);
                            return Err(crate::error::transport_failure(
                                AimdError::DeadlineExceeded {
                                    pool,
                                    semantics,
                                    detail: format!("catalog GET {} retry: {err}", self.url()),
                                },
                                err,
                            ));
                        }
                        if !self.aimd.sleep_backoff(backoff) {
                            return Err(crate::error::failure(err));
                        }
                        attempt += 1;
                        continue;
                    }
                    return Err(crate::error::failure(err));
                }
            };
            let status = r.status();
            let code = status.as_u16();
            if S3AimdLimiter::is_throttle_status(code) {
                let retry_after = parse_retry_after(&r);
                drop(r);
                let backoff = permit.record_throttle(attempt, retry_after);
                if attempt >= self.aimd.config().max_idempotent_retries {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                let remaining = self.aimd.remaining(deadline);
                if remaining.is_zero() || backoff >= remaining {
                    self.aimd.record_timeout_counter(pool);
                    return Err(crate::error::failure(AimdError::DeadlineExceeded {
                        pool,
                        semantics,
                        detail: format!("catalog GET {} backoff after HTTP {code}", self.url()),
                    }));
                }
                if !self.aimd.sleep_backoff(backoff) {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                attempt += 1;
                continue;
            }
            if code == 404 {
                permit.record_success();
                return Ok((Value::Null, None));
            }
            if code != 200 {
                permit.release();
                bail!(IcebergError::new(format!(
                    "catalog metadata status {status}"
                )));
            }
            let mut result = match catalog_json(r) {
                Ok(v) => v,
                Err(err) => {
                    permit.release();
                    return Err(err);
                }
            };
            permit.record_success();
            ensure!(
                result["metadata"].is_object(),
                IcebergError::new("missing table metadata")
            );
            let location = result["metadata-location"].as_str().map(str::to_owned);
            return Ok((result["metadata"].take(), location));
        }
    }
    fn metadata(&self) -> Result<Value> {
        Ok(self.load_metadata()?.0)
    }
}
impl IcebergCatalog for RestCatalog {
    fn retention(&self) -> Option<crate::Retention> {
        self.retention
    }
    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    fn load(&self) -> Result<Option<State>> {
        let meta = self.metadata()?;
        self.acquire(current(&meta))?;
        load_state(self.store.as_ref(), &meta)
    }
    fn historical(&self, id: u64) -> Result<Option<State>> {
        self.acquire(id)?;
        historical(self.store.as_ref(), &self.metadata()?, id)
    }
    fn metadata(&self) -> Result<Value> {
        self.metadata()
    }
    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        self.load_metadata()
    }
    fn prepare(&self, s: &State) -> Result<()> {
        let meta = self.metadata()?;
        if meta.is_null() {
            self.send_create(&rest_create_table_payload(&self.name, self.store.root(), s))?;
        } else {
            check_postberg_ownership(&self.name, &meta)?;
        }
        Ok(())
    }
    fn submit(&self, body: &Value) -> Result<()> {
        let pool = PermitPool::Control;
        let semantics = RequestSemantics::UnknownOutcome;
        let deadline = self.aimd.deadline();
        let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
        let remaining = self.aimd.remaining(deadline);
        if remaining.is_zero() {
            permit.record_timeout();
            return Err(crate::error::failure(AimdError::DeadlineExceeded {
                pool,
                semantics,
                detail: format!("catalog POST {}", self.url()),
            }));
        }
        let response = match self
            .request(self.client.post(self.url()).json(body).timeout(remaining))
            .send()
        {
            Ok(resp) => resp,
            Err(err) => {
                if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                    permit.record_timeout();
                    return Err(crate::error::transport_failure(
                        AimdError::DeadlineExceeded {
                            pool,
                            semantics,
                            detail: format!("catalog POST {}: {err}", self.url()),
                        },
                        err,
                    ));
                }
                permit.release();
                return Err(crate::error::transport_failure(
                    AimdError::UnknownOutcome {
                        pool,
                        status: None,
                        detail: format!("catalog POST {}: {err}", self.url()),
                    },
                    err,
                ));
            }
        };
        let status = response.status();
        let code = status.as_u16();
        if S3AimdLimiter::is_throttle_status(code) {
            // Never blindly retry a catalog commit POST on 503/429 (RFC §4.5).
            let _ = permit.record_throttle(0, parse_retry_after(&response));
            return Err(crate::error::failure(AimdError::UnknownOutcome {
                pool,
                status: Some(code),
                detail: format!("catalog commit throttled with HTTP {code}"),
            }));
        }
        let result = submitted(response, body);
        if result.is_ok() {
            permit.record_success();
        } else {
            permit.release();
        }
        result
    }
}
fn requirements(meta: &Value, expected: u64) -> Value {
    json!([
        {"type":"assert-table-uuid","uuid":meta["table-uuid"]},
        {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":(expected!=0).then_some(expected)},
        {"type":"assert-current-schema-id","current-schema-id":meta["current-schema-id"]},
        {"type":"assert-default-spec-id","default-spec-id":meta["default-spec-id"]},
        {"type":"assert-default-sort-order-id","default-sort-order-id":meta["default-sort-order-id"]},
        {"type":"assert-last-assigned-field-id","last-assigned-field-id":meta["last-column-id"]},
        {"type":"assert-last-assigned-partition-id","last-assigned-partition-id":meta["last-partition-id"]}
    ])
}

/// Build a conditional Iceberg catalog update that expires unreferenced historical snapshots.
pub fn expire_snapshots_request(meta: &Value, snapshot_ids: &[u64]) -> Result<Value> {
    validate_descriptor(meta)?;
    check_postberg_ownership(meta["location"].as_str().unwrap_or("<unknown>"), meta)?;
    ensure!(
        !snapshot_ids.is_empty(),
        IcebergError::new("empty snapshot expiration list")
    );
    let head_id = current(meta);
    let mut protected = std::collections::BTreeSet::new();
    if head_id != 0 {
        protected.insert(head_id);
    }
    for reference in meta["refs"]
        .as_object()
        .into_iter()
        .flat_map(|refs| refs.values())
    {
        if let Some(id) = reference["snapshot-id"].as_u64() {
            protected.insert(id);
        }
    }
    ensure!(
        snapshot_ids.iter().all(|id| !protected.contains(id)),
        IcebergError::new("cannot expire a referenced snapshot")
    );
    let mut updates = vec![json!({"action": "remove-snapshots", "snapshot-ids": snapshot_ids})];
    if let Some(stamp) = postberg_stamp_update(meta) {
        updates.push(stamp);
    }
    Ok(json!({
        "requirements": requirements(meta, head_id),
        "updates": updates
    }))
}

pub fn commit_request(
    store: &dyn Store,
    meta: &Value,
    expected: u64,
    s: &State,
    operation: &str,
) -> Result<Value> {
    stage(store, meta, expected, s, operation, false)
}
fn max_schema_field_id(node: &Value) -> u64 {
    match node {
        Value::Object(map) => {
            let mut max_id = 0u64;
            for key in ["id", "element-id", "key-id", "value-id"] {
                if let Some(id) = map.get(key).and_then(Value::as_u64) {
                    max_id = max_id.max(id);
                }
            }
            for child in ["fields", "type", "element", "key", "value"] {
                if let Some(v) = map.get(child) {
                    max_id = max_id.max(max_schema_field_id(v));
                }
            }
            max_id
        }
        Value::Array(items) => items.iter().map(max_schema_field_id).max().unwrap_or(0),
        _ => 0,
    }
}

fn stage(
    store: &dyn Store,
    meta: &Value,
    expected: u64,
    s: &State,
    operation: &str,
    cache: bool,
) -> Result<Value> {
    crate::validate_capacity(s)?;
    ensure!(
        s.partitions.is_empty(),
        IcebergError::new("partitioned publication requires a matching writer")
    );
    validate_descriptor(meta)?;
    check_postberg_ownership(meta["location"].as_str().unwrap_or("<unknown>"), meta)?;
    ensure!(
        head(meta)? == (expected != 0).then_some(expected),
        IcebergError::new("catalog CAS conflict")
    );
    ensure!(
        meta["format-version"] == s.version
            && meta["location"]
                .as_str()
                .map(|loc| loc.trim_end_matches('/'))
                == Some(store.root()),
        IcebergError::new("catalog format or location mismatch")
    );
    ensure!(
        (s.version != 3 || meta["next-row-id"].as_u64() == s.first_row)
            && meta["last-sequence-number"].as_u64() == s.sequence.checked_sub(1),
        IcebergError::new("catalog lineage or partition mismatch")
    );
    // Never reuse an earlier schema ID after DROP COLUMN: Iceberg v2/v3 writer
    // validation requires every new schema ID to remain strictly monotonic and
    // >= every dropped field's introduction schema ID. Keep the current schema
    // ID only when the active schema itself is unchanged.
    let schemas = meta["schemas"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing schemas"))?;
    let current_schema = schemas
        .iter()
        .find(|schema| schema["schema-id"] == meta["current-schema-id"]);
    let unchanged = current_schema.is_some_and(|schema| {
        schema["fields"] == s.schema["fields"]
            && schema["identifier-field-ids"] == s.schema["identifier-field-ids"]
    });
    for f in s.files.values() {
        ensure!(
            crate::owned_path(store.root(), &f.path)
                && f.delete
                    .as_ref()
                    .is_none_or(|d| crate::owned_path(store.root(), &d.path)),
            IcebergError::new("file outside destination prefix")
        );
    }
    for (path, positions) in &s.additional_positions {
        ensure!(
            s.files
                .values()
                .any(|f| &f.path == path && f.delete.as_ref().is_some_and(|d| d.length == 0))
                && positions.iter().all(|d| d.length == 0
                    && crate::owned_path(store.root(), &d.path)
                    && (s.version != 3 || d.snapshot != s.id)),
            IcebergError::new("invalid additional position deletes")
        );
    }
    let mut resolved = s.clone();
    if s.version == 3 {
        ensure!(
            s.files.values().all(|f| f.first_row.is_some()
                && f.delete
                    .as_ref()
                    .is_none_or(|d| d.length != 0 || d.snapshot != s.id)),
            IcebergError::new(
                "unassigned v3 lineage requires M2-B migration or invalid new position delete"
            )
        );
    }
    let mut updates = vec![];
    if unchanged {
        resolved.schema["schema-id"] = meta["current-schema-id"].clone();
    } else {
        let next = schemas
            .iter()
            .filter_map(|schema| schema["schema-id"].as_u64())
            .max()
            .ok_or_raise(|| IcebergError::new("missing schema ID"))?
            .checked_add(1)
            .ok_or_raise(|| IcebergError::new("schema ID overflow"))?;
        let prev_last = meta["last-column-id"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing last-column-id"))?;
        let state_last = u64::try_from(s.last_column)
            .or_raise(|| IcebergError::new("invalid last-column-id"))?;
        let next_last = prev_last
            .max(state_last)
            .max(max_schema_field_id(&resolved.schema));
        resolved.last_column =
            i32::try_from(next_last).or_raise(|| IcebergError::new("last-column-id overflow"))?;
        resolved.schema["schema-id"] = json!(next);
        updates.push(
            json!({"action":"add-schema","schema":resolved.schema,"last-column-id":next_last}),
        );
        updates.push(json!({"action":"set-current-schema","schema-id":-1}));
    }
    let parent_snap = (expected != 0)
        .then(|| {
            meta["snapshots"]
                .as_array()
                .and_then(|snaps| snaps.iter().find(|sn| sn["snapshot-id"] == expected))
        })
        .flatten();
    let snap = snapshot(
        store,
        meta,
        parent_snap,
        expected,
        &resolved,
        operation,
        cache,
    )?;
    updates.push(json!({"action":"add-snapshot","snapshot":snap}));
    updates.push(
        json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":s.id}),
    );
    retain_history(meta, &mut updates, s)?;
    if let Some(stamp) = postberg_stamp_update(meta) {
        updates.push(stamp);
    }
    let requirements = requirements(meta, expected);
    Ok(json!({"requirements":requirements,"updates":updates}))
}

/// Validated per-snapshot retention metadata extracted from table metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotRetentionInfo {
    pub id: u64,
    pub parent_id: Option<u64>,
    pub sequence_number: u64,
    pub timestamp_ms: u64,
}

/// Validate historical snapshot retention fields and compute the set of
/// snapshot IDs protected by table refs, including Iceberg branch-level
/// `min-snapshots-to-keep` and `max-snapshot-age-ms` policies.
///
/// Fails closed if any historical snapshot is missing or has malformed
/// `snapshot-id`, `sequence-number`, `timestamp-ms`, or `parent-snapshot-id`,
/// or if any branch reference carries malformed retention settings.
pub fn snapshot_retention_graph(
    meta: &Value,
    now_ms: u64,
) -> Result<(
    BTreeMap<u64, SnapshotRetentionInfo>,
    std::collections::BTreeSet<u64>,
)> {
    let snapshots = meta["snapshots"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing snapshots"))?;
    let mut graph = BTreeMap::new();
    for snap in snapshots {
        let id = snap["snapshot-id"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= i64::MAX as u64)
            .ok_or_raise(|| IcebergError::new("invalid snapshot ID"))?;
        let sequence_number = snap["sequence-number"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing or invalid snapshot sequence-number"))?;
        let timestamp_ms = snap["timestamp-ms"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing or invalid snapshot timestamp-ms"))?;
        let parent_id = match snap.get("parent-snapshot-id") {
            None | Some(Value::Null) => None,
            Some(v) if *v == -1 => None,
            Some(v) => Some(
                v.as_u64()
                    .filter(|n| *n > 0 && *n <= i64::MAX as u64)
                    .ok_or_raise(|| IcebergError::new("invalid parent-snapshot-id"))?,
            ),
        };
        graph.insert(
            id,
            SnapshotRetentionInfo {
                id,
                parent_id,
                sequence_number,
                timestamp_ms,
            },
        );
    }

    let mut protected = std::collections::BTreeSet::new();
    if let Some(head_id) = head(meta)? {
        protected.insert(head_id);
    }
    if let Some(refs) = meta["refs"].as_object() {
        for (ref_name, reference) in refs {
            let ref_snap = reference["snapshot-id"]
                .as_u64()
                .filter(|n| *n > 0 && *n <= i64::MAX as u64)
                .ok_or_raise(|| IcebergError::new(format!("invalid ref {ref_name}")))?;
            protected.insert(ref_snap);
            let ref_type = reference["type"]
                .as_str()
                .ok_or_raise(|| IcebergError::new(format!("missing ref type for {ref_name}")))?;
            if ref_type == "branch" {
                let min_keep = match reference.get("min-snapshots-to-keep") {
                    None | Some(Value::Null) => 1u64,
                    Some(v) => v
                        .as_u64()
                        .ok_or_raise(|| {
                            IcebergError::new(format!(
                                "invalid min-snapshots-to-keep on branch {ref_name}"
                            ))
                        })?
                        .max(1),
                };
                let max_age_ms = match reference.get("max-snapshot-age-ms") {
                    None | Some(Value::Null) => 0u64,
                    Some(v) => v.as_u64().ok_or_raise(|| {
                        IcebergError::new(format!(
                            "invalid max-snapshot-age-ms on branch {ref_name}"
                        ))
                    })?,
                };
                // Walk the branch's ancestry to retain its min-snapshots-to-keep
                // and max-snapshot-age-ms window.
                let mut cursor = Some(ref_snap);
                let mut depth = 0u64;
                let mut visited = std::collections::BTreeSet::new();
                while let Some(id) = cursor {
                    if !visited.insert(id) {
                        bail!(IcebergError::new("cycle in snapshot ancestry"));
                    }
                    let Some(info) = graph.get(&id) else {
                        break;
                    };
                    if depth < min_keep
                        || (max_age_ms > 0 && now_ms.saturating_sub(info.timestamp_ms) < max_age_ms)
                    {
                        protected.insert(id);
                    }
                    depth = depth.saturating_add(1);
                    if depth >= min_keep && max_age_ms == 0 {
                        break;
                    }
                    cursor = info.parent_id;
                }
            }
        }
    }
    Ok((graph, protected))
}

// M2-A has one managed writer and one unresolved proposal per table.
// Its parent is the current head. Expire older owned metadata in that
// same conditional commit, never delete files or move any other ref.
fn retain_history(meta: &Value, updates: &mut Vec<Value>, state: &State) -> Result<()> {
    const HEADROOM: usize = METADATA_LIMIT / 2;
    let mut size = serde_json::to_vec(meta)
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?
        .len();
    if !state.catalog_retention && size > HEADROOM / 2 {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or_raise(|| IcebergError::new("invalid system time"))?
            .as_millis() as u64;
        let sequence = meta["last-sequence-number"]
            .as_u64()
            .ok_or_raise(|| IcebergError::new("missing sequence"))?;
        let (graph, mut pinned) = snapshot_retention_graph(meta, now_ms)?;
        pinned.extend(state.pinned.iter().copied());
        let policy = state.expire_policy.unwrap_or(crate::ExpirePolicy {
            min_snapshots_to_keep: 1,
            max_snapshot_age_ms: 0,
        });
        // This commit adds 1 new snapshot, so protect the newest `min_snapshots_to_keep - 1`
        // existing snapshots plus any snapshot younger than `max_snapshot_age_ms`.
        let mut ordered: Vec<(u64, u64, u64)> = graph
            .values()
            .map(|s| (s.sequence_number, s.timestamp_ms, s.id))
            .collect();
        ordered.sort_unstable_by(|a, b| b.cmp(a));
        let keep_existing =
            usize::try_from(policy.min_snapshots_to_keep.saturating_sub(1)).unwrap_or(usize::MAX);
        for (idx, &(_, ts, id)) in ordered.iter().enumerate() {
            if idx < keep_existing
                || (policy.max_snapshot_age_ms > 0
                    && now_ms.saturating_sub(ts) < policy.max_snapshot_age_ms)
            {
                pinned.insert(id);
            }
        }
        let mut expired = vec![];
        for snap in meta["snapshots"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing snapshots"))?
        {
            let id = snap["snapshot-id"]
                .as_u64()
                .ok_or_raise(|| IcebergError::new("invalid snapshot ID"))?;
            let snap_seq = graph
                .get(&id)
                .ok_or_raise(|| IcebergError::new("missing snapshot retention info"))?
                .sequence_number;
            if !pinned.contains(&id)
                && snap_seq < sequence.saturating_sub(1)
                && snap["summary"]["postberg.slot"] == state.slot
                && snap["summary"]["postberg.manifest-list-sha256"].is_string()
            {
                expired.push(id);
                size -= serde_json::to_vec(snap)
                    .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?
                    .len();
            }
        }
        if !expired.is_empty() {
            updates.push(json!({"action":"remove-snapshots","snapshot-ids":expired}));
        }
    }
    ensure!(
        size + serde_json::to_vec(&updates)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?
            .len()
            <= HEADROOM,
        IcebergError::new("retained catalog metadata exceeds safe recovery capacity")
    );
    Ok(())
}

#[test]
fn structured_rest_disposition() -> Result<()> {
    let valid =
        json!({"error":{"code":409,"message":"requirement failed","type":"CommitFailedException"}});
    let bytes = serde_json::to_vec(&valid)
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
    assert!(definitive_error(&bytes[..], 409)?);
    assert!(!definitive_error(&bytes[..], 403)?);
    assert!(definitive_error(&vec![b' '; 65537][..], 409).is_err());
    Ok(())
}

#[test]
fn local_version_hint_is_bounded() -> Result<()> {
    let tmp = tempfile::tempdir().or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let catalog = LocalFsCatalog::new(tmp.path())?;
    std::fs::write(
        catalog.dir.join("version-hint.text"),
        format!("1{}", " ".repeat(32)),
    )
    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    assert!(
        catalog
            .metadata()
            .unwrap_err()
            .to_string()
            .contains("read limit")
    );
    Ok(())
}

#[test]
fn expire_snapshots_request_validates_protected_refs_and_removes_old_snapshots() -> Result<()> {
    let dir = tempfile::tempdir().or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let catalog = LocalFsCatalog::new(dir.path())?;
    let mut state = State {
        version: 2,
        slot: "slot".into(),
        schema: json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}],
            "identifier-field-ids": [1]
        }),
        last_column: 1,
        ..Default::default()
    };
    catalog.prepare(&state)?;
    let mut prev = 0;
    let mut snap_ids = Vec::new();
    for seq in 1..=4u64 {
        state = state.successor();
        state.lsn = seq * 10;
        state.allocate(&catalog.metadata()?)?;
        catalog.commit(prev, &state, "append")?;
        prev = state.id;
        snap_ids.push(state.id);
    }
    let (meta, loc) = catalog.metadata_with_location()?;
    assert!(
        loc.as_deref()
            .is_some_and(|p| p.ends_with("v4.metadata.json"))
    );
    // Current head cannot be expired.
    assert!(expire_snapshots_request(&meta, &[snap_ids[3]]).is_err());
    // Older snapshots can be expired via conditional remove-snapshots commit.
    let req = expire_snapshots_request(&meta, &snap_ids[..2])?;
    catalog.submit(&req)?;
    let updated = catalog.metadata()?;
    let remaining: Vec<u64> = updated["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(remaining, snap_ids[2..]);
    Ok(())
}
