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

//! Serverless S3-CAS Iceberg catalog (`iceberg-s3`) backed by
//! `goose-iceberg-catalog`'s [`goose_iceberg_catalog::S3CasCatalog`].
//!
//! Stores namespace markers under `<warehouse>/_catalog/namespaces/...` and
//! per-table JSON pointers under `<warehouse>/_catalog/tables/...` using S3
//! conditional writes (`If-None-Match: *` and `If-Match: <etag>`), requiring no
//! external REST or Glue catalog server.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use exn::ResultExt;
use exn::bail;
use exn::ensure;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::Catalog as GooseCatalog;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::Conflict;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog as InnerS3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::S3CasTableHandle;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_table_write;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::TableMetadata;
use serde_json::Value;

use crate::CatalogRejection;
use crate::IcebergCatalog;
use crate::IcebergError;
use crate::METADATA_LIMIT;
use crate::PermitPool;
use crate::PreconditionConflict;
use crate::Result;
use crate::S3AimdLimiter;
use crate::S3Store;
use crate::State;
use crate::Store;
use crate::catalog::apply_catalog_updates;
use crate::catalog::current;
use crate::catalog::historical;
use crate::catalog::initial_table_metadata;
use crate::catalog::load_state;
use crate::error::find_error;

/// Configuration for a serverless `iceberg-s3` catalog table destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3CasConfig {
    /// Warehouse root URI (for example `s3://my-bucket/warehouse`).
    pub warehouse: String,
    /// Namespace name (single level like `public`, or dot-separated like `analytics.prod`).
    pub namespace: String,
    /// Table name inside `namespace`.
    pub table: String,
    /// Optional custom S3 endpoint (omit for AWS S3).
    pub endpoint: Option<String>,
    /// Optional AWS region (resolved from the AWS environment/profile chain when omitted).
    pub region: Option<String>,
    /// Optional AWS profile name.
    pub aws_profile: Option<String>,
}

fn cas_io_concurrency() -> usize {
    (crate::effective_cpus() * 4).clamp(8, 32)
}

struct StoreCasAdapter(Arc<dyn Store>);

impl ObjectIO for StoreCasAdapter {
    fn validate_object_path(&self, path: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            crate::owned_path(self.0.root(), path),
            "object path outside warehouse root: {path}"
        );
        Ok(())
    }

    fn get(&self, path: &str) -> anyhow::Result<Vec<u8>> {
        self.0
            .get_uncached(path, METADATA_LIMIT)
            .map(|b| b.to_vec())
            .map_err(|e| anyhow::anyhow!("{e}"))
    }

    fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let mut groups = BTreeMap::<&str, Vec<usize>>::new();
        for (index, &path) in paths.iter().enumerate() {
            groups.entry(path).or_default().push(index);
        }
        let unique: Vec<(&str, Vec<usize>)> = groups.into_iter().collect();
        let mut results = vec![Vec::new(); paths.len()];
        if unique.len() == 1 {
            let (path, indices) = &unique[0];
            let bytes = self.get(path)?;
            for &index in &indices[1..] {
                results[index] = bytes.clone();
            }
            results[indices[0]] = bytes;
            return Ok(results);
        }
        let workers = cas_io_concurrency().min(unique.len());
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let first_err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
        let fetched: Vec<Mutex<Option<Vec<u8>>>> =
            (0..unique.len()).map(|_| Mutex::new(None)).collect();
        let run_worker = || {
            while !failed.load(Ordering::Acquire) {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                if idx >= unique.len() {
                    break;
                }
                match self.get(unique[idx].0) {
                    Ok(bytes) => {
                        *fetched[idx].lock().unwrap_or_else(|e| e.into_inner()) = Some(bytes);
                    }
                    Err(err) => {
                        failed.store(true, Ordering::Release);
                        let mut slot = first_err.lock().unwrap_or_else(|e| e.into_inner());
                        if slot.is_none() {
                            *slot = Some(err);
                        }
                        break;
                    }
                }
            }
        };
        std::thread::scope(|scope| {
            for _ in 1..workers {
                // Fall back to fewer workers (down to inline execution on this thread)
                // if OS thread creation hits process limits.
                if std::thread::Builder::new()
                    .spawn_scoped(scope, run_worker)
                    .is_err()
                {
                    break;
                }
            }
            run_worker();
        });
        if let Some(err) = first_err.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(err);
        }
        for ((_, indices), slot) in unique.into_iter().zip(fetched) {
            let bytes = slot
                .into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .ok_or_else(|| anyhow::anyhow!("incomplete object batch"))?;
            for &index in &indices[1..] {
                results[index] = bytes.clone();
            }
            results[indices[0]] = bytes;
        }
        Ok(results)
    }

    fn put(&self, path: &str, bytes: &[u8]) -> anyhow::Result<()> {
        self.0
            .put(path, bytes.to_vec())
            .map_err(|e| anyhow::anyhow!("{e}"))
    }
}

impl CasObjectStore for StoreCasAdapter {
    fn get_with_etag(&self, path: &str) -> anyhow::Result<Option<VersionedObject>> {
        self.0
            .get_with_etag(path, METADATA_LIMIT)
            .map(|opt| {
                opt.map(|(bytes, etag)| VersionedObject {
                    bytes: bytes.to_vec(),
                    etag,
                })
            })
            .map_err(|e| anyhow::anyhow!("{e}"))
    }

    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
        match self.0.put_if_none_match(path, bytes.to_vec()) {
            Ok(etag) => Ok(ConditionalWrite::Written { etag }),
            Err(err) if find_error::<PreconditionConflict>(&err).is_some() => {
                Ok(ConditionalWrite::PreconditionFailed)
            }
            Err(err) => Err(anyhow::anyhow!("{err}")),
        }
    }

    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> anyhow::Result<ConditionalWrite> {
        match self.0.put_if_match(path, bytes.to_vec(), expected_etag) {
            Ok(etag) => Ok(ConditionalWrite::Written { etag }),
            Err(err) if find_error::<PreconditionConflict>(&err).is_some() => {
                Ok(ConditionalWrite::PreconditionFailed)
            }
            Err(err) => Err(anyhow::anyhow!("{err}")),
        }
    }

    fn delete(&self, path: &str) -> anyhow::Result<()> {
        self.0.delete(path).map_err(|e| anyhow::anyhow!("{e}"))
    }

    fn delete_many(&self, keys: &[String]) -> std::result::Result<(), S3CasError> {
        if keys.is_empty() {
            return Ok(());
        }
        let unique: Vec<&str> = keys
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if unique.len() == 1 {
            return self.delete(unique[0]).map_err(S3CasError::from);
        }
        let workers = cas_io_concurrency().min(unique.len());
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let first_err: Mutex<Option<S3CasError>> = Mutex::new(None);
        let run_worker = || {
            while !failed.load(Ordering::Acquire) {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                if idx >= unique.len() {
                    break;
                }
                if let Err(err) = self.delete(unique[idx]) {
                    failed.store(true, Ordering::Release);
                    let mut slot = first_err.lock().unwrap_or_else(|e| e.into_inner());
                    if slot.is_none() {
                        *slot = Some(S3CasError::from(err));
                    }
                    break;
                }
            }
        };
        std::thread::scope(|scope| {
            for _ in 1..workers {
                if std::thread::Builder::new()
                    .spawn_scoped(scope, run_worker)
                    .is_err()
                {
                    break;
                }
            }
            run_worker();
        });
        if let Some(err) = first_err.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(err);
        }
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        self.0
            .list_prefix(prefix)
            .map_err(|e| anyhow::anyhow!("{e}"))
    }
}

/// Serverless Iceberg catalog publishing directly to S3 via conditional CAS pointers.
pub struct S3CasCatalog {
    retention: Option<crate::Retention>,
    catalog: InnerS3CasCatalog,
    handle: S3CasTableHandle,
    ident: TableIdent,
    table_store: Arc<dyn Store>,
}

impl S3CasCatalog {
    /// Open an `iceberg-s3` table handle using an isolated [`S3AimdLimiter`].
    pub fn new(config: &S3CasConfig) -> Result<Self> {
        Self::with_aimd(config, Arc::new(S3AimdLimiter::default()))
    }

    /// Open an `iceberg-s3` table handle sharing `aimd` across table data and catalog writes.
    pub fn with_aimd(config: &S3CasConfig, aimd: Arc<S3AimdLimiter>) -> Result<Self> {
        let warehouse = config.warehouse.trim().trim_end_matches('/');
        ensure!(
            warehouse.starts_with("s3://"),
            IcebergError::new("iceberg-s3 warehouse must be an s3:// URI")
        );
        let warehouse_store = Arc::new(
            S3Store::from_options(
                config.endpoint.as_deref(),
                config.region.as_deref(),
                config.aws_profile.as_deref(),
                warehouse,
            )?
            .with_aimd(aimd.clone())
            .with_default_pool(PermitPool::Control),
        );
        let endpoint = config.endpoint.clone();
        let region = config.region.clone();
        let profile = config.aws_profile.clone();
        Self::from_stores(
            warehouse,
            &config.namespace,
            &config.table,
            warehouse_store,
            move |table_location| {
                Ok(Arc::new(
                    S3Store::from_options(
                        endpoint.as_deref(),
                        region.as_deref(),
                        profile.as_deref(),
                        table_location,
                    )?
                    .with_aimd(aimd),
                ))
            },
        )
    }

    /// Construct an `iceberg-s3` table handle over caller-supplied [`Store`] backends
    /// (useful for in-memory, local filesystem, or custom HTTP mock S3 tests).
    pub fn from_stores(
        warehouse: &str,
        namespace: &str,
        table: &str,
        warehouse_store: Arc<dyn Store>,
        make_table_store: impl FnOnce(&str) -> Result<Arc<dyn Store>>,
    ) -> Result<Self> {
        let ns = parse_namespace(namespace)?;
        let ident = TableIdent::new(ns, table).map_err(|e| {
            exn::Exn::new(IcebergError::new(format!(
                "invalid iceberg-s3 table identifier: {e}"
            )))
        })?;
        let cas_store: Arc<dyn CasObjectStore> = Arc::new(StoreCasAdapter(warehouse_store));
        let catalog = InnerS3CasCatalog::new(warehouse, cas_store).map_err(|e| {
            exn::Exn::new(IcebergError::new(format!(
                "invalid iceberg-s3 warehouse: {e}"
            )))
        })?;
        let table_location = catalog.default_table_location(&ident).map_err(|e| {
            exn::Exn::new(IcebergError::new(format!(
                "failed to compute table location: {e}"
            )))
        })?;
        let handle = catalog
            .table_handle(ident.clone(), &table_location)
            .map_err(|e| {
                exn::Exn::new(IcebergError::new(format!(
                    "failed to open table handle: {e}"
                )))
            })?
            .with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
        let table_store = make_table_store(&table_location)?;
        Ok(Self {
            retention: None,
            catalog,
            handle,
            ident,
            table_store,
        })
    }

    /// Attach a retention attestation policy to this catalog handle.
    pub fn governed(mut self, policy: Option<crate::Retention>) -> Self {
        self.retention = policy;
        self
    }

    /// Return the normalized warehouse root URI.
    pub fn warehouse(&self) -> &str {
        self.catalog.warehouse()
    }

    /// Return the physical table root URI under the warehouse.
    pub fn table_location(&self) -> &str {
        self.handle.location()
    }

    /// Return the underlying [`goose_iceberg_catalog::S3CasCatalog`].
    pub fn inner(&self) -> &InnerS3CasCatalog {
        &self.catalog
    }

    fn ensure_namespace(&self) -> Result<()> {
        let levels = self.ident.namespace.levels();
        for depth in 1..=levels.len() {
            let prefix = Namespace::new(levels[..depth].to_vec())
                .map_err(|e| exn::Exn::new(IcebergError::new(format!("invalid namespace: {e}"))))?;
            match self.catalog.create_namespace(&prefix, BTreeMap::new()) {
                Ok(_) => {}
                Err(err)
                    if matches!(
                        err.downcast_ref::<S3CasError>(),
                        Some(S3CasError::NamespaceAlreadyExists(_))
                    ) => {}
                Err(err) => {
                    bail!(IcebergError::new(format!(
                        "failed to create iceberg-s3 namespace {prefix}: {err}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn load_table_metadata(&self) -> Result<(Value, Option<String>)> {
        match self.catalog.load_table(&self.ident) {
            Ok(loaded) => {
                let meta: Value = serde_json::from_slice(&loaded.raw_metadata)
                    .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
                Ok((meta, Some(loaded.pointer.metadata_location)))
            }
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                Ok((Value::Null, None))
            }
            Err(err) => bail!(IcebergError::new(format!(
                "failed to load iceberg-s3 table {}: {err}",
                self.ident
            ))),
        }
    }
}

impl IcebergCatalog for S3CasCatalog {
    fn retention(&self) -> Option<crate::Retention> {
        self.retention
    }

    fn store(&self) -> Arc<dyn Store> {
        self.table_store.clone()
    }

    fn prepare(&self, initial: &State) -> Result<()> {
        self.ensure_namespace()?;
        match self.catalog.load_table(&self.ident) {
            Ok(loaded) => {
                check_managed_table_write(
                    &self.ident.to_string(),
                    &loaded.metadata,
                    self.handle.write_origin(),
                )
                .map_err(crate::error::failure)?;
                return Ok(());
            }
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) => {}
            Err(err) => {
                bail!(IcebergError::new(format!(
                    "failed to load iceberg-s3 table {}: {err}",
                    self.ident
                )));
            }
        }
        let meta = initial_table_metadata(self.table_store.root(), initial)?;
        let bytes = serde_json::to_vec(&meta)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        ensure!(
            bytes.len() <= METADATA_LIMIT,
            IcebergError::new("catalog metadata capacity exceeded")
        );
        match self.handle.compare_and_swap(None, &bytes) {
            Ok(_) => Ok(()),
            Err(err) => {
                if let Some(catalog_err) = err.downcast_ref::<CatalogError>() {
                    return Err(crate::error::failure(catalog_err.clone()));
                }
                if err.is::<Conflict>() {
                    // Another writer created the table concurrently; confirm it is visible
                    // and not owned by another manager.
                    let loaded = self.catalog.load_table(&self.ident).map_err(|e| {
                        exn::Exn::new(IcebergError::new(format!(
                            "failed to reload table after create race: {e}"
                        )))
                    })?;
                    check_managed_table_write(
                        &self.ident.to_string(),
                        &loaded.metadata,
                        self.handle.write_origin(),
                    )
                    .map_err(crate::error::failure)?;
                    return Ok(());
                }
                bail!(IcebergError::new(format!(
                    "failed to initialize iceberg-s3 table {}: {err}",
                    self.ident
                )))
            }
        }
    }

    fn load(&self) -> Result<Option<State>> {
        let meta = self.metadata()?;
        self.acquire(current(&meta))?;
        load_state(self.table_store.as_ref(), &meta)
    }

    fn historical(&self, id: u64) -> Result<Option<State>> {
        self.acquire(id)?;
        historical(self.table_store.as_ref(), &self.metadata()?, id)
    }

    fn metadata(&self) -> Result<Value> {
        Ok(self.load_table_metadata()?.0)
    }

    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        self.load_table_metadata()
    }

    fn submit(&self, body: &Value) -> Result<()> {
        let loaded = match self.catalog.load_table(&self.ident) {
            Ok(loaded) => loaded,
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                return Err(crate::error::failure(CatalogRejection(format!(
                    "table {} not found",
                    self.ident
                ))));
            }
            Err(err) => {
                bail!(IcebergError::new(format!(
                    "failed to load iceberg-s3 table {} for commit: {err}",
                    self.ident
                )));
            }
        };
        let table_name = self.ident.to_string();
        check_managed_table_write(&table_name, &loaded.metadata, self.handle.write_origin())
            .map_err(crate::error::failure)?;
        let mut meta: Value = serde_json::from_slice(&loaded.raw_metadata)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        apply_catalog_updates(
            &table_name,
            &mut meta,
            body,
            Some(&loaded.pointer.metadata_location),
        )?;
        let location = meta["location"].as_str().unwrap_or_default();
        ensure!(
            self.handle
                .same_location(location)
                .map_err(|e| exn::Exn::new(IcebergError::new(format!(
                    "wrong table location: {e}"
                ))))?,
            IcebergError::new("wrong table location")
        );
        let has_add_snapshot = body["updates"].as_array().is_some_and(|updates| {
            updates
                .iter()
                .any(|update| update["action"] == "add-snapshot")
        });
        if has_add_snapshot {
            // Postberg's manifest writer emits a consolidated manifest per flush
            // (`existing_files_count > 0`) and `stage()` may reuse an earlier schema ID
            // after `DROP COLUMN` (matching REST/local catalogs). Route `add-snapshot`
            // commits through `compare_and_swap` so flushes stay O(1) without full-history
            // manifest re-reads or rejecting reused schema IDs.
            let bytes = serde_json::to_vec(&meta)
                .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
            ensure!(
                bytes.len() <= METADATA_LIMIT,
                IcebergError::new("catalog metadata capacity exceeded")
            );
            match self.handle.compare_and_swap(Some(&loaded.etag), &bytes) {
                Ok(_) => Ok(()),
                Err(err) => {
                    if let Some(catalog_err) = err.downcast_ref::<CatalogError>() {
                        return Err(crate::error::failure(catalog_err.clone()));
                    }
                    if err.is::<Conflict>() {
                        return Err(crate::error::failure(CatalogRejection(
                            "catalog CAS conflict".into(),
                        )));
                    }
                    bail!(IcebergError::new(format!(
                        "iceberg-s3 commit failed for {}: {err}",
                        self.ident
                    )))
                }
            }
        } else {
            // Metadata-only and snapshot-expiration commits carry no new snapshots, so
            // `commit_table_from_loaded` validates in O(1) with zero manifest reads and
            // avoids a redundant pointer/metadata reload.
            let next = TableMetadata::validate(meta).map_err(|e| {
                exn::Exn::new(IcebergError::new(format!(
                    "invalid updated iceberg-s3 metadata for {}: {e}",
                    self.ident
                )))
            })?;
            let bytes = next.to_bytes().map_err(|e| {
                exn::Exn::new(IcebergError::new(format!(
                    "Iceberg JSON conversion failed: {e}"
                )))
            })?;
            ensure!(
                bytes.len() <= METADATA_LIMIT,
                IcebergError::new("catalog metadata capacity exceeded")
            );
            let options =
                CommitOptions::new().with_write_origin(self.handle.write_origin().clone());
            match self
                .catalog
                .commit_table_from_loaded(&self.ident, &loaded, &next, &options)
            {
                Ok(_) => Ok(()),
                Err(S3CasError::Ownership(catalog_err)) => Err(crate::error::failure(catalog_err)),
                Err(S3CasError::CommitConflict { .. }) => Err(crate::error::failure(
                    CatalogRejection("catalog CAS conflict".into()),
                )),
                Err(err) => bail!(IcebergError::new(format!(
                    "iceberg-s3 commit failed for {}: {err}",
                    self.ident
                ))),
            }
        }
    }
}

/// Validate and percent-encode a dot-separated `iceberg-s3` namespace into its
/// relative catalog path matching [`goose_iceberg_catalog::S3CasCatalog`].
pub fn encoded_namespace_path(raw: &str) -> Result<String> {
    let ns = parse_namespace(raw)?;
    Ok(ns
        .levels()
        .iter()
        .map(|seg| {
            let mut out = String::with_capacity(seg.len());
            for b in seg.bytes() {
                if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_') {
                    out.push(b as char);
                } else {
                    use std::fmt::Write as _;
                    let _ = write!(&mut out, "%{b:02X}");
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join("/"))
}

fn parse_namespace(raw: &str) -> Result<Namespace> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty(),
        IcebergError::new("iceberg-s3 namespace must not be empty")
    );
    let levels: Vec<String> = trimmed.split('.').map(str::to_owned).collect();
    ensure!(
        levels.iter().all(|l| !l.trim().is_empty()),
        IcebergError::new(format!("invalid iceberg-s3 namespace '{raw}'"))
    );
    Namespace::new(levels).map_err(|e| {
        exn::Exn::new(IcebergError::new(format!(
            "invalid iceberg-s3 namespace '{raw}': {e}"
        )))
    })
}
