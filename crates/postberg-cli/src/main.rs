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

mod backfill_cmd;
mod config;
mod doctor;
mod error;
mod init_cmd;
mod metrics;
mod reconcile_tables;
mod replication;
mod sequencer;
mod transactions;

use std::env;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::Credits;
use postberg_engine::EngineError;
use postberg_engine::admission::ProgressWatchdog;
use postberg_engine::admission::SpoolQuota;
use postberg_engine::checkpoint::Binding;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::checkpoint::SlotIncarnation;
use postberg_engine::checkpoint::SourceRelationIncarnation;
use postberg_iceberg::AimdConfig;
use postberg_iceberg::AwsOptions;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::PermitPool;
use postberg_iceberg::RestAuth;
use postberg_iceberg::RestCatalog;
use postberg_iceberg::RestCatalogConfig;
use postberg_iceberg::S3AimdLimiter;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::S3Store;
use postberg_iceberg::S3TablesCatalog;
use postberg_iceberg::S3TablesConfig;
use postberg_iceberg::Store;
use postberg_index::IndexBudget;
use postberg_index::LsmPkIndex;
use postberg_pg::Column;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use postberg_pg::Replication;
use postberg_pg::Source;
use postberg_pg::lsn_text;

use crate::config::Config;
use crate::error::CliError;
use crate::error::Result;
use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_pg;

struct Destination {
    name: Option<String>,
    directory: PathBuf,
    catalog: Arc<dyn IcebergCatalog>,
}

impl Destination {
    fn index(&self, budget: IndexBudget) -> Result<Arc<LsmPkIndex>> {
        Ok(Arc::new(
            LsmPkIndex::open_with_budget(self.directory.join("index"), budget).map_err(from_exn)?,
        ))
    }

    fn status(&self) -> Result<()> {
        if let Some(name) = &self.name {
            print!("{name}: ");
        }
        status(self.catalog.as_ref())
    }
}

impl Config {
    fn cas_store(
        &self,
        cas: &config::IcebergS3,
        uri: &str,
        aimd: &Arc<S3AimdLimiter>,
        pool: PermitPool,
    ) -> postberg_iceberg::Result<Arc<dyn Store>> {
        if let Some(path) = uri.strip_prefix("file://") {
            return Ok(Arc::new(LocalStore::new(Path::new(path))?));
        }
        let options = AwsOptions {
            region: cas.region.clone(),
            profile: cas.aws_profile.clone(),
            credentials: self.credentials.clone(),
        };
        Ok(Arc::new(
            S3Store::from_aws_options(cas.endpoint.as_deref(), uri, options)?
                .with_url_style(cas.s3_url_style)
                .with_aimd(aimd.clone())
                .with_default_pool(pool),
        ))
    }
    fn rest_store(&self, r: &config::Remote, uri: &str) -> postberg_iceberg::Result<S3Store> {
        let endpoint = (!r.endpoint.trim().is_empty()).then_some(r.endpoint.as_str());
        let region = (!r.region.trim().is_empty()).then(|| r.region.clone());
        Ok(S3Store::from_aws_options(
            endpoint,
            uri,
            AwsOptions {
                region,
                profile: self.rest_profile.clone(),
                credentials: self.credentials.clone(),
            },
        )?
        .with_url_style(r.s3_url_style))
    }
    fn destinations(&self) -> Result<Vec<Destination>> {
        let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
        self.destinations_with_aimd(&aimd)
    }

    fn destinations_with_aimd(&self, aimd: &Arc<S3AimdLimiter>) -> Result<Vec<Destination>> {
        self.validate_destination()?;
        if let Some(source) = &self.source {
            let names = source.table_names().map_err(from_exn)?;
            if source.tables.is_some() {
                return names
                    .into_iter()
                    .map(|name| self.destination(Some(name), aimd))
                    .collect();
            }
        }
        Ok(vec![self.destination(None, aimd)?])
    }

    // Only source.tables opts into per-table paths, even for a list of length one.
    fn destination(&self, name: Option<String>, aimd: &Arc<S3AimdLimiter>) -> Result<Destination> {
        let directory = match &name {
            Some(name) => self.directory.join(name),
            None => self.directory.clone(),
        };
        let catalog: Arc<dyn IcebergCatalog> = if let Some(t) = &self.s3_tables {
            ensure!(
                self.remote.is_none() && self.iceberg_s3.is_none(),
                CliError::new("choose a single remote destination")
            );
            let policy = self.retention.ok_or_raise(|| {
                CliError::new("S3 Tables requires retention ownership or verified catalog bounds")
            })?;
            let managed = t.managed_compaction.unwrap_or(false);
            ensure!(
                !managed || self.trust_external_replacements == Some(true),
                CliError::new("managed compaction requires trusted replacements")
            );
            Arc::new(
                S3TablesCatalog::with_credentials_and_aimd(
                    &S3TablesConfig {
                        table: name
                            .as_ref()
                            .or(t.table.as_ref())
                            .ok_or_raise(|| CliError::new("missing s3_tables.table"))?
                            .clone(),
                        table_bucket_arn: t.table_bucket_arn.clone(),
                        region: t.region.clone(),
                        namespace: t.namespace.clone(),
                        endpoint: t.endpoint.clone(),
                        signing_service: t.signing_service.clone(),
                        aws_profile: t.aws_profile.clone(),
                        iceberg_version: t.iceberg_version,
                    },
                    None,
                    aimd.clone(),
                )
                .map_err(from_exn)?
                .governed(policy, managed),
            )
        } else if let Some(cas) = &self.iceberg_s3 {
            let table = name
                .as_ref()
                .or(cas.table.as_ref())
                .or_else(|| self.source.as_ref().and_then(|s| s.table.as_ref()))
                .ok_or_raise(|| CliError::new("missing destination.table for iceberg-s3"))?
                .clone();
            Arc::new(
                S3CasCatalog::from_stores(
                    &cas.warehouse,
                    &self.resolved_iceberg_s3_namespace(),
                    &table,
                    self.cas_store(cas, &cas.warehouse, aimd, PermitPool::Control)
                        .map_err(from_exn)?,
                    |uri| self.cas_store(cas, uri, aimd, PermitPool::DataPut),
                )
                .map_err(from_exn)?
                .governed(self.retention),
            )
        } else if let Some(r) = &self.remote {
            let table = name
                .as_ref()
                .or(r.table.as_ref())
                .or_else(|| self.source.as_ref().and_then(|s| s.table.as_ref()))
                .ok_or_raise(|| CliError::new("missing remote.table"))?;
            if let Some(uri) = &r.uri {
                let location = (!r.location.trim().is_empty()).then(|| match &name {
                    Some(name) => format!("{}/{name}", r.location.trim_end_matches('/')),
                    None => r.location.clone(),
                });
                let aws_options = AwsOptions {
                    region: (!r.region.trim().is_empty()).then(|| r.region.clone()),
                    profile: self.rest_profile.clone(),
                    credentials: self.credentials.clone(),
                };
                let auth = if let Some(auth) = &self.rest_auth {
                    auth.clone()
                } else if let Some(sigv4_region) = &r.sigv4_region {
                    RestAuth::SigV4 {
                        region: sigv4_region.clone(),
                        service: r
                            .sigv4_service
                            .clone()
                            .unwrap_or_else(|| "execute-api".to_owned()),
                        options: aws_options.clone(),
                    }
                } else if let Some(token) = non_empty_env("ICEBERG_TOKEN") {
                    RestAuth::Bearer(token)
                } else {
                    RestAuth::None
                };
                let rest_config = RestCatalogConfig {
                    uri: uri.clone(),
                    warehouse: r.warehouse.clone(),
                    prefix: r.prefix.clone(),
                    namespace: self.resolved_rest_namespace(),
                    table: table.clone(),
                    location,
                    auth,
                    s3_endpoint: (!r.endpoint.trim().is_empty()).then(|| r.endpoint.clone()),
                    s3_region: (!r.region.trim().is_empty()).then(|| r.region.clone()),
                    s3_url_style: r.s3_url_style,
                    aws_options,
                };
                Arc::new(
                    RestCatalog::from_config(rest_config, aimd.clone())
                        .map_err(from_exn)?
                        .governed(self.retention),
                )
            } else {
                let location = match &name {
                    Some(name) => format!("{}/{name}", r.location.trim_end_matches('/')),
                    None => r.location.clone(),
                };
                let store = self
                    .rest_store(r, &location)
                    .map_err(from_exn)?
                    .with_aimd(aimd.clone());
                Arc::new(
                    RestCatalog::new(
                        Arc::new(store),
                        r.tables_url.clone(),
                        table.clone(),
                        non_empty_env("ICEBERG_TOKEN"),
                    )
                    .with_aimd(aimd.clone())
                    .governed(self.retention),
                )
            }
        } else {
            Arc::new(
                LocalFsCatalog::new(directory.join("table"))
                    .map_err(from_exn)?
                    .governed(self.retention),
            )
        };
        Ok(Destination {
            name,
            directory,
            catalog,
        })
    }
}
const ROWS_NOTE: &str = "Estimated rows = snapshot file records minus known deletions. Use SQL COUNT(*) for the current table row count.";

fn status(catalog: &dyn IcebergCatalog) -> Result<()> {
    if let Some(s) = catalog.load().map_err(from_exn)? {
        println!(
            "Iceberg v{} snapshot={} sequence={} slot={} postberg.lsn={} files={} schema={} estimated_rows={}\n{ROWS_NOTE}",
            s.version,
            s.id,
            s.sequence,
            s.slot,
            lsn_text(s.lsn),
            s.files.len(),
            s.epoch,
            metrics::estimated_rows(&s)
        );
    } else {
        println!("No committed snapshot")
    }
    Ok(())
}
const MAX_COMPACT_PASSES: usize = 64;

fn compact(c: &mut Coordinator) -> Result<usize> {
    let mut passes = 0usize;
    while passes < MAX_COMPACT_PASSES && c.fits_compaction() {
        let plan = match c.plan() {
            Ok(plan) => plan,
            Err(err)
                if postberg_engine::find_error::<postberg_engine::NoDebtProgress>(&err)
                    .is_some() =>
            {
                break;
            }
            Err(err)
                if passes > 0
                    && postberg_engine::find_error::<postberg_engine::CompactionCapacity>(&err)
                        .is_some() =>
            {
                break;
            }
            Err(err) => return Err(from_exn(err)),
        };
        let ready = match plan.execute() {
            Ok(ready) => ready,
            Err(err)
                if passes > 0
                    && postberg_engine::find_error::<postberg_engine::CompactionCapacity>(&err)
                        .is_some() =>
            {
                c.cancel_compaction();
                break;
            }
            Err(err) => {
                c.cancel_compaction();
                return Err(from_exn(err));
            }
        };
        match c.finish(ready, Crash::None) {
            Ok(()) => passes += 1,
            Err(err)
                if postberg_engine::find_error::<postberg_engine::NoDebtProgress>(&err)
                    .is_some() =>
            {
                break;
            }
            Err(err) => return Err(from_exn(err)),
        }
        if c.compactions().is_empty() && !c.fits_compaction() {
            break;
        }
    }
    Ok(passes)
}
fn demo(dir: &Path, version: u8) -> Result<()> {
    let catalog = Arc::new(LocalFsCatalog::new(dir.join("table")).map_err(from_exn)?);
    demo_catalog(dir, version, catalog)
}
fn demo_catalog(dir: &Path, version: u8, catalog: Arc<dyn IcebergCatalog>) -> Result<()> {
    ensure!(
        catalog.load().map_err(from_exn)?.is_none(),
        CliError::new("demo needs an empty table directory")
    );
    let index = Arc::new(LsmPkIndex::open(dir.join("index")).map_err(from_exn)?);
    let schema = Relation {
        id: 1,
        name: "demo".into(),
        namespace: "public".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "payload".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut c = Coordinator::open(catalog.clone(), index, Some(schema), "demo", version)
        .map_err(from_exn)?;
    let start = Instant::now();
    for i in (0..10000).rev() {
        c.insert(vec![V::I64(i), V::Text(format!("value {i}"))])
            .map_err(from_exn)?
    }
    c.flush(1, Crash::None).map_err(from_exn)?;
    let plan = c.plan().map_err(from_exn)?;
    let worker = std::thread::spawn(move || plan.execute());
    for i in 0..1000 {
        c.update(vec![V::I64(i), V::Text("updated".into())], None, false)
            .map_err(from_exn)?
    }
    for i in 1000..1500 {
        c.delete(&vec![V::I64(i), V::Null]).map_err(from_exn)?
    }
    c.flush(2, Crash::None).map_err(from_exn)?;
    c.finish(
        worker
            .join()
            .map_err(|_| exn::Exn::new(CliError::new("compaction worker failed")))?
            .map_err(from_exn)?,
        Crash::None,
    )
    .map_err(from_exn)?;
    c.update(vec![V::I64(5000), V::Unchanged], None, false)
        .map_err(from_exn)?;
    ensure!(
        c.flush(3, Crash::AfterCatalog).is_err(),
        CliError::new("expected crash")
    );
    c.recover().map_err(from_exn)?;
    let elapsed = start.elapsed().as_secs_f64();
    let rows = c.live().map_err(from_exn)?;
    ensure!(
        rows.len() == 9500 && c.acknowledged() == 3,
        CliError::new("failed demo recovery")
    );
    println!(
        "11501 mutations, {} live rows, {:.3}s, {:.0} mutations/s (including compaction and recovery)",
        rows.len(),
        elapsed,
        11501.0 / elapsed
    );
    status(catalog.as_ref())
}
impl Config {
    fn protected_store(&self) -> Result<Arc<dyn Store>> {
        let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
        self.protected_store_with_aimd(&aimd)
    }

    fn protected_store_with_aimd(&self, aimd: &Arc<S3AimdLimiter>) -> Result<Arc<dyn Store>> {
        if let Some(r) = &self.remote {
            let prefix = self
                .checkpoint_location
                .as_deref()
                .ok_or_raise(|| CliError::new("missing protected checkpoint_location"))?;
            ensure!(
                r.location.trim().is_empty()
                    || (!prefix.starts_with(r.location.trim_end_matches('/'))
                        && !r.location.starts_with(prefix.trim_end_matches('/'))),
                CliError::new("use a separate protected checkpoint prefix")
            );
            if let Some(path) = prefix.strip_prefix("file://") {
                return Ok(Arc::new(
                    LocalStore::new(Path::new(path)).map_err(from_exn)?,
                ));
            }
            return Ok(Arc::new(
                self.rest_store(r, prefix)
                    .map_err(from_exn)?
                    .with_aimd(aimd.clone())
                    .with_default_pool(PermitPool::Control),
            ));
        }
        if let Some(t) = &self.s3_tables {
            let prefix = self
                .checkpoint_location
                .as_deref()
                .ok_or_raise(|| CliError::new("S3 Tables requires a separate checkpoint bucket"))?;
            let options = postberg_iceberg::AwsOptions {
                region: Some(t.checkpoint_region()?),
                profile: t.aws_profile.clone(),
                ..Default::default()
            };
            let refresh = move || {
                let (region, credentials) = options.resolve()?;
                Ok(postberg_iceberg::S3Session {
                    endpoint: None,
                    region,
                    credentials,
                })
            };
            return Ok(Arc::new(
                S3Store::with_refresh(prefix, refresh().map_err(from_exn)?, refresh)
                    .map_err(from_exn)?
                    .with_aimd(aimd.clone())
                    .with_default_pool(PermitPool::Control),
            ));
        }
        if let Some(cas) = &self.iceberg_s3 {
            let prefix = self.resolved_iceberg_s3_checkpoint_location()?;
            let open = |uri: &str| {
                self.cas_store(cas, uri, aimd, PermitPool::Control)
                    .map_err(from_exn)
            };
            let current = open(&prefix)?;
            let has_root = |store: &dyn Store| {
                store
                    .get_with_etag(&format!("{}/root.json", store.root()), 4095)
                    .map(|v| v.is_some())
                    .map_err(from_exn)
            };
            // Continue using a legacy root until explicitly migrated. Never split writes across
            // roots.
            if self.checkpoint_location.is_none() && !has_root(current.as_ref())? {
                let slot = self.source.as_ref().map_or("default", |s| s.slot.as_str());
                let legacy = format!("{}/_postberg_checkpoints/{slot}", cas.warehouse);
                let ns =
                    postberg_iceberg::encoded_namespace_path(&self.resolved_iceberg_s3_namespace())
                        .map_err(from_exn)?;
                if ns.split('/').next() != Some("_postberg_checkpoints")
                    && match legacy.strip_prefix("file://") {
                        Some(path) => Path::new(path)
                            .join("root.json")
                            .try_exists()
                            .map_err(failure)?,
                        None => true,
                    }
                {
                    let old = open(&legacy)?;
                    if has_root(old.as_ref())? {
                        return Ok(old);
                    }
                }
            }
            return Ok(current);
        }
        Ok(Arc::new(
            LocalStore::new(&self.directory.join("checkpoint")).map_err(from_exn)?,
        ))
    }
    fn binding(&self, slot: &SlotIncarnation, name: &str) -> Result<Binding> {
        self.validate_destination()?;
        let id = if let Some(r) = &self.remote {
            if let Some(uri) = &r.uri {
                format!(
                    "{}/{}/{}",
                    uri.trim().trim_end_matches('/'),
                    self.resolved_rest_namespace(),
                    r.table.as_deref().unwrap_or(name)
                )
            } else {
                format!("{}/{}", r.tables_url, r.table.as_deref().unwrap_or(name))
            }
        } else if let Some(t) = &self.s3_tables {
            format!(
                "{}/{}/{}",
                t.table_bucket_arn,
                t.namespace,
                t.table.as_deref().unwrap_or(name)
            )
        } else if let Some(cas) = &self.iceberg_s3 {
            format!(
                "{}/{}/{}",
                cas.warehouse.trim().trim_end_matches('/'),
                self.resolved_iceberg_s3_namespace(),
                cas.table.as_deref().unwrap_or(name)
            )
        } else {
            self.directory
                .canonicalize()
                .map_err(failure)?
                .display()
                .to_string()
        };
        Ok(Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: slot.source_system_id.clone(),
                database_oid: slot.database_oid,
                table_oid: *slot
                    .tables
                    .get(name)
                    .ok_or_raise(|| CliError::new("table not registered"))?,
                topology_generation: 1,
            },
            membership_epoch: slot.publication_epoch,
            destination_catalog_id: id,
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        })
    }
    fn spool_threshold(&self) -> usize {
        self.tx_spool_threshold_bytes
            .unwrap_or_else(transactions::default_threshold)
            .max(1)
    }

    fn checkpoint_epoch(&self, store: &dyn Store) -> Result<u64> {
        let epoch = if !self.is_remote_destination() {
            if self.writer_epoch_override {
                self.writer_epoch.unwrap_or(1)
            } else {
                Checkpoint::next_epoch(store).map_err(from_exn)?
            }
        } else if self.writer_epoch_override {
            self.writer_epoch.unwrap_or(1)
        } else {
            let base = self.writer_epoch.unwrap_or(1);
            match Checkpoint::inspect_epoch(store).map_err(from_exn)? {
                None => base,
                Some((current, true)) => {
                    let next = current
                        .checked_add(1)
                        .ok_or_raise(|| CliError::new("writer epoch overflow"))?;
                    base.max(next)
                }
                Some((current, false)) if self.auto_bump_epoch == Some(true) => {
                    let next = current
                        .checked_add(1)
                        .ok_or_raise(|| CliError::new("writer epoch overflow"))?;
                    base.max(next)
                }
                Some((_current, false)) => base,
            }
        };
        Checkpoint::validate_config(store, epoch, self.wire_limit()).map_err(from_exn)?;
        Ok(epoch)
    }
    fn acquire(
        &self,
        store: Arc<dyn Store>,
        slot: &SlotIncarnation,
        epoch: u64,
        destinations: &[Destination],
        observation: Option<&postberg_pg::SlotObservation>,
    ) -> Result<Arc<Checkpoint>> {
        if let Some(token) = Checkpoint::active_sweep(&*store).map_err(from_exn)? {
            // Local DELETE requests are synchronous under the exclusive directory
            // lock. Remote handoff needs a sweep-specific drain attestation.
            ensure!(
                !self.is_remote_destination() || self.drained_sweep.as_ref() == Some(&token),
                CliError::new(format!(
                    "terminate old writer, drain DELETE requests and set drained_sweep to {token}"
                ))
            );
            Checkpoint::abandon_sweep_after_drain(&*store, slot, &token).map_err(from_exn)?;
        }
        let cp = Checkpoint::acquire_fenced_limited(
            store,
            slot,
            epoch,
            observation,
            self.wire_limit(),
            |binding| {
                for dest in destinations {
                    let name = dest
                        .name
                        .as_deref()
                        .or_else(|| self.source.as_ref()?.table.as_deref())
                        .ok_or_raise(|| EngineError::new("missing table name"))?;
                    let Ok(mut expected) = self.binding(slot, name) else {
                        continue;
                    };
                    expected.table_uuid = binding.table_uuid.clone();
                    if expected == *binding {
                        return Ok(dest.catalog.clone());
                    }
                }
                bail!(EngineError::new("missing destination for pending intent"))
            },
        )
        .map_err(from_exn)?;
        if self.trust_external_replacements == Some(true) {
            cp.trust_external_replacements();
        }
        Ok(cp)
    }
    fn writer_lock(&self) -> Result<fs::File> {
        fs::create_dir_all(&self.directory).map_err(failure)?;
        let lock = fs::File::options()
            .create(true)
            .append(true)
            .open(self.directory.join(".writer.lock"))
            .map_err(failure)?;
        lock.try_lock()
            .or_raise(|| CliError::new("another writer owns this directory"))?;
        Ok(lock)
    }
}
pub(crate) fn bootstrap_fault(phase: &str) -> Result<()> {
    #[cfg(debug_assertions)]
    ensure!(
        env::var("POSTBERG_TEST_SLOT_CRASH").as_deref() != Ok(phase),
        CliError::new(format!("injected slot crash {phase}"))
    );
    let _ = phase;
    Ok(())
}
async fn connect_source(
    source: &Source,
    password: &str,
    wire: u32,
    credits: &mut Credits,
) -> Result<(Replication, postberg_pg::Lineage)> {
    postberg_pg::validate_wire_limit(wire).map_err(from_exn)?;
    credits.grow(wire as usize).map_err(from_exn)?;
    let mut pg = Replication::connect_limited(source.clone(), password, wire)
        .await
        .map_err(from_exn)?;
    let lineage = pg
        .lineage(password, |n| credits.grow(n).map_err(to_pg))
        .await
        .map_err(from_exn)?;
    Ok((pg, lineage))
}

fn live_slot(
    source: &Source,
    lineage: postberg_pg::Lineage,
) -> Result<(SlotIncarnation, Option<postberg_pg::SlotObservation>)> {
    let slot = SlotIncarnation {
        slot_name: source.slot.clone(),
        source_system_id: lineage.system_id,
        database_oid: lineage.database_oid,
        creation_consistent_point_lsn: 0,
        created_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(failure)?
            .as_secs(),
        plugin: "pgoutput".into(),
        publication_name: source.publication.clone(),
        publication_epoch: 1,
        timeline_id: lineage.timeline,
        timeline_divergence_lsn: None,
        tables: lineage.tables,
        attributes: lineage.attributes,
    };
    Ok((slot, lineage.slot))
}

fn run(config: Config, version: u8, config_path: Option<ConfigPath>) -> Result<()> {
    let _lock = config.writer_lock()?;
    let spool = config
        .spool_dir
        .as_ref()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_raise(|| CliError::new("run requires explicit spool_dir"))?;
    fs::create_dir_all(spool).map_err(failure)?;
    let canonical_spool = spool.canonicalize().map_err(failure)?;
    // Validate spool policy (including disallowed `/tmp`) BEFORE sweeping stale dirs.
    let _ = SpoolQuota::new(
        &canonical_spool,
        config.spool_limits(),
        config.allow_tmp_spool(),
    )
    .map_err(from_exn)?;
    let _ = postberg_engine::sweep_stale_spool_dirs(&canonical_spool).map_err(from_exn)?;
    let copy_pool = postberg_engine::SpillPool::new(&canonical_spool).map_err(from_exn)?;
    let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
    let source = config
        .source
        .as_ref()
        .ok_or_raise(|| CliError::new("missing [source]"))?;
    let names = source.table_names().map_err(from_exn)?;
    let index_budget = config.index_budget(names.len())?;
    let rt = crate::runtime().map_err(failure)?;
    let password = env::var("PGPASSWORD").unwrap_or_default();
    // Keep both the backend frame and the SQL contract (including its
    // reusable verification buffer) admitted across publication flights.
    let mut source_credits = Credits::default();
    let (mut pg, lineage) = rt.block_on(connect_source(
        source,
        &password,
        config.wire_limit(),
        &mut source_credits,
    ))?;
    let store = config.protected_store_with_aimd(&aimd)?;
    let epoch = config.checkpoint_epoch(&*store)?;
    let mut partition_leaves = lineage.partition_leaves.clone();
    let (mut slot, observation) = live_slot(source, lineage)?;
    let existing =
        Checkpoint::verify_slot(&*store, observation.as_ref(), &mut slot).map_err(from_exn)?;
    let destinations = config.destinations_with_aimd(&aimd)?;
    let inspect = || {
        destinations
            .iter()
            .map(|d| {
                let _metadata = postberg_engine::Credits::catalog().map_err(from_exn)?;
                Ok(
                    postberg_iceberg::head(&d.catalog.metadata().map_err(from_exn)?)
                        .map_err(from_exn)?
                        .is_none(),
                )
            })
            .collect::<Result<Vec<_>>>()
    };
    let mut export = None;
    if !existing {
        ensure!(
            inspect()?.iter().all(|m| *m),
            CliError::new("cannot adopt an existing destination without checkpoint")
        );
        slot.claim(&*store, epoch, observation.is_some(), config.wire_limit())
            .map_err(from_exn)?;
        bootstrap_fault("before-create")?;
        let created = rt
            .block_on(pg.create_owned_slot(&password))
            .map_err(from_exn)?;
        bootstrap_fault("after-create")?;
        slot.creation_consistent_point_lsn = created.lsn();
        export = Some(created);
    }
    let cp = config.acquire(
        store.clone(),
        &slot,
        epoch,
        &destinations,
        observation.as_ref(),
    )?;
    if !existing {
        store
            .delete(&format!("{}/creating-slot.json", store.root()))
            .map_err(from_exn)?;
    }
    let frontier = cp.root().checkpointed_lsn;
    let open = |i: usize, binding, schema| -> Result<Coordinator> {
        let dest = &destinations[i];
        let c = Coordinator::open_managed_with_spool(
            dest.catalog.clone(),
            dest.index(index_budget)?,
            schema,
            &source.slot,
            version,
            cp.clone(),
            binding,
            Some((copy_pool.clone(), config.spool_threshold())),
        )
        .map_err(from_exn)?;
        ensure!(
            names[i] == c.relation().name && source.namespace == c.relation().namespace,
            CliError::new("configured table changed")
        );
        Ok(c)
    };

    // Recover installed and PREPARED successors sequentially. No COPY
    // reservation or unpublished overlay may overlap a cold rebuild.
    let mut coordinators = Vec::with_capacity(names.len());
    let mut needed = vec![];
    let mut unpublished = vec![];
    for (i, empty) in inspect()?.into_iter().enumerate() {
        let binding = config.binding(&slot, &names[i])?;
        if empty {
            ensure!(
                frontier == 0,
                CliError::new("lost destination, rebootstrap required")
            );
            let pending = if let Some(t) = cp.table(&binding.key()) {
                ensure!(
                    t.last_snapshot_id == 0,
                    CliError::new("lost catalog snapshot")
                );
                cp.pending(&t.binding).map_err(from_exn)?.is_some()
            } else {
                false
            };
            if !pending {
                needed.push(names[i].clone());
                unpublished.push((i, binding));
                coordinators.push(None);
                continue;
            }
        }
        let c = open(i, binding, None)?;
        ensure!(c.state().id != 0, CliError::new("missing initial copy"));
        ensure!(
            cp.table(&c.binding_id())
                .is_some_and(|t| t.is_serving_complete()),
            CliError::new(format!(
                "table {} has incomplete backfill; run `postberg backfill` before `postberg run`",
                names[i]
            ))
        );
        coordinators.push(Some(c));
    }

    // Stream initial COPY in bounded chunks across a bounded sync channel so
    // async PostgreSQL I/O stays on the Tokio runtime while ALL synchronous
    // checkpoint and catalog (`reqwest::blocking`) calls run on this OS thread
    // completely outside Tokio.
    if !needed.is_empty() {
        struct CopyChunk {
            idx: usize,
            lsn: u64,
            schema: Option<postberg_pg::Relation>,
            rows: Vec<postberg_pg::PgTuple>,
            is_final: bool,
        }
        let (tx, rx) = std::sync::mpsc::sync_channel::<CopyChunk>(2);
        let copy_error = std::sync::Mutex::new(None);
        let mut pending: Vec<Option<(usize, Binding)>> =
            unpublished.into_iter().map(Some).collect();
        let copy_pg = &mut pg;
        let copy_rt = &rt;
        let copy_needed = &needed;
        let copy_attrs = &slot.attributes;
        let copy_password = &password;
        std::thread::scope(|scope| -> Result<()> {
            let producer = scope.spawn(|| -> Result<()> {
                let mut sent_schema_for: Option<usize> = None;
                let res = copy_rt.block_on(copy_pg.copy_snapshot_streaming(
                    copy_password,
                    export,
                    copy_needed,
                    Some(copy_attrs),
                    16 << 20,
                    32_768,
                    |n| Credits::reserve(n).map_err(to_pg),
                    |idx, lsn, schema, rows, is_final| {
                        let send_schema = if sent_schema_for != Some(idx) {
                            sent_schema_for = Some(idx);
                            Some(schema.clone())
                        } else {
                            None
                        };
                        tx.send(CopyChunk {
                            idx,
                            lsn,
                            schema: send_schema,
                            rows,
                            is_final,
                        })
                        .map_err(|_| {
                            to_pg(exn::Exn::new(CliError::new(
                                "bootstrap consumer terminated early",
                            )))
                        })
                    },
                ));
                drop(tx);
                res.map(|_| ()).map_err(from_exn)
            });

            let mut active: Option<(usize, postberg_engine::OwnedBootstrapWriter)> = None;
            let consumer_result: Result<()> = (|| {
                while let Ok(chunk) = rx.recv() {
                    if active.as_ref().is_none_or(|(cur, _)| *cur != chunk.idx) {
                        let (orig_i, binding) = pending[chunk.idx]
                            .take()
                            .ok_or_raise(|| CliError::new("duplicate bootstrap table"))?;
                        let schema = chunk
                            .schema
                            .ok_or_raise(|| CliError::new("missing bootstrap schema"))?;
                        let c = open(orig_i, binding, Some(schema))?;
                        ensure!(
                            c.state().id == 0,
                            CliError::new("destination changed during COPY")
                        );
                        let quota = SpoolQuota::new(
                            &canonical_spool,
                            config.spool_limits(),
                            config.allow_tmp_spool(),
                        )
                        .map_err(from_exn)?;
                        let writer = c
                            .into_bootstrap(chunk.lsn)
                            .map_err(from_exn)?
                            .with_spool_quota(quota);
                        active = Some((chunk.idx, writer));
                    }
                    let (_, writer) = active.as_mut().unwrap();
                    writer.push_chunk(chunk.rows).map_err(from_exn)?;
                    if chunk.is_final {
                        let (_, writer) = active.take().unwrap();
                        let orig_i = names
                            .iter()
                            .position(|n| n == &needed[chunk.idx])
                            .ok_or_raise(|| CliError::new("missing bootstrap table"))?;
                        let crash = if cfg!(debug_assertions)
                            && env::var("POSTBERG_TEST_CRASH_AFTER_LEASE").as_ref()
                                == Ok(&names[orig_i])
                        {
                            Crash::AfterLease
                        } else {
                            Crash::None
                        };
                        let (c, _) = writer.finish(crash).map_err(from_exn)?;
                        coordinators[orig_i] = Some(c);
                    }
                }
                Ok(())
            })();
            drop(rx);
            let producer_result = producer
                .join()
                .map_err(|_| exn::Exn::new(CliError::new("bootstrap COPY thread panicked")))?;
            if let Err(err) = consumer_result {
                *copy_error.lock().unwrap() = Some(err);
            } else if let Err(err) = producer_result {
                *copy_error.lock().unwrap() = Some(err);
            }
            Ok(())
        })?;
        if let Some(err) = copy_error.into_inner().unwrap() {
            return Err(err);
        }
    }
    // Certify the shared snapshot and recheck the contract before advancing
    // the global checkpoint.
    let slot_attributes = slot.attributes.clone();
    let certification = rt
        .block_on(pg.certification(&password, slot_attributes.clone()))
        .map_err(from_exn)?;
    let coordinators = coordinators
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_raise(|| CliError::new("missing initial copy"))?;
    for c in &coordinators {
        let rel = c.relation();
        let cat = rt
            .block_on(certification.fetch_relation_catalog(&rel.name))
            .map_err(from_exn)?;
        postberg_pg::validate_live_catalog_against_relation(rel, &cat).map_err(from_exn)?;
    }
    if frontier == 0 {
        rt.block_on(certification.verify()).map_err(from_exn)?;
        let low = coordinators
            .iter()
            .map(Coordinator::acknowledged)
            .min()
            .ok_or_raise(|| CliError::new("no tables"))?;
        cp.checkpoint_only(
            low,
            coordinators
                .iter()
                .map(|c| (c.binding_id(), c.published_batch_id()))
                .collect(),
        )
        .map_err(from_exn)?;
    }
    let certification = Arc::new(std::sync::Mutex::new(Arc::new(certification)));
    let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
    aimd.set_shutdown(shutdown.clone());
    cp.set_shutdown(shutdown.clone());
    let registry = metrics::MetricsRegistry::default();
    registry.update(|s| {
        s.healthy = true;
        s.ready = false;
        s.phase = "starting".to_owned();
    });
    let metrics_handle = config
        .metrics_addr()
        .map(|addr| registry.serve(addr))
        .transpose()?;
    if let Some(h) = &metrics_handle {
        eprintln!("metrics listening on http://{}", h.local_addr());
    }
    let (reload_tx, reload_rx) = std::sync::mpsc::channel();
    install_signal_handlers(
        &rt,
        shutdown.clone(),
        registry.clone(),
        config_path,
        reload_tx,
    );
    let build_loop = |coords: Vec<Coordinator>,
                      rx: Option<std::sync::mpsc::Receiver<Vec<String>>>,
                      leaves: std::collections::BTreeMap<u32, Vec<u32>>|
     -> Result<replication::ReplicationLoop> {
        let verifier = certification.clone();
        let handle = rt.handle().clone();
        let resolver_cert = certification.clone();
        let resolver_handle = rt.handle().clone();
        let leaves_cert = certification.clone();
        let leaves_handle = rt.handle().clone();
        let retire_cert = certification.clone();
        let mut lp = replication::ReplicationLoop::certified(coords, &config, move || {
            let current = verifier.lock().unwrap().clone();
            handle
                .block_on(current.verify())
                .map_err(replication::classify_pg_transport)
        })?
        .with_partition_leaves(leaves)
        .with_partition_leaves_refresher(move |root_oids| {
            let cert = leaves_cert.lock().unwrap().clone();
            leaves_handle
                .block_on(cert.fetch_partition_leaves(root_oids))
                .map_err(replication::classify_pg_transport)
        })
        .with_relation_resolver(move |wire, current, tx_xid| {
            let cert = resolver_cert.lock().unwrap().clone();
            let cat = resolver_handle
                .block_on(cert.fetch_relation_catalog(&wire.name))
                .map_err(replication::classify_pg_transport)?;
            postberg_pg::resolve_wire_relation(wire, current, &cat, (tx_xid != 0).then_some(tx_xid))
                .map_err(from_exn)
        })
        .with_on_tables_retired(move |retired| {
            retire_cert.lock().unwrap().retire_tables(retired);
        })
        .with_shutdown(shutdown.clone())
        .with_metrics(registry.clone())
        .with_aimd(aimd.clone());
        if let Some(rx) = rx {
            lp = lp.with_reload_rx(rx);
        }
        Ok(lp)
    };
    let mut replication = build_loop(coordinators, Some(reload_rx), partition_leaves.clone())?;
    let mut watchdog = ProgressWatchdog::new(
        replication.acked_lsn(),
        config.max_no_progress_replays.unwrap_or(3),
    );
    let mut reconnect_backoff = replication::ReconnectBackoff::new(
        std::time::Duration::from_millis(200),
        std::time::Duration::from_secs(5),
        10,
    );
    rt.block_on(pg.start(replication.acked_lsn()))
        .map_err(from_exn)?;
    let mut current_pg = pg;
    let result = loop {
        let cert_snapshot = certification.lock().unwrap().clone();
        let before_lsn = replication.acked_lsn();
        match replication.stream(&rt, current_pg, &cert_snapshot, &mut watchdog) {
            Ok(()) => break Ok(()),
            Err(err) if error::find_error::<replication::RedDrainDisconnect>(&err).is_some() => {
                if shutdown.load(std::sync::atomic::Ordering::Acquire) {
                    break Ok(());
                }
                // Drop old loop & source reservation before reconnecting so we never
                // double-charge `max_wire_frame_bytes` and never replay into stale
                // pending transactions.
                let saved_rx = replication.take_reload_rx();
                let active_names = replication.active_table_names();
                let active_source = source.retain_tables(&active_names);
                drop(replication);
                let _ = std::mem::take(&mut source_credits);
                let (mut reconnected, new_lineage) = rt.block_on(connect_source(
                    &active_source,
                    &password,
                    config.wire_limit(),
                    &mut source_credits,
                ))?;
                partition_leaves = new_lineage.partition_leaves.clone();
                let (mut new_slot, new_obs) = live_slot(&active_source, new_lineage)?;
                let _ = Checkpoint::verify_slot(&*store, new_obs.as_ref(), &mut new_slot)
                    .map_err(from_exn)?;
                let fresh_coords = active_names
                    .iter()
                    .map(|name| {
                        let orig_i = names
                            .iter()
                            .position(|n| n == name)
                            .ok_or_raise(|| CliError::new("missing active table index"))?;
                        let binding = config.binding(&new_slot, name)?;
                        open(orig_i, binding, None)
                    })
                    .collect::<Result<Vec<_>>>()?;
                replication = build_loop(fresh_coords, saved_rx, partition_leaves.clone())?;
                rt.block_on(reconnected.start(replication.acked_lsn()))
                    .map_err(from_exn)?;
                current_pg = reconnected;
            }
            Err(err) if replication::is_transient_pg_disconnect(&err) => {
                if replication.acked_lsn() > before_lsn {
                    reconnect_backoff.reset();
                }
                eprintln!(
                    "transient PostgreSQL disconnect ({err}); attempting exponential-backoff reconnect"
                );
                // Drop pending replication loop and old source credit reservation
                // before reconnecting so memory stays within ceiling and replay
                // starts cleanly from durable checkpoint state.
                let saved_rx = replication.take_reload_rx();
                let active_names = replication.active_table_names();
                let active_source = source.retain_tables(&active_names);
                drop(replication);
                let _ = std::mem::take(&mut source_credits);

                let mut reconnected_state = None;
                let mut fatal_reconnect_err = None;
                while let Some(should_continue) = reconnect_backoff.wait_or_shutdown(&shutdown) {
                    if !should_continue {
                        break;
                    }
                    source_credits = Credits::default();
                    let conn_res = rt.block_on(connect_source(
                        &active_source,
                        &password,
                        config.wire_limit(),
                        &mut source_credits,
                    ));
                    match conn_res {
                        Ok((mut next_pg, new_lineage)) => {
                            let new_leaves = new_lineage.partition_leaves.clone();
                            // Verify slot lineage and WAL coverage against the durable
                            // checkpoint OUTSIDE Tokio; fail closed immediately on any
                            // slot recreation or frontier mismatch (do not retry).
                            let verify_res = (|| -> Result<SlotIncarnation> {
                                let (mut new_slot, new_obs) =
                                    live_slot(&active_source, new_lineage)?;
                                let _ = Checkpoint::verify_slot(
                                    &*store,
                                    new_obs.as_ref(),
                                    &mut new_slot,
                                )
                                .map_err(from_exn)?;
                                Ok(new_slot)
                            })();
                            let verified_slot = match verify_res {
                                Ok(s) => s,
                                Err(v_err) => {
                                    fatal_reconnect_err = Some(v_err);
                                    break;
                                }
                            };
                            let active_attrs = slot_attributes
                                .iter()
                                .filter(|(k, _)| active_names.iter().any(|n| n == *k))
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect();
                            let cert_res = rt
                                .block_on(next_pg.certification(&password, active_attrs))
                                .map_err(from_exn);
                            match cert_res {
                                Ok(next_cert) => {
                                    let start_lsn = cp.root().checkpointed_lsn;
                                    match rt.block_on(next_pg.start(start_lsn)).map_err(from_exn) {
                                        Ok(()) => {
                                            reconnected_state = Some((
                                                next_pg,
                                                next_cert,
                                                verified_slot,
                                                new_leaves,
                                            ));
                                            break;
                                        }
                                        Err(s_err) => {
                                            eprintln!(
                                                "PostgreSQL reconnect attempt {} START_REPLICATION failed: {s_err}",
                                                reconnect_backoff.attempts()
                                            );
                                        }
                                    }
                                }
                                Err(c_err) => {
                                    eprintln!(
                                        "PostgreSQL reconnect attempt {} certification failed: {c_err}",
                                        reconnect_backoff.attempts()
                                    );
                                }
                            }
                        }
                        Err(reconnect_err) => {
                            eprintln!(
                                "PostgreSQL reconnect attempt {} failed: {reconnect_err}",
                                reconnect_backoff.attempts()
                            );
                        }
                    }
                }
                if let Some(fatal) = fatal_reconnect_err {
                    break Err(fatal);
                }
                if shutdown.load(std::sync::atomic::Ordering::Acquire) {
                    break Ok(());
                }
                match reconnected_state {
                    Some((next_pg, next_cert, verified_slot, new_leaves)) => {
                        partition_leaves = new_leaves;
                        *certification.lock().unwrap() = Arc::new(next_cert);
                        let fresh_coords = active_names
                            .iter()
                            .map(|name| {
                                let orig_i = names
                                    .iter()
                                    .position(|n| n == name)
                                    .ok_or_raise(|| CliError::new("missing active table index"))?;
                                let binding = config.binding(&verified_slot, name)?;
                                open(orig_i, binding, None)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let live_cert = certification.lock().unwrap().clone();
                        for c in &fresh_coords {
                            let rel = c.relation();
                            let cat = rt
                                .block_on(live_cert.fetch_relation_catalog(&rel.name))
                                .map_err(from_exn)?;
                            postberg_pg::validate_live_catalog_against_relation(rel, &cat)
                                .map_err(from_exn)?;
                        }
                        replication = build_loop(fresh_coords, saved_rx, partition_leaves.clone())?;
                        current_pg = next_pg;
                    }
                    None => break Err(err),
                }
            }
            Err(err) => break Err(err),
        }
    };
    cp.drain().map_err(from_exn)?;
    if let Some(h) = metrics_handle {
        let _ = h.shutdown();
    }
    result
}

fn install_signal_handlers(
    rt: &tokio::runtime::Runtime,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    registry: metrics::MetricsRegistry,
    config_path: Option<ConfigPath>,
    reload_tx: std::sync::mpsc::Sender<Vec<String>>,
) {
    #[cfg(unix)]
    {
        for kind in [
            tokio::signal::unix::SignalKind::terminate(),
            tokio::signal::unix::SignalKind::interrupt(),
        ] {
            let stop_flag = shutdown.clone();
            let stop_reg = registry.clone();
            rt.spawn(async move {
                if let Ok(mut sig) = tokio::signal::unix::signal(kind)
                    && sig.recv().await.is_some()
                {
                    stop_reg.begin_shutdown();
                    stop_flag.store(true, std::sync::atomic::Ordering::Release);
                }
            });
        }
    }
    #[cfg(not(unix))]
    {
        let stop_flag = shutdown.clone();
        let stop_reg = registry.clone();
        rt.spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            stop_reg.begin_shutdown();
            stop_flag.store(true, std::sync::atomic::Ordering::Release);
        });
    }

    #[cfg(unix)]
    if let Some(ConfigPath {
        path,
        workspace,
        profile,
    }) = config_path
    {
        rt.spawn(async move {
            use tokio::signal::unix::SignalKind;
            use tokio::signal::unix::signal;
            let Ok(mut sighup) = signal(SignalKind::hangup()) else {
                return;
            };
            while sighup.recv().await.is_some() {
                if shutdown.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                match Config::from_file_with(&path,workspace.as_deref(),profile.as_deref()) {
                    Ok(reloaded) => {
                        let Some(src) = reloaded.source.as_ref() else {
                            eprintln!(
                                "SIGHUP ignored for {}: reloaded config is missing [source]; retaining current routing",
                                path.display()
                            );
                            continue;
                        };
                        let desired = match src.table_names() {
                            Ok(tables) if !tables.is_empty() => tables,
                            Ok(_) => {
                                eprintln!(
                                    "SIGHUP ignored for {}: empty table list; retaining current routing",
                                    path.display()
                                );
                                continue;
                            }
                            Err(err) => {
                                eprintln!(
                                    "SIGHUP ignored for {}: invalid table selection ({err}); retaining current routing",
                                    path.display()
                                );
                                continue;
                            }
                        };
                        let current = registry
                            .snapshot()
                            .tables
                            .keys()
                            .map(|name| (name.clone(), reconcile_tables::TableState::Active))
                            .collect();
                        let plan = reconcile_tables::plan(&desired, &current);
                        let _ = reload_tx.send(desired);
                        eprintln!(
                            "SIGHUP reloaded {}: add={:?} resume={:?} cutover={:?} remove={:?} unchanged={}",
                            path.display(),
                            plan.to_add,
                            plan.to_resume_backfill,
                            plan.to_cutover,
                            plan.to_remove,
                            plan.unchanged.len()
                        );
                    }
                    Err(err) => {
                        eprintln!("SIGHUP config reload ignored ({}): {err}", path.display());
                    }
                }
            }
        });
    }
    #[cfg(not(unix))]
    let _ = (config_path, registry, reload_tx);
}

fn run_status(config: &Config, json_output: bool) -> Result<()> {
    let destinations = config.destinations()?;
    if !json_output {
        for dest in destinations {
            dest.status()?;
        }
        return Ok(());
    }
    let mut report = metrics::StatusReport {
        healthy: true,
        ready: true,
        phase: "status".to_owned(),
        ..Default::default()
    };
    for (idx, dest) in destinations.into_iter().enumerate() {
        let name = dest
            .name
            .clone()
            .or_else(|| config.source.as_ref().and_then(|s| s.table.clone()))
            .unwrap_or_else(|| format!("table_{idx}"));
        let mut ts = metrics::TableStatus::default();
        if let Some(s) = dest.catalog.load().map_err(from_exn)? {
            ts.committed_lsn = s.lsn;
            ts.snapshot_id = (s.id != 0).then_some(s.id);
            ts.files = s.files.len() as u64;
            ts.rows = metrics::estimated_rows(&s);
        }
        report.tables.insert(name, ts);
    }
    #[derive(serde::Serialize)]
    struct SnapshotReport {
        #[serde(flatten)]
        report: metrics::StatusReport,
        rows_note: &'static str,
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&SnapshotReport {
            report,
            rows_note: ROWS_NOTE
        })
        .map_err(failure)?
    );
    Ok(())
}

fn run_apply(
    config: Config,
    dry_run: bool,
    json_output: bool,
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
) -> Result<()> {
    let desired = config.declared_tables()?;
    let store = config.protected_store()?;
    let mut current = std::collections::BTreeMap::new();
    if let Some((slot, tables)) = Checkpoint::inspect_tables(&*store).map_err(from_exn)? {
        for (name, &oid) in &slot.tables {
            let state = tables
                .iter()
                .find(|t| t.binding.source_relation_incarnation.table_oid == oid)
                .map_or(
                    reconcile_tables::TableState::Active,
                    reconcile_tables::TableState::from_checkpoint,
                );
            current.insert(name.clone(), state);
        }
    }
    let plan = reconcile_tables::plan(&desired, &current);
    if json_output {
        println!("{}", serde_json::to_string_pretty(&plan).map_err(failure)?);
    } else {
        println!(
            "apply plan: add={:?} resume_backfill={:?} cutover={:?} unchanged={} remove={:?}",
            plan.to_add,
            plan.to_resume_backfill,
            plan.to_cutover,
            plan.unchanged.len(),
            plan.to_remove
        );
    }
    if dry_run
        || (plan.to_add.is_empty()
            && plan.to_resume_backfill.is_empty()
            && plan.to_cutover.is_empty())
    {
        return Ok(());
    }
    backfill_cmd::run_preflight(config.clone())?;
    backfill_cmd::run_backfill(config, chunk_max_rows, chunk_max_bytes)
}

struct ConfigPath {
    path: PathBuf,
    workspace: Option<PathBuf>,
    profile: Option<String>,
}
fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(postberg_iceberg::effective_cpus().clamp(1, 16))
        .enable_all()
        .build()
}

const CLI_USAGE: &str = "usage: postberg init|doctor|apply|run|preflight|backfill|status|compact|gc|demo [--config FILE] [-w|--workspace PATH] [--profile NAME] [--iceberg-version 2|3] [--metrics-addr ADDR|off] [--writer-epoch N] [--offline] [--dry-run] [--json] [--chunk-max-rows N] [--chunk-max-bytes N] [-V|--version]";

pub(crate) fn non_empty_env(key: &str) -> Option<String> {
    goose_iceberg_workspace::non_empty_env(key)
}

fn parse_bool_env(key: &str, raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => bail!(CliError::new(format!(
            "invalid boolean value `{raw}` for {key} (expected true/false/1/0)"
        ))),
    }
}

fn parse_writer_epoch(source: &str, raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty(),
        CliError::new(format!("missing value for {source}"))
    );
    let epoch = trimmed.parse::<u64>().or_raise(|| {
        CliError::new(format!(
            "invalid {source} `{trimmed}`: expected integer >= 1"
        ))
    })?;
    ensure!(
        epoch >= 1,
        CliError::new(format!("invalid {source} `{epoch}`: must be >= 1"))
    );
    Ok(epoch)
}

#[derive(Debug, PartialEq, Eq)]
enum CliAction {
    Help,
    Version,
    Init(Vec<String>),
    Command(ParsedCli),
}

#[derive(Debug, PartialEq, Eq)]
struct ParsedCli {
    cmd: String,
    workspace: Option<PathBuf>,
    profile: Option<String>,
    config_path: Option<String>,
    version: Option<u8>,
    metrics_addr_override: Option<String>,
    writer_epoch_override: Option<u64>,
    auto_bump_epoch_override: Option<bool>,
    offline: bool,
    dry_run: bool,
    json_output: bool,
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
}

fn take_non_empty_value(flag: &str, val: Option<String>) -> Result<String> {
    let raw = val.ok_or_raise(|| CliError::new(format!("missing value for {flag}")))?;
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty(),
        CliError::new(format!("{flag} must not be empty"))
    );
    Ok(trimmed.to_owned())
}

fn parse_cli_args<I, S>(args: I, env_lookup: impl Fn(&str) -> Option<String>) -> Result<CliAction>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let non_empty = |key: &str| {
        env_lookup(key).and_then(|v| {
            let trimmed = v.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        })
    };
    let mut workspace = non_empty("GOOSE_WORKSPACE").map(PathBuf::from);
    let mut profile = non_empty("GOOSE_PROFILE");
    let env_writer_epoch = non_empty("POSTBERG_WRITER_EPOCH")
        .map(|raw| parse_writer_epoch("POSTBERG_WRITER_EPOCH", &raw))
        .transpose()?;
    let auto_bump_epoch_override = non_empty("POSTBERG_AUTO_BUMP_EPOCH")
        .map(|raw| parse_bool_env("POSTBERG_AUTO_BUMP_EPOCH", &raw))
        .transpose()?;

    let mut raw = args.into_iter().map(|s| s.as_ref().to_owned());
    let mut rest = Vec::new();
    while let Some(arg) = raw.next() {
        match arg.as_str() {
            "-w" | "--workspace" => {
                workspace = Some(PathBuf::from(take_non_empty_value(&arg, raw.next())?));
            }
            "--profile" => {
                profile = Some(take_non_empty_value("--profile", raw.next())?);
            }
            _ => {
                if let Some(val) = arg
                    .strip_prefix("--workspace=")
                    .or_else(|| arg.strip_prefix("-w="))
                {
                    workspace = Some(PathBuf::from(take_non_empty_value(
                        "--workspace",
                        Some(val.to_owned()),
                    )?));
                } else if let Some(val) = arg.strip_prefix("--profile=") {
                    profile = Some(take_non_empty_value("--profile", Some(val.to_owned()))?);
                } else {
                    rest.push(arg);
                }
            }
        }
    }

    let mut iter = rest.into_iter();
    let cmd = iter.next().unwrap_or_default();
    if matches!(cmd.as_str(), "" | "-h" | "--help" | "help") {
        return Ok(CliAction::Help);
    }
    if matches!(cmd.as_str(), "-V" | "--version") {
        return Ok(CliAction::Version);
    }
    if cmd == "init" {
        return Ok(CliAction::Init(iter.collect()));
    }

    let mut config_path = None;
    let mut version = None;
    let mut metrics_addr_override = None;
    let mut writer_epoch_override = env_writer_epoch;
    let mut offline = false;
    let mut dry_run = false;
    let mut json_output = false;
    let mut chunk_max_rows = 1000usize;
    let mut chunk_max_bytes = 16usize << 20;

    while let Some(flag) = iter.next() {
        let (name, inline_val) = match flag.split_once('=') {
            Some((k, v)) if k.starts_with('-') => (k, Some(v.to_owned())),
            _ => (flag.as_str(), None),
        };
        let mut next_val = |flag_name: &str| -> Result<String> {
            match inline_val.clone() {
                Some(v) => Ok(v),
                None => iter
                    .next()
                    .ok_or_raise(|| CliError::new(format!("missing value for {flag_name}"))),
            }
        };
        match name {
            "-h" | "--help" if inline_val.is_none() => return Ok(CliAction::Help),
            "-V" | "--version" if inline_val.is_none() => return Ok(CliAction::Version),
            "--config" => {
                config_path = Some(take_non_empty_value(
                    "--config",
                    Some(next_val("--config")?),
                )?);
            }
            "--iceberg-version" => {
                let raw_val = take_non_empty_value(
                    "--iceberg-version",
                    Some(next_val("--iceberg-version")?),
                )?;
                version = Some(raw_val.parse::<u8>().map_err(failure)?);
            }
            "--metrics-addr" => {
                // Empty string explicitly disables the metrics server.
                metrics_addr_override = Some(next_val("--metrics-addr")?);
            }
            "--writer-epoch" => {
                writer_epoch_override = Some(parse_writer_epoch(
                    "--writer-epoch",
                    &next_val("--writer-epoch")?,
                )?);
            }
            "--offline" if inline_val.is_none() => offline = true,
            "--dry-run" if inline_val.is_none() => dry_run = true,
            "--json" if inline_val.is_none() => json_output = true,
            "--chunk-max-rows" => {
                let raw_val =
                    take_non_empty_value("--chunk-max-rows", Some(next_val("--chunk-max-rows")?))?;
                chunk_max_rows = raw_val.parse::<usize>().map_err(failure)?;
            }
            "--chunk-max-bytes" => {
                let raw_val = take_non_empty_value(
                    "--chunk-max-bytes",
                    Some(next_val("--chunk-max-bytes")?),
                )?;
                chunk_max_bytes = raw_val.parse::<usize>().map_err(failure)?;
            }
            _ => bail!(CliError::new(format!("unknown argument {flag}"))),
        }
    }

    Ok(CliAction::Command(ParsedCli {
        cmd,
        workspace,
        profile,
        config_path,
        version,
        metrics_addr_override,
        writer_epoch_override,
        auto_bump_epoch_override,
        offline,
        dry_run,
        json_output,
        chunk_max_rows,
        chunk_max_bytes,
    }))
}

fn main() -> Result<()> {
    let parsed = match parse_cli_args(env::args().skip(1), |k| env::var(k).ok())? {
        CliAction::Help => {
            println!("{CLI_USAGE}");
            return Ok(());
        }
        CliAction::Version => {
            println!("postberg {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        CliAction::Init(init_args) => return init_cmd::run_init_cli(init_args),
        CliAction::Command(parsed) => parsed,
    };
    let ParsedCli {
        cmd,
        workspace,
        profile,
        config_path: path,
        version,
        metrics_addr_override,
        writer_epoch_override,
        auto_bump_epoch_override,
        offline,
        dry_run,
        json_output,
        chunk_max_rows,
        chunk_max_bytes,
    } = parsed;
    if cmd == "demo" && path.is_none() {
        return demo(
            tempfile::tempdir().map_err(failure)?.path(),
            version.unwrap_or(3),
        );
    }
    let resolved_path = path.as_deref().map(PathBuf::from).or_else(|| {
        Path::new("postberg.toml")
            .exists()
            .then(|| PathBuf::from("postberg.toml"))
    });
    let mut config: Config = if let Some(cfg_path) = &resolved_path {
        Config::from_file_with(cfg_path, workspace.as_deref(), profile.as_deref())?
    } else {
        Config {
            directory: "postberg-data".into(),
            ..Config::default()
        }
    };
    if let Some(bytes) = config.process_credit_bytes {
        postberg_engine::set_process_credit_bytes(bytes).map_err(from_exn)?;
    }
    if let Some(raw) = metrics_addr_override.as_deref() {
        config.metrics_addr = config::parse_metrics_addr(Some(raw))?;
    }
    if let Some(epoch) = writer_epoch_override {
        config.writer_epoch = Some(epoch);
        config.writer_epoch_override = true;
    }
    if let Some(auto_bump) = auto_bump_epoch_override {
        config.auto_bump_epoch = Some(auto_bump);
    }
    let version = version.unwrap_or_else(|| config.version());
    ensure!(
        matches!(version, 2 | 3),
        CliError::new("expected Iceberg version 2 or 3")
    );
    match cmd.as_str() {
        "demo" if config.iceberg_s3.is_some() => {
            ensure!(
                config
                    .iceberg_s3
                    .as_ref()
                    .is_some_and(|c| c.warehouse.starts_with("file://")),
                CliError::new("demo requires local storage")
            );
            let [dest]: [Destination; 1] = config
                .destinations()?
                .try_into()
                .map_err(|_| failure(CliError::new("demo requires one table")))?;
            demo_catalog(&dest.directory, version, dest.catalog)
        }
        "demo" => demo(&config.directory, version),
        "run" => run(
            config,
            version,
            resolved_path.map(|path| ConfigPath {
                path,
                workspace,
                profile,
            }),
        ),
        "doctor" => {
            let report = doctor::run(&config, !offline)?;
            if json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).map_err(failure)?
                );
            } else {
                print!("{report}");
            }
            ensure!(!report.failed(), CliError::new("doctor checks failed"));
            Ok(())
        }
        "apply" => run_apply(
            config,
            dry_run,
            json_output,
            chunk_max_rows,
            chunk_max_bytes,
        ),
        "preflight" => backfill_cmd::run_preflight(config),
        "backfill" => backfill_cmd::run_backfill(config, chunk_max_rows, chunk_max_bytes),
        "status" => run_status(&config, json_output),
        "compact" | "gc" => {
            let _lock = config.writer_lock()?;
            let store = config.protected_store()?;
            // Every managed epoch transfer requires a usable slot, even
            // when invoked through compact. Unmanaged demos remain offline.
            let mut source_credits = Credits::default();
            let managed = if Checkpoint::exists(&*store).map_err(from_exn)? {
                let source = config
                    .source
                    .as_ref()
                    .ok_or_raise(|| CliError::new("missing source"))?;
                let password = env::var("PGPASSWORD").unwrap_or_default();
                let rt = crate::runtime().map_err(failure)?;
                let (_, lineage) = rt.block_on(connect_source(
                    source,
                    &password,
                    config.wire_limit(),
                    &mut source_credits,
                ))?;
                let (mut slot, observation) = live_slot(source, lineage)?;
                ensure!(
                    Checkpoint::verify_slot(&*store, observation.as_ref(), &mut slot)
                        .map_err(from_exn)?,
                    CliError::new("lost checkpoint")
                );
                Some((slot, observation))
            } else {
                None
            };
            let destinations = config.destinations()?;
            let checkpoint = managed
                .map(|(slot, observation)| -> Result<_> {
                    let epoch = config.checkpoint_epoch(&*store)?;
                    let cp =
                        config.acquire(store, &slot, epoch, &destinations, observation.as_ref())?;
                    Ok((cp, slot))
                })
                .transpose()?;
            run_maintenance_with_checkpoint(&cmd, &config, version, destinations, checkpoint)
        }
        _ => {
            bail!(CliError::new(
                "usage: postberg run|preflight|backfill|status|compact|gc|demo [--config FILE] [-w|--workspace PATH] [--profile NAME] [--iceberg-version 2|3]"
            ))
        }
    }
}

fn run_maintenance_with_checkpoint(
    cmd: &str,
    config: &Config,
    version: u8,
    destinations: Vec<Destination>,
    checkpoint: Option<(Arc<Checkpoint>, SlotIncarnation)>,
) -> Result<()> {
    let maintenance_spool = config
        .spool_dir
        .as_ref()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|dir| -> Result<_> {
            fs::create_dir_all(dir).map_err(failure)?;
            let canonical = dir.canonicalize().map_err(failure)?;
            let _ = SpoolQuota::new(&canonical, config.spool_limits(), config.allow_tmp_spool())
                .map_err(from_exn)?;
            let _ = postberg_engine::sweep_stale_spool_dirs(&canonical).map_err(from_exn)?;
            Ok((
                postberg_engine::SpillPool::new(&canonical).map_err(from_exn)?,
                config.spool_threshold(),
            ))
        })
        .transpose()?;
    let index_budget = config.index_budget(destinations.len())?;
    let mut gc_catalogs: Vec<(
        postberg_engine::checkpoint::Binding,
        Arc<dyn IcebergCatalog>,
    )> = Vec::new();
    for dest in destinations {
        let mut c = if let Some((cp, slot)) = &checkpoint {
            let name = dest
                .name
                .as_deref()
                .or_else(|| config.source.as_ref()?.table.as_deref())
                .ok_or_raise(|| CliError::new("missing source table"))?;
            Coordinator::open_managed_with_spool(
                dest.catalog.clone(),
                dest.index(index_budget)?,
                None,
                &slot.slot_name,
                version,
                cp.clone(),
                config.binding(slot, name)?,
                maintenance_spool.clone(),
            )
            .map_err(from_exn)?
        } else {
            let s = dest
                .catalog
                .load()
                .map_err(from_exn)?
                .ok_or_raise(|| CliError::new("no snapshot"))?;
            ensure!(
                s.slot == "demo" && config.source.is_none() && !config.is_remote_destination(),
                CliError::new("manual compaction requires the slot checkpoint")
            );
            Coordinator::open(
                dest.catalog.clone(),
                dest.index(index_budget)?,
                None,
                &s.slot,
                s.version,
            )
            .map_err(from_exn)?
        };
        if cmd == "gc" {
            let (cp, _) = checkpoint
                .as_ref()
                .ok_or_raise(|| CliError::new("GC needs an owned checkpoint"))?;
            let b = cp
                .table(&c.binding_id())
                .ok_or_raise(|| CliError::new("missing destination"))?
                .binding;
            let report = cp
                .gc_table(
                    &b,
                    &*dest.catalog,
                    config
                        .retention
                        .ok_or_raise(|| CliError::new("GC requires retention attestation"))?,
                )
                .map_err(from_exn)?;
            gc_catalogs.push((b, dest.catalog.clone()));
            println!(
                "Collected {} objects (expired {} snapshots, swept {} metadata files)",
                report.deleted_objects.len(),
                report.expired_snapshots.len(),
                report.deleted_metadata_files
            );
            continue;
        }
        if let Some(dir) = &config.spool_dir {
            c.configure_spill(dir, config.spool_threshold())
                .map_err(from_exn)?;
        }
        c.configure_compaction(postberg_engine::CompactionLimits {
            memory: config
                .compaction_memory_bytes
                .unwrap_or(postberg_engine::memory_budget().compaction),
            ..Default::default()
        })
        .map_err(from_exn)?;
        let _passes = compact(&mut c)?;
        dest.status()?;
    }
    if cmd == "gc"
        && let Some((cp, _)) = &checkpoint
    {
        let refs: Vec<(&postberg_engine::checkpoint::Binding, &dyn IcebergCatalog)> = gc_catalogs
            .iter()
            .map(|(b, cat)| (b, cat.as_ref()))
            .collect();
        let pruned = cp.prune_checkpoint_store(&refs).map_err(from_exn)?;
        println!("Pruned {pruned} checkpoint objects");
    }
    if let Some((cp, _)) = &checkpoint {
        cp.drain().map_err(from_exn)?;
    }
    Ok(())
}

#[cfg(test)]
type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

#[test]
fn example_configs() -> TestResult<()> {
    let local: Config = toml::from_str(include_str!("../../../postberg.example.toml"))?;
    assert_eq!(local.version(), 3);
    assert_eq!(
        local.source.unwrap().sslmode.unwrap_or_default(),
        postberg_pg::SslMode::Prefer
    );
    // Process-wide index budget stays within the 20% process pool even across 16 tables.
    let budget_16 = Config::default().index_budget(16)?;
    assert!(
        budget_16.total_bytes() * 16
            <= (postberg_engine::memory_budget().ceiling as u64) * 20 / 100
    );
    let mut managed: Config =
        toml::from_str(include_str!("../../../postberg.rds-s3tables.example.toml"))?;
    assert_eq!(
        managed.source.as_ref().unwrap().sslmode,
        Some(postberg_pg::SslMode::VerifyFull)
    );
    assert_eq!(managed.version(), 2);
    managed.s3_tables.as_mut().unwrap().iceberg_version = None;
    assert_eq!(managed.version(), 2);
    managed.s3_tables.as_mut().unwrap().iceberg_version = Some(3);
    assert_eq!(managed.version(), 3);
    Ok(())
}

#[test]
fn multi_table_configs() -> TestResult<()> {
    let base = r#"
        directory = "data"
        flush_interval_ms = 250
        flush_max_events = 5000
        compaction_file_threshold = 32
        [source]
        host = "localhost"
        port = 5432
        database = "postgres"
        user = "postgres"
        slot = "shop"
        publication = "shop_pub"
        namespace = "public"
        tables = ["items", "orders"]
    "#;
    let mut config: Config = toml::from_str(&format!(
        r#"{base}
        [remote]
        tables_url = "http://localhost:8181/v1/namespaces/shop/tables"
        endpoint = "http://localhost:9000"
        region = "us-east-1"
        location = "s3://warehouse/shop/"
    "#
    ))?;
    assert_eq!(
        config.source.as_ref().unwrap().table_names()?,
        ["items", "orders"]
    );
    config.remote.as_mut().unwrap().table = Some("misbound".into());
    assert!(config.destinations().is_err());
    config.remote.as_mut().unwrap().table = None;
    config.remote.as_mut().unwrap().target_ref = Some("dev".into());
    assert!(config.destinations().is_err());
    assert!(
        toml::from_str::<Config>(&format!(
            "{base}\n[remote]\ntables_url='a'\nendpoint='b'\nregion='c'\nlocation='d'\ntypo=true"
        ))
        .is_err()
    );
    assert!(config.remote.take().unwrap().table.is_none());
    assert_eq!(config.flush_interval_ms, Some(250));
    assert_eq!(config.flush_max_events, Some(5000));
    assert_eq!(config.compaction_file_threshold, Some(32));
    let dir = tempfile::tempdir()?;
    config.directory = dir.path().into();
    let destinations = config.destinations()?;
    assert_eq!(destinations.len(), 2);
    for (dest, name) in destinations.iter().zip(["items", "orders"]) {
        assert_eq!(dest.directory, dir.path().join(name));
        assert!(dest.directory.join("table").is_dir());
    }
    let managed: Config = toml::from_str(&format!(
        r#"{base}
        [s3_tables]
        table_bucket_arn = "arn:aws:s3tables:eu-west-2:123456789012:bucket/shop"
        namespace = "demo"
    "#
    ))?;
    assert_eq!(managed.version(), 2);
    let mut target = managed.s3_tables.unwrap();
    assert!(target.table.is_none());
    assert_eq!(target.checkpoint_region()?, "eu-west-2");
    target.region = Some("us-east-2".into());
    assert_eq!(target.checkpoint_region()?, "us-east-2");
    Ok(())
}

#[test]
#[ignore = "run by tests/e2e/run.py with the wide PostgreSQL publication"]
fn live_contract_under_publication_pressure() -> TestResult<()> {
    let config: Config = toml::from_str(&fs::read_to_string(env::var("POSTBERG_WIDE_CONFIG")?)?)?;
    let source = config.source.as_ref().unwrap();
    let password = env::var("PGPASSWORD")?;
    let rt = crate::runtime()?;
    let mut credits = Credits::default();
    let (mut pg, lineage) = rt.block_on(connect_source(
        source,
        &password,
        config.wire_limit(),
        &mut credits,
    ))?;
    let evidence = lineage.attributes.values().map(String::len).sum::<usize>();
    assert!(evidence > 1 << 20);
    assert!(
        credits.bytes()
            >= config.wire_limit() as usize
                + postberg_pg::contract_buffer_bytes(lineage.tables.len())
                + evidence
    );
    let cert = rt.block_on(pg.certification(&password, lineage.attributes))?;
    // Leave no room for a second contract while a worker holds its credits.
    std::thread::scope(|scope| -> TestResult<()> {
        let (ready, held) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let available = postberg_engine::memory_budget().ceiling - credits.bytes();
        let worker = scope.spawn(move || -> TestResult<()> {
            let catalog = Credits::catalog()?;
            let _flight = Credits::reserve(available - catalog.bytes())?;
            ready.send(())?;
            wait.recv()?;
            Ok(())
        });
        held.recv()?;
        let mut second = Credits::default();
        let result = rt.block_on(async {
            // A fresh materialization must be denied. The original verifier
            // can still stream through its already reserved buffer.
            let err = pg
                .lineage(&password, |n| second.grow(n).map_err(to_pg))
                .await
                .err()
                .ok_or_raise(|| CliError::new("unadmitted SQL contract"))?;
            assert!(err.to_string().contains("memory budget exhausted"), "{err}");
            cert.verify().await.map_err(from_exn)
        });
        release.send(())?;
        worker.join().unwrap()?;
        result?;
        Ok(())
    })
}

#[test]
#[ignore = "run by tests/e2e/run.py to seed an interrupted six-table bootstrap"]
fn interrupt_mixed_bootstrap() -> TestResult<()> {
    let config: Config = toml::from_str(&fs::read_to_string(env::var("POSTBERG_MIXED_CONFIG")?)?)?;
    let source = config.source.as_ref().unwrap();
    let names = source.table_names()?;
    assert_eq!(names.len(), 6);
    let password = env::var("PGPASSWORD")?;
    let rt = crate::runtime()?;
    let mut credits = Credits::default();
    let (mut pg, lineage) = rt.block_on(connect_source(
        source,
        &password,
        config.wire_limit(),
        &mut credits,
    ))?;
    let (mut slot, observation) = live_slot(source, lineage)?;
    let store = config.protected_store()?;
    let destinations = config.destinations()?;
    slot.claim(&*store, 1, observation.is_some(), config.wire_limit())?;
    let export = rt.block_on(pg.create_owned_slot(&password))?;
    slot.creation_consistent_point_lsn = export.lsn();
    let cp = config.acquire(store.clone(), &slot, 1, &destinations, None)?;
    store.delete(&format!("{}/creating-slot.json", store.root()))?;
    let (lsn, snapshots) = rt.block_on(pg.copy_snapshot_admitted(
        &password,
        Some(export),
        &names,
        Some(&slot.attributes),
        |n| Credits::reserve(n).map_err(to_pg),
    ))?;
    // Reproduce the independent publication outcomes of the old bootstrap.
    for (i, (schema, rows, row_credits)) in snapshots.into_iter().enumerate() {
        let dest = &destinations[i];
        let mut c = Coordinator::open_managed(
            dest.catalog.clone(),
            dest.index(IndexBudget::default())?,
            Some(schema),
            &source.slot,
            3,
            cp.clone(),
            config.binding(&slot, &names[i])?,
        )?;
        c.configure_spill(
            config.spool_dir.as_ref().unwrap(),
            config.tx_spool_threshold_bytes.unwrap(),
        )?;
        assert_eq!(rows.len(), 1);
        for row in rows {
            c.insert(row)?;
        }
        drop(row_credits);
        if i < 5 {
            let error = c.flush(lsn, Crash::AfterLease).unwrap_err();
            assert!(error.to_string().contains("injected crash after lease"));
            let t = cp.table(&c.binding_id()).unwrap();
            assert_eq!(t.last_snapshot_id, 0);
            assert!(cp.pending(&t.binding)?.is_none());
        } else {
            c.flush(lsn, Crash::None)?;
            assert_ne!(c.state().id, 0);
        }
    }
    assert_eq!(cp.root().checkpointed_lsn, 0);
    cp.drain()?;
    Ok(())
}

#[test]
fn manual_compact_and_gc_startup_use_configured_spool_dir() -> TestResult<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    struct ObserveSpoolCatalog {
        inner: Arc<LocalFsCatalog>,
        spool_dir: PathBuf,
        saw_tempdir: Arc<AtomicBool>,
    }
    impl IcebergCatalog for ObserveSpoolCatalog {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn retention(&self) -> Option<postberg_iceberg::Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> postberg_iceberg::Result<serde_json::Value> {
            if std::fs::read_dir(&self.spool_dir)
                .ok()
                .is_some_and(|mut it| it.next().is_some())
            {
                self.saw_tempdir.store(true, Ordering::SeqCst);
            }
            self.inner.metadata()
        }
        fn prepare(&self, s: &postberg_iceberg::State) -> postberg_iceberg::Result<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> postberg_iceberg::Result<Option<postberg_iceberg::State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> postberg_iceberg::Result<()> {
            self.inner.submit(body)
        }
    }

    for cmd in ["compact", "gc"] {
        let dir = tempfile::tempdir()?;
        let spool_dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
        let protected = Arc::new(postberg_iceberg::MemoryStore::default());
        let slot = SlotIncarnation {
            slot_name: "slot".into(),
            source_system_id: "sys".into(),
            database_oid: 7,
            creation_consistent_point_lsn: 1,
            created_at: 1,
            plugin: "pgoutput".into(),
            publication_name: "pub".into(),
            publication_epoch: 1,
            timeline_id: 1,
            timeline_divergence_lsn: None,
            tables: [("items".into(), 1)].into(),
            attributes: Default::default(),
        };
        let cp = Checkpoint::acquire_after_drain(protected, &slot, 1)?;
        cp.trust_external_replacements();
        let config = Config {
            directory: dir.path().to_path_buf(),
            spool_dir: Some(spool_dir.path().to_path_buf()),
            retention: Some(postberg_iceberg::Retention::postberg(
                postberg_iceberg::Exclusion::InceptionExclusion,
                true,
            )),
            ..Default::default()
        };
        let rel = postberg_pg::Relation {
            id: 1,
            namespace: "public".into(),
            name: "items".into(),
            identity: b'd',
            columns: vec![
                postberg_pg::Column {
                    id: 1,
                    name: "id".into(),
                    oid: 25,
                    key: true,
                    typmod: -1,
                    attnum: 0,
                    initial_default: None,
                },
                postberg_pg::Column {
                    id: 2,
                    name: "val".into(),
                    oid: 25,
                    key: false,
                    typmod: -1,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let binding = config.binding(&slot, "items")?;
        {
            let mut c = Coordinator::open_managed(
                cat.clone(),
                Arc::new(LsmPkIndex::open(dir.path().join("pk"))?),
                Some(rel.clone()),
                "slot",
                2,
                cp.clone(),
                binding,
            )?;
            for idx in 1..=5u32 {
                c.insert(vec![
                    postberg_pg::PgValue::Text(format!("a{idx}")),
                    postberg_pg::PgValue::Text("1".into()),
                ])?;
                c.insert(vec![
                    postberg_pg::PgValue::Text(format!("z{idx}")),
                    postberg_pg::PgValue::Text("2".into()),
                ])?;
            }
            c.flush(10, Crash::None)?;
            // Perform external replacement into 5 overlapping L2 files so
            // startup of `compact`/`gc` reconciles + rebuilds the index using
            // `spool_dir` and `compact` also reduces L2 overlap debt.
            let mut rep = c.state().successor();
            rep.files.clear();
            rep.stats.clear();
            for idx in 1..=5u32 {
                let batch = rel.batch(&[
                    vec![
                        postberg_pg::PgValue::Text(format!("a{idx}")),
                        postberg_pg::PgValue::Text("1".into()),
                    ],
                    vec![
                        postberg_pg::PgValue::Text(format!("z{idx}")),
                        postberg_pg::PgValue::Text("2".into()),
                    ],
                ])?;
                let bytes = postberg_iceberg::sorted_parquet(&batch, &[0, 1])?;
                let path = format!("{}/data/ext-rep-{idx}.parquet", cat.store().root());
                let size = bytes.len() as u64;
                cat.store().put(&path, bytes)?;
                rep.files.insert(
                    idx,
                    postberg_iceberg::DataFile {
                        path,
                        size,
                        count: 2,
                        first_row: None,
                        snapshot: rep.id,
                        sequence: rep.sequence,
                        file_sequence_number: Some(rep.sequence),
                        lsn: 10,
                        delete: None,
                    },
                );
            }
            rep.next_file = 5;
            rep.allocate(&cat.metadata()?)?;
            cat.commit(c.state().id, &rep, "replace")?;
        }
        let saw_tempdir = Arc::new(AtomicBool::new(false));
        let spy = Arc::new(ObserveSpoolCatalog {
            inner: cat.clone(),
            spool_dir: spool_dir.path().to_path_buf(),
            saw_tempdir: saw_tempdir.clone(),
        });
        let dest = Destination {
            name: Some("items".into()),
            directory: dir.path().to_path_buf(),
            catalog: spy,
        };
        // Plant both a simulated crashed Postberg-owned staging directory (must be swept)
        // and an unrelated unmarked `.tmpUNRELATED` directory (must be preserved).
        let stale = spool_dir.path().join(".postberg-tmp-CRASHED");
        fs::create_dir_all(&stale).map_err(failure)?;
        fs::write(
            stale.join(".postberg-spool-v1.lock"),
            b"postberg-spool-v1\n",
        )
        .map_err(failure)?;
        fs::write(stale.join("live"), b"stale").map_err(failure)?;
        let unrelated = spool_dir.path().join(".tmpUNRELATED");
        fs::create_dir_all(&unrelated).map_err(failure)?;
        fs::write(unrelated.join("keep"), b"keep").map_err(failure)?;

        run_maintenance_with_checkpoint(cmd, &config, 2, vec![dest], Some((cp, slot)))?;
        assert!(
            saw_tempdir.load(Ordering::SeqCst),
            "manual `{cmd}` startup reconciliation must use configured spool_dir"
        );
        assert!(
            !stale.exists(),
            "manual `{cmd}` must sweep stale Postberg-owned staging directory on startup"
        );
        assert!(
            unrelated.exists(),
            "manual `{cmd}` must never delete unrelated unmarked .tmp* directories"
        );
        let leftovers: Vec<_> = fs::read_dir(spool_dir.path())
            .map_err(failure)?
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name != ".tmpUNRELATED")
            .collect();
        assert!(
            leftovers.is_empty(),
            "manual `{cmd}` must leave zero Postberg staging leftovers in spool_dir, found {leftovers:?}"
        );
    }
    Ok(())
}

#[test]
fn exhaustive_compact_drains_multiple_batches_in_one_call() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let spool = dir.path().join("spool");
    fs::create_dir_all(&spool)?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let idx = Arc::new(LsmPkIndex::open(dir.path().join("index"))?);
    let rel = Relation {
        id: 1,
        namespace: "public".into(),
        name: "many_files".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut c = Coordinator::open(cat, idx, Some(rel), "slot", 3)?;
    c.configure_spill(&spool, 4 << 20)?;
    c.configure_compaction(postberg_engine::CompactionLimits {
        memory: 16 << 20,
        l0_trigger: 4,
        ..Default::default()
    })?;
    // Commit 24 separate small L0 files (6x the single-pass batch cap).
    for batch in 1..=24i32 {
        c.insert(vec![V::I32(batch), V::Text(format!("v{batch}"))])?;
        c.flush(batch as u64 * 10, Crash::None)?;
    }
    assert_eq!(c.state().files.len(), 24);
    let passes = compact(&mut c)?;
    assert!(
        passes >= 2,
        "exhaustive compact must loop across multiple batches, ran {passes}"
    );
    assert_eq!(
        c.state().files.len(),
        1,
        "all 24 small L0 files must consolidate down to 1 clean file"
    );
    assert_eq!(c.live()?.len(), 24);
    Ok(())
}

#[test]
fn snapshot_rows_subtract_only_known_deletions() -> TestResult<()> {
    let mut state = postberg_iceberg::State::default();
    let file: postberg_iceberg::DataFile = serde_json::from_value(serde_json::json!({
        "path": "part", "count": 4, "size": 20, "snapshot": 1, "sequence": 1, "lsn": 2
    }))?;
    state.files.insert(1, file);
    assert_eq!(metrics::estimated_rows(&state), 4);
    state.stats.entry(1).or_default().deleted = 1;
    assert_eq!(metrics::estimated_rows(&state), 3);
    Ok(())
}

#[test]
fn legacy_checkpoint_is_reused_only_when_default_root_is_absent() -> TestResult {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        r#"
[sync]
directory="./work"
[destination]
kind="iceberg-s3"
warehouse="./lake"
table="items"
"#,
    )?;
    let mut cfg = Config::from_file(&path)?;
    assert!(cfg.retention.is_some());
    let new = cfg.protected_store()?;
    assert!(new.root().ends_with("/lake/_postberg_state/default"));
    let old = LocalStore::new(&dir.path().join("lake/_postberg_checkpoints/default"))?;
    old.put(&format!("{}/root.json", old.root()), vec![1])?;
    assert_eq!(cfg.protected_store()?.root(), old.root());
    cfg.checkpoint_location = Some(new.root().to_owned());
    assert_eq!(cfg.protected_store()?.root(), new.root());
    cfg.checkpoint_location = None;
    new.put(&format!("{}/root.json", new.root()), vec![2])?;
    assert_eq!(cfg.protected_store()?.root(), new.root());
    Ok(())
}

#[test]
fn local_iceberg_warehouse_auto_advances_checkpoint_epoch_on_restart() -> TestResult {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        r#"
[scratch]
directory = "./work"
[destination]
type = "iceberg"
uri = "./lake"
"#,
    )?;
    let cfg = Config::from_file(&path)?;
    assert!(!cfg.is_remote_destination());
    let store = cfg.protected_store()?;
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 1);
    let slot = SlotIncarnation {
        slot_name: "default".into(),
        source_system_id: "sys".into(),
        database_oid: 7,
        creation_consistent_point_lsn: 1,
        created_at: 1,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        tables: [("items".into(), 1)].into(),
        attributes: Default::default(),
    };
    let _cp = Checkpoint::acquire_after_drain(store.clone(), &slot, 1)?;
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 2);

    let remote_path = dir.path().join("remote.toml");
    std::fs::write(
        &remote_path,
        r#"
[scratch]
directory = "./work"
[destination]
type = "iceberg"
uri = "s3://lakehouse/raw"
region = "us-east-1"
[advanced]
writer_epoch = 3
"#,
    )?;
    let remote_cfg = Config::from_file(&remote_path)?;
    assert!(remote_cfg.is_remote_destination());
    Ok(())
}

#[test]
fn workspace_overlay_resolves_relative_files_and_scoped_credentials() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("config.toml");
    let ws = dir.path().join("project");
    std::fs::create_dir(&ws)?;
    std::fs::write(ws.join("key"), "test-secret\n")?;
    std::fs::write(
        ws.join("Goosefile.toml"),
        r#"
[catalogs.raw]
type="iceberg"
uri="./lake/raw"
read_only=true
[profiles.prod.catalogs.raw]
uri="s3://bucket/raw"
auth="writer"
[auth.writer]
type="s3"
region="us-east-1"
endpoint="https://example.invalid"
access_key_id={literal="test-id"}
secret_access_key={file="key"}
session_token={env="CARGO_PKG_NAME"}
[profiles.chain.catalogs.raw]
uri="s3://bucket/raw"
auth="chain"
[auth.chain]
type="aws_chain"
profile="writer"
"#,
    )?;
    std::fs::write(
        &file,
        r#"
[scratch]
directory="./work"
[destination]
workspace="project/Goosefile.toml"
catalog="raw"
"#,
    )?;
    let cfg = Config::from_file(&file)?;
    assert_eq!(
        cfg.iceberg_s3.unwrap().warehouse,
        format!("file://{}/lake/raw", ws.canonicalize()?.display())
    );
    let cfg = Config::from_file_with(&file, None, Some("prod"))?;
    let cas = cfg.iceberg_s3.as_ref().unwrap();
    assert_eq!(cas.warehouse, "s3://bucket/raw");
    assert_eq!(cas.region.as_deref(), Some("us-east-1"));
    assert_eq!(
        cfg.resolved_iceberg_s3_checkpoint_location()?,
        "s3://bucket/raw/_postberg_state/default"
    );
    let cred = cfg.credentials.unwrap();
    assert_eq!(cred.secret_access_key, "test-secret");
    assert_eq!(cred.session_token.as_deref(), Some(env!("CARGO_PKG_NAME")));
    let cfg = Config::from_file_with(&file, None, Some("chain"))?;
    assert_eq!(
        cfg.iceberg_s3.unwrap().aws_profile.as_deref(),
        Some("writer")
    );

    // `[catalogs.lake] type = "cas"` (including `[profiles.prod.catalogs.lake] type = "cas"`)
    // parses and resolves identically to `type = "iceberg"`.
    std::fs::write(
        ws.join("Goosefile.toml"),
        r#"
version = 1

[defaults]
catalog = "lake"

[auth.lake_s3]
type = "s3"
region = "us-west-2"
endpoint = "http://127.0.0.1:9000"
url_style = "path"
access_key_id = { literal = "cas-id" }
secret_access_key = { file = "key" }

[catalogs.lake]
type = "cas"
uri = "./lake/cas_raw"
read_only = true

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/raw"
auth = "lake_s3"
read_only = true
"#,
    )?;
    std::fs::write(
        &file,
        r#"
[scratch]
directory = "./work"
[destination]
workspace = "project/Goosefile.toml"
catalog = "lake"
"#,
    )?;
    let cas_local = Config::from_file(&file)?;
    assert!(!cas_local.is_remote_destination());
    assert_eq!(
        cas_local.iceberg_s3.as_ref().unwrap().warehouse,
        format!("file://{}/lake/cas_raw", ws.canonicalize()?.display())
    );
    let cas_prod = Config::from_file_with(&file, None, Some("prod"))?;
    assert!(cas_prod.is_remote_destination());
    let cas_s3 = cas_prod.iceberg_s3.as_ref().unwrap();
    assert_eq!(cas_s3.warehouse, "s3://company-lake/raw");
    assert_eq!(cas_s3.region.as_deref(), Some("us-west-2"));
    assert_eq!(cas_s3.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
    assert_eq!(
        cas_prod.resolved_iceberg_s3_checkpoint_location()?,
        "s3://company-lake/raw/_postberg_state/default"
    );
    Ok(())
}

#[test]
fn local_state_must_be_disjoint_from_catalog_data_and_scratch() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("config.toml");
    for cp in [
        "./lake/_catalog/x",
        "./lake/ns/t",
        "./lake/a/../ns",
        "./work/checkpoint",
    ] {
        std::fs::write(
            &file,
            format!(
                "[scratch]\ndirectory='{}'\n[destination]\ntype='iceberg'\nuri='file://{}/lake'\nnamespace='ns'\ncheckpoint_location='{cp}'",
                dir.path().join("work").display(),
                dir.path().display()
            ),
        )?;
        assert!(Config::from_file(&file).is_err(), "{cp}");
    }
    assert!(!dir.path().join("lake").exists());
    Ok(())
}

#[test]
fn remote_checkpoint_epoch_clean_shutdown_advances_and_live_zombie_fails_closed() -> TestResult {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("remote.toml");
    std::fs::write(
        &path,
        r#"
[scratch]
directory = "./work"
[destination]
type = "iceberg"
uri = "s3://lakehouse/raw"
region = "us-east-1"
[advanced]
writer_epoch = 1
"#,
    )?;
    let mut cfg = Config::from_file(&path)?;
    assert!(cfg.is_remote_destination());

    let store = Arc::new(postberg_iceberg::MemoryStore::default());
    let slot = SlotIncarnation {
        slot_name: "default".into(),
        source_system_id: "sys".into(),
        database_oid: 7,
        creation_consistent_point_lsn: 1,
        created_at: 1,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        tables: [("items".into(), 1)].into(),
        attributes: Default::default(),
    };

    // 1. Fresh checkpoint starts at configured epoch 1.
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 1);
    let cp1 = Checkpoint::acquire_after_drain(store.clone(), &slot, 1)?;
    assert_eq!(Checkpoint::inspect_epoch(&*store)?, Some((1, false)));

    // 2. While writer 1 is active (or crashed uncleanly), default config does NOT auto-bump;
    //    re-acquiring with the same epoch fails closed to prevent split-brain zombies.
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 1);
    let zombie_err = Checkpoint::acquire_after_drain(store.clone(), &slot, 1)
        .err()
        .expect("zombie writer at reused epoch must fail");
    assert!(
        zombie_err
            .to_string()
            .contains("stale or reused writer epoch"),
        "expected epoch fence error, got: {zombie_err}"
    );

    // 3. Explicit `--writer-epoch` override strictly uses the provided epoch (rejecting <=1,
    //    allowing explicit takeover at 2).
    cfg.writer_epoch = Some(1);
    cfg.writer_epoch_override = true;
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 1);
    cfg.writer_epoch = Some(2);
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 2);
    let cp2 = Checkpoint::acquire_after_drain(store.clone(), &slot, 2)?;
    assert_eq!(Checkpoint::inspect_epoch(&*store)?, Some((2, false)));

    // 4. Clean graceful shutdown (`cp.drain()`) persists `clean_shutdown = true`; routine restarts
    //    with unchanged `postberg.toml` (writer_epoch = 1) automatically bump 2 -> 3.
    cp2.drain()?;
    assert_eq!(Checkpoint::inspect_epoch(&*store)?, Some((2, true)));
    cfg.writer_epoch = Some(1);
    cfg.writer_epoch_override = false;
    let next_epoch = cfg.checkpoint_epoch(&*store)?;
    assert_eq!(next_epoch, 3);
    // Two racing restarts both compute epoch 3; CAS lets exactly one win and fences the other!
    let cp3 = Checkpoint::acquire_after_drain(store.clone(), &slot, next_epoch)?;
    assert_eq!(Checkpoint::inspect_epoch(&*store)?, Some((3, false)));
    assert!(
        Checkpoint::acquire_after_drain(store.clone(), &slot, next_epoch).is_err(),
        "concurrent racing restart at the same epoch must be fenced"
    );

    // 5. Opt-in `auto_bump_epoch = true` advances past an unclean shutdown (3 -> 4), while leaving
    //    `active_sweep` / `drained_sweep` fencing intact.
    drop(cp1);
    drop(cp3);
    cfg.auto_bump_epoch = Some(true);
    assert_eq!(cfg.checkpoint_epoch(&*store)?, 4);
    let _cp4 = Checkpoint::acquire_after_drain(store.clone(), &slot, 4)?;
    assert_eq!(Checkpoint::inspect_epoch(&*store)?, Some((4, false)));
    Ok(())
}

#[test]
fn cli_parser_supports_version_equals_syntax_writer_epoch_and_filters_empty_env() -> TestResult {
    let empty_env = |k: &str| match k {
        "GOOSE_WORKSPACE"
        | "GOOSE_PROFILE"
        | "POSTBERG_WRITER_EPOCH"
        | "POSTBERG_AUTO_BUMP_EPOCH" => Some("   ".into()),
        _ => None,
    };

    assert_eq!(
        parse_cli_args(["--version"], empty_env)?,
        CliAction::Version
    );
    assert_eq!(parse_cli_args(["-V"], empty_env)?, CliAction::Version);
    assert_eq!(
        parse_cli_args(["run", "--version"], empty_env)?,
        CliAction::Version
    );

    // Empty env vars are ignored cleanly; `--flag=value` works for global & subcommand flags.
    let CliAction::Command(parsed) = parse_cli_args(
        [
            "-w=/tmp/ws/Goosefile.toml",
            "--profile=prod",
            "run",
            "--config=/tmp/postberg.toml",
            "--iceberg-version=3",
            "--metrics-addr=",
            "--writer-epoch=7",
            "--chunk-max-rows=500",
            "--chunk-max-bytes=1048576",
        ],
        empty_env,
    )?
    else {
        panic!("expected command action");
    };
    assert_eq!(parsed.cmd, "run");
    assert_eq!(
        parsed.workspace,
        Some(PathBuf::from("/tmp/ws/Goosefile.toml"))
    );
    assert_eq!(parsed.profile.as_deref(), Some("prod"));
    assert_eq!(parsed.config_path.as_deref(), Some("/tmp/postberg.toml"));
    assert_eq!(parsed.version, Some(3));
    assert_eq!(parsed.metrics_addr_override.as_deref(), Some(""));
    assert_eq!(parsed.writer_epoch_override, Some(7));
    assert_eq!(parsed.auto_bump_epoch_override, None);
    assert_eq!(parsed.chunk_max_rows, 500);
    assert_eq!(parsed.chunk_max_bytes, 1_048_576);

    // Env `POSTBERG_WRITER_EPOCH` & `POSTBERG_AUTO_BUMP_EPOCH`, overridden by CLI flag.
    let populated_env = |k: &str| match k {
        "GOOSE_WORKSPACE" => Some("/env/Goosefile.toml".into()),
        "GOOSE_PROFILE" => Some("staging".into()),
        "POSTBERG_WRITER_EPOCH" => Some("4".into()),
        "POSTBERG_AUTO_BUMP_EPOCH" => Some("true".into()),
        _ => None,
    };
    let CliAction::Command(from_env) = parse_cli_args(["status"], populated_env)? else {
        panic!("expected command");
    };
    assert_eq!(from_env.writer_epoch_override, Some(4));
    assert_eq!(from_env.auto_bump_epoch_override, Some(true));
    assert_eq!(from_env.profile.as_deref(), Some("staging"));

    let CliAction::Command(cli_wins) =
        parse_cli_args(["run", "--writer-epoch", "9"], populated_env)?
    else {
        panic!("expected command");
    };
    assert_eq!(cli_wins.writer_epoch_override, Some(9));

    // Negative cases: 0/invalid epoch, empty required flags, invalid bool env.
    for bad in [
        vec!["run", "--writer-epoch=0"],
        vec!["run", "--writer-epoch=abc"],
        vec!["run", "--writer-epoch="],
        vec!["--profile=", "status"],
        vec!["--workspace=", "status"],
        vec!["status", "--config="],
        vec!["status", "--offline=true"],
    ] {
        assert!(
            parse_cli_args(bad.clone(), empty_env).is_err(),
            "expected failure for {bad:?}"
        );
    }
    assert!(
        parse_cli_args(["run"], |k| {
            (k == "POSTBERG_WRITER_EPOCH").then(|| "0".into())
        })
        .is_err()
    );
    assert!(
        parse_cli_args(["run"], |k| {
            (k == "POSTBERG_AUTO_BUMP_EPOCH").then(|| "maybe".into())
        })
        .is_err()
    );
    Ok(())
}

#[test]
fn workspace_ssot_supports_includes_profiles_remove_auth_none_and_iceberg_rest() -> TestResult {
    let dir = tempfile::tempdir()?;
    let ws_dir = dir.path().join("ws");
    std::fs::create_dir_all(&ws_dir)?;
    std::fs::write(ws_dir.join("rest.tok"), "bearer-from-file\n")?;
    std::fs::write(ws_dir.join("s3.key"), "scoped-s3-secret\n")?;
    std::fs::write(
        ws_dir.join("base.toml"),
        r#"
[auth.rest_tok]
type = "bearer"
token = { file = "rest.tok" }

[auth.scoped_minio]
type = "s3"
endpoint = "http://127.0.0.1:9000"
region = "us-east-1"
url_style = "path"
access_key_id = { literal = "minioadmin" }
secret_access_key = { file = "s3.key" }
scope = "s3://warehouse/"

[catalogs.rest_lake]
type = "iceberg_rest"
uri = "http://127.0.0.1:8181"
warehouse = "s3a://warehouse/prod"
prefix = "lake"
auth = "rest_tok"

[catalogs.removable]
type = "iceberg"
uri = "s3a://warehouse/dropme"
auth = "scoped_minio"
"#,
    )?;
    std::fs::write(
        ws_dir.join("Goosefile.toml"),
        r#"
include = ["base.toml"]

[auth.oauth_prod]
type = "oauth2"
token_url = "https://auth.example.invalid/oauth/token"
client_id = { literal = "cid" }
client_secret = { literal = "csec" }
scope = "catalog"

[profiles.oauth.catalogs.rest_lake]
auth = "oauth_prod"

[profiles.open.catalogs.rest_lake]
auth = "none"

[profiles.open.catalogs.removable]
remove = true
"#,
    )?;

    let cfg_path = dir.path().join("postberg.toml");
    std::fs::write(
        &cfg_path,
        r#"
[source]
host = "127.0.0.1"
database = "app"
user = "postberg"
slot = "slot1"
publication = "pub1"
table = "orders"

[destination]
workspace = "ws"
catalog = "rest_lake"
checkpoint_location = "s3://warehouse/_postberg_state/slot1"

[scratch]
directory = "./work"
"#,
    )?;

    // Default profile: directory discovery finds ws/Goosefile.toml, resolves include,
    // binds iceberg_rest with Bearer auth + scoped S3 path-style credentials!
    let cfg = Config::from_file(&cfg_path)?;
    assert_eq!(cfg.destination_kind(), config::DestinationKind::Rest);
    let r = cfg.remote.as_ref().unwrap();
    assert_eq!(r.uri.as_deref(), Some("http://127.0.0.1:8181"));
    assert_eq!(r.warehouse.as_deref(), Some("s3a://warehouse/prod"));
    assert_eq!(r.prefix.as_deref(), Some("lake"));
    assert_eq!(r.endpoint, "http://127.0.0.1:9000");
    assert_eq!(r.region, "us-east-1");
    assert_eq!(r.s3_url_style, postberg_iceberg::S3UrlStyle::Path);
    assert!(matches!(
        cfg.rest_auth,
        Some(RestAuth::Bearer(ref t)) if t == "bearer-from-file"
    ));
    assert_eq!(
        cfg.credentials.as_ref().unwrap().secret_access_key,
        "scoped-s3-secret"
    );

    // Profile `oauth`: switches REST auth to OAuth2 client_credentials.
    let cfg_oauth = Config::from_file_with(&cfg_path, None, Some("oauth"))?;
    assert!(matches!(
        cfg_oauth.rest_auth,
        Some(RestAuth::Oauth2 {
            ref token_url,
            ref client_id,
            ref client_secret,
            ..
        }) if token_url.as_deref() == Some("https://auth.example.invalid/oauth/token")
            && client_id == "cid"
            && client_secret == "csec"
    ));

    // Profile `open`: clears auth via `auth = "none"` and removes `removable`.
    let cfg_open = Config::from_file_with(&cfg_path, None, Some("open"))?;
    assert!(cfg_open.rest_auth.is_none());

    // Selecting `removable` under base succeeds (`s3a://` normalized to `s3://`),
    // while under `open` profile (`remove = true`) it fails cleanly as unknown catalog!
    let rem_path = dir.path().join("removable.toml");
    std::fs::write(
        &rem_path,
        r#"
[destination]
workspace = "ws/Goosefile.toml"
catalog = "removable"
[scratch]
directory = "./work"
"#,
    )?;
    let cfg_rem = Config::from_file(&rem_path)?;
    assert_eq!(
        cfg_rem.iceberg_s3.as_ref().unwrap().warehouse,
        "s3://warehouse/dropme"
    );
    assert_eq!(
        cfg_rem.iceberg_s3.as_ref().unwrap().s3_url_style,
        postberg_iceberg::S3UrlStyle::Path
    );
    assert!(Config::from_file_with(&rem_path, None, Some("open")).is_err());
    Ok(())
}
