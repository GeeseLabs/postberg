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

//! One pgoutput stream, one flush window and one durable checkpoint per table.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use exn::OptionExt;
use exn::ensure;
use postberg_engine::CompactionReady;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::Credits;
#[cfg(test)]
use postberg_engine::EngineError;
use postberg_engine::Installed;
use postberg_engine::MUTATION_HEADROOM;
use postberg_engine::admission::CreditPool;
use postberg_engine::admission::MemDiskController;
use postberg_engine::admission::MemDiskLevel;
use postberg_engine::admission::ProgressWatchdog;
use postberg_engine::admission::Sample;
use postberg_engine::admission::SpoolLimits;
use postberg_engine::admission::SpoolQuota;
use postberg_engine::checkpoint::Checkpoint;
use postberg_pg::Event;
use postberg_pg::HeartbeatWriter;
use postberg_pg::Replication;
use postberg_pg::WalHealthSnapshot;
use postberg_pg::WalLagLevel;
use postberg_pg::WalMonitor;
use postberg_pg::publish_checkpoint;
use tokio::runtime::Runtime;

use crate::Config;
use crate::error::CliError;
use crate::error::Result;
use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_engine;
use crate::sequencer::Sequencer;
use crate::transactions::CommittedChanges;
use crate::transactions::Transactions;

#[cfg(test)]
const FIXTURE_THRESHOLD: usize = 8 << 20;

/// Returned when `MEM_DISK == RED` persists with an empty obligation queue so the outer
/// reconnect loop can disconnect, release transient state, and reconnect under the same
/// `ProgressWatchdog`.
#[derive(Debug)]
pub struct RedDrainDisconnect;
impl std::fmt::Display for RedDrainDisconnect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MEM_DISK RED with empty queue; disconnecting to drain and reconnect")
    }
}
impl std::error::Error for RedDrainDisconnect {}

struct Table {
    coordinator: Coordinator,
    dirty_at: Option<u64>,
    automatic_base: Option<u64>,
    automatic_class: Option<postberg_engine::Class>,
    skipped_automatic: std::collections::BTreeSet<(u64, postberg_engine::Class)>,
    worker: Option<JoinHandle<postberg_engine::Result<CompactionReady>>>,
    cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl Table {
    fn shutdown_worker(&mut self) {
        if let Some(flag) = self.cancel.take() {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(handle) = self.worker.take() {
            let _ = self.automatic_class.take();
            let _ = self.automatic_base.take();
            match handle.join() {
                Ok(Ok(ready)) => {
                    let _ = self.coordinator.discard_compaction(ready);
                }
                Ok(Err(_)) | Err(_) => {
                    self.coordinator.cancel_compaction();
                }
            }
        }
    }

    #[cfg(test)]
    fn flush(&mut self, end: u64) -> Result<()> {
        self.coordinator.flush(end, Crash::None).map_err(from_exn)?;
        self.dirty_at = None;
        Ok(())
    }

    fn poll(&mut self) -> Result<bool> {
        if self.worker.as_ref().is_some_and(|h| h.is_finished()) {
            let _ = self.cancel.take();
            let joined = self
                .worker
                .take()
                .unwrap()
                .join()
                .map_err(|_| exn::Exn::new(CliError::new("compaction worker failed")))?;
            let class = self.automatic_class.take();
            let base_snap = self.automatic_base.take();
            let ready = match joined {
                Ok(ready) => ready,
                Err(e)
                    if postberg_engine::find_error::<postberg_engine::CompactionCancelled>(&e)
                        .is_some() =>
                {
                    self.coordinator.cancel_compaction();
                    return Ok(false);
                }
                Err(e)
                    if postberg_engine::find_error::<postberg_engine::CompactionCapacity>(&e)
                        .is_some()
                        && class.is_some() =>
                {
                    self.coordinator.cancel_compaction();
                    let base = base_snap.unwrap_or_else(|| self.coordinator.state().id);
                    self.skipped_automatic.retain(|(id, _)| *id == base);
                    if let Some(class) = class {
                        self.skipped_automatic.insert((base, class));
                    }
                    return Ok(false);
                }
                Err(e) => {
                    self.coordinator.cancel_compaction();
                    return Err(from_exn(e));
                }
            };
            if self.coordinator.can_finish(&ready) {
                match self.coordinator.finish(ready, Crash::None) {
                    Ok(()) => {
                        self.skipped_automatic.clear();
                    }
                    Err(e)
                        if postberg_engine::find_error::<postberg_engine::NoDebtProgress>(&e)
                            .is_some() =>
                    {
                        let base = self.coordinator.state().id;
                        self.skipped_automatic.retain(|(id, _)| *id == base);
                        if let Some(class) = class {
                            self.skipped_automatic.insert((base, class));
                        }
                    }
                    Err(e) => return Err(from_exn(e)),
                }
            } else {
                self.coordinator
                    .discard_compaction(ready)
                    .map_err(from_exn)?;
            }
        }
        Ok(self.worker.is_some())
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        self.shutdown_worker();
    }
}

type PublicationResults = Vec<(usize, postberg_engine::Result<Installed>)>;
struct Flight {
    end: u64,
    largest: usize,
    workers: Vec<JoinHandle<PublicationResults>>,
}
impl Flight {
    fn join(mut self) -> Result<PublicationResults> {
        // Always drain sibling workers, including after a panic.
        let results: Vec<_> = self.workers.drain(..).map(JoinHandle::join).collect();
        let mut installed = Vec::new();
        for worker in results {
            installed.extend(
                worker.map_err(|_| exn::Exn::new(CliError::new("publication worker failed")))?,
            );
        }
        Ok(installed)
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
type AdmissionGate = Box<dyn FnOnce(usize) -> postberg_engine::Result<()> + Send>;
#[cfg(test)]
type ReplayGate = Box<dyn FnOnce(usize) -> Result<()> + Send>;

type RelationResolver = Box<
    dyn Fn(&postberg_pg::Relation, &postberg_pg::Relation, u32) -> Result<postberg_pg::Relation>
        + Send,
>;

type PartitionLeavesRefresher = Box<dyn Fn(&[u32]) -> Result<BTreeMap<u32, Vec<u32>>> + Send>;

type TablesRetiredHook = Box<dyn Fn(&[String]) + Send>;

#[derive(Default)]
struct GcWorkerOutcome {
    expired_snapshots: u64,
    deleted_objects: u64,
    deleted_metadata_files: u64,
    errors: u64,
    last_error: Option<String>,
}

#[derive(Default)]
struct OnlineGcWorker {
    worker: Option<JoinHandle<GcWorkerOutcome>>,
    cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl OnlineGcWorker {
    fn is_running(&self) -> bool {
        self.worker.is_some()
    }

    fn is_finished(&self) -> bool {
        self.worker.as_ref().is_some_and(JoinHandle::is_finished)
    }

    fn cancel_and_join(&mut self) {
        if let Some(flag) = self.cancel.take() {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for OnlineGcWorker {
    fn drop(&mut self) {
        self.cancel_and_join();
    }
}

pub struct ReplicationLoop {
    verify: Box<dyn Fn() -> Result<()> + Send>,
    resolve_relation: RelationResolver,
    refresh_partition_leaves: Option<PartitionLeavesRefresher>,
    tables: Vec<Table>,
    routes: HashMap<u32, usize>,
    partition_leaves: BTreeMap<u32, Vec<u32>>,
    sequencer: Sequencer,
    checkpoint: Arc<Checkpoint>,
    spool_dir: PathBuf,
    threshold: usize,
    inflight: Option<Flight>,
    #[cfg(test)]
    upload_gate: Option<std::sync::mpsc::Receiver<()>>,
    #[cfg(test)]
    admission_gate: Option<AdmissionGate>,
    #[cfg(test)]
    replay_gate: Option<ReplayGate>,
    poisoned: bool,
    interval: Duration,
    max_events: usize,
    compaction_threshold: usize,
    waiting: BTreeMap<(usize, postberg_engine::Class), Instant>,
    dispatches: u64,

    overlay_bytes: usize,
    #[cfg(test)]
    peak_overlay_bytes: usize,
    pending_lsn: u64,
    pending_events: usize,
    first_dirty_at: Option<Instant>,
    mem_disk: MemDiskController,
    wal_lag: WalLagLevel,
    wal_headroom: Option<u64>,
    wal_lag_bytes: u64,
    wal_tte_seconds: Option<u64>,
    spool_limits: SpoolLimits,
    allow_tmp_spool: bool,
    heartbeat_interval: Duration,
    heartbeat_write_timeout: Duration,
    wal_elevated: Duration,
    wal_critical: Duration,
    db_free_storage_bytes: Option<u64>,
    #[cfg(test)]
    max_no_progress_replays: u32,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    metrics: Option<crate::metrics::MetricsRegistry>,
    aimd: Arc<postberg_iceberg::S3AimdLimiter>,
    last_memory_used_bytes: u64,
    last_disk_used_bytes: u64,
    last_disk_limit_bytes: u64,
    reload_rx: Option<std::sync::mpsc::Receiver<Vec<String>>>,
    on_tables_retired: Option<TablesRetiredHook>,
    removed_tables: std::collections::BTreeSet<String>,
    pending_added_tables: std::collections::BTreeSet<String>,
    gc_policy: Option<postberg_iceberg::Retention>,
    gc_interval: Duration,
    last_gc_at: Instant,
    gc_worker: OnlineGcWorker,
    gc_runs: u64,
    gc_expired_snapshots: u64,
    gc_deleted_objects: u64,
    gc_deleted_metadata_files: u64,
    gc_errors: u64,
}

/// Bounded exponential backoff controller for transient reconnects (PG walsender
/// disconnects, transient transport drops) that aborts immediately on shutdown.
pub struct ReconnectBackoff {
    initial: Duration,
    max_delay: Duration,
    max_attempts: u32,
    attempts: u32,
}

impl ReconnectBackoff {
    pub fn new(initial: Duration, max_delay: Duration, max_attempts: u32) -> Self {
        Self {
            initial: initial.max(Duration::from_millis(1)),
            max_delay: max_delay.max(initial),
            max_attempts: max_attempts.max(1),
            attempts: 0,
        }
    }

    pub fn reset(&mut self) {
        self.attempts = 0;
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Compute the next backoff delay, or `None` once `max_attempts` is exhausted.
    pub fn next_delay(&mut self) -> Option<Duration> {
        if self.attempts >= self.max_attempts {
            return None;
        }
        let shift = self.attempts.min(16);
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let delay = self.initial.saturating_mul(factor).min(self.max_delay);
        self.attempts += 1;
        Some(delay)
    }

    /// Sleep for the next backoff interval, aborting immediately and returning `false`
    /// if `shutdown` becomes `true` or the retry budget is exhausted.
    pub fn wait_or_shutdown(&mut self, shutdown: &std::sync::atomic::AtomicBool) -> Option<bool> {
        if shutdown.load(std::sync::atomic::Ordering::Acquire) {
            return Some(false);
        }
        let delay = self.next_delay()?;
        let step = Duration::from_millis(25);
        let mut remaining = delay;
        while !remaining.is_zero() {
            if shutdown.load(std::sync::atomic::Ordering::Acquire) {
                return Some(false);
            }
            let chunk = remaining.min(step);
            std::thread::sleep(chunk);
            remaining = remaining.saturating_sub(chunk);
        }
        Some(!shutdown.load(std::sync::atomic::Ordering::Acquire))
    }
}

/// Typed marker error identifying a transient PostgreSQL transport or
/// walsender disconnect originating from the replication stream or heartbeat.
#[derive(Debug)]
pub struct PgTransportDisconnect(pub String);

impl std::fmt::Display for PgTransportDisconnect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PostgreSQL transport disconnect: {}", self.0)
    }
}

impl std::error::Error for PgTransportDisconnect {}

/// Classify a PostgreSQL replication stream or heartbeat error and attach
/// [`PgTransportDisconnect`] solely from typed transport/protocol metadata:
/// underlying transient [`std::io::ErrorKind`], PostgreSQL `SQLSTATE` codes
/// (`57P01`/`57P02`/`57P03`/`08000`/`08003`/`08006`), or typed
/// [`postberg_pg::PgDisconnectKind`]. Non-PG errors never pass through here.
pub(crate) fn classify_pg_transport(err: exn::Exn<postberg_pg::PgError>) -> exn::Exn<CliError> {
    let summary = err.to_string();
    let mut is_transient = false;
    let mut stack = vec![err.frame()];
    while let Some(frame) = stack.pop() {
        if let Some(io_err) = frame.error().downcast_ref::<std::io::Error>()
            && postberg_pg::is_transient_io_error_kind(io_err.kind())
        {
            is_transient = true;
            break;
        }
        if let Some(pg_err) = frame.error().downcast_ref::<postberg_pg::PgError>()
            && pg_err.is_transient_disconnect()
        {
            is_transient = true;
            break;
        }
        stack.extend(frame.children());
    }
    let cli = from_exn(err);
    if is_transient {
        cli.raise(PgTransportDisconnect(summary))
            .raise(CliError::new("PostgreSQL transport disconnected"))
    } else {
        cli
    }
}

/// Classify whether a replication error is a transient PostgreSQL transport /
/// walsender disconnect eligible for bounded exponential-backoff reconnect.
pub fn is_transient_pg_disconnect(err: &exn::Exn<CliError>) -> bool {
    crate::error::find_error::<PgTransportDisconnect>(err).is_some()
}

const REPLAY_ALLOWANCE: usize = MUTATION_HEADROOM + (32 << 20) + (128 << 20);

impl ReplicationLoop {
    // A worker may wake as soon as a frame or seal drops its lease.
    // Spill mutable rows first if returning the scratch alone won't suffice.
    fn make_worker_room(&mut self, returning: usize) -> Result<()> {
        if let Some(flight) = &self.inflight {
            let needed = flight.largest;
            while self.overlay_bytes > 0 && Credits::available() + returning < needed {
                self.spill_largest()?;
            }
        }
        Ok(())
    }

    fn spill_largest(&mut self) -> Result<()> {
        spill_largest(self.tables.iter_mut(), &mut self.overlay_bytes)
    }
}

fn spill_largest<'a>(
    tables: impl Iterator<Item = &'a mut Table>,
    overlay_bytes: &mut usize,
) -> Result<()> {
    let largest = tables
        .map(|t| &mut t.coordinator)
        .max_by_key(|c| c.overlay_bytes())
        .ok_or_raise(|| CliError::new("missing mutable overlay"))?;
    let bytes = largest.overlay_bytes();
    largest.spill_overlay().map_err(from_exn)?;
    *overlay_bytes -= bytes;
    Ok(())
}

impl CommittedChanges for &mut ReplicationLoop {
    fn reserve_replay(&mut self, scratch: usize) -> Result<Credits> {
        // Leave room for the next mutation without forcing tiny overlays to
        // spill after every row. The ledger still checks the full allowance.
        let overlay = postberg_engine::memory_budget().overlay;
        let spill_at = overlay - MUTATION_HEADROOM.min(overlay / 4);
        loop {
            let wait = self.overlay_bytes == 0 && self.inflight.is_none();
            if self.overlay_bytes <= spill_at
                && let Some(credits) =
                    Credits::replay(scratch, REPLAY_ALLOWANCE, wait).map_err(from_exn)?
            {
                #[cfg(test)]
                if let Some(gate) = self.replay_gate.take() {
                    gate(credits.bytes())?;
                }
                return Ok(credits);
            }
            if self.overlay_bytes > 0 {
                self.spill_largest()?;
            } else {
                self.finish()?;
            }
        }
    }
    fn seal(&mut self, end: u64) -> Result<()> {
        self.overlay_bytes = 0;
        for t in &mut self.tables {
            if t.dirty_at == Some(end) {
                t.coordinator.seal_commit().map_err(from_exn)?;
            }
            self.overlay_bytes += t.coordinator.overlay_bytes();
        }
        self.make_worker_room(0)
    }
    fn index_bytes(&self, oid: u32, tuple: &postberg_pg::Tuple) -> Option<usize> {
        Some(
            self.tables[*self.routes.get(&oid)?]
                .coordinator
                .index_entry_bound(tuple),
        )
    }
    fn begin(
        &mut self,
        end: u64,
        truncates: BTreeSet<u32>,
        relations: BTreeSet<u32>,
        index_bytes: BTreeMap<u32, usize>,
    ) -> Result<()> {
        ensure!(
            end > self.pending_lsn,
            CliError::new("non-monotonic transaction end")
        );
        // Replay destructively takes active entries on the first mutation.
        // Drain the entire prior prefix here, before touching any table or
        // applying a schema-epoch Relation boundary.
        let overflow = index_bytes.iter().any(|(oid, bytes)| {
            self.routes.get(oid).is_some_and(|&i| {
                let table = &self.tables[i];
                table.dirty_at.is_some()
                    && end > table.coordinator.acknowledged()
                    && table.coordinator.would_exceed_index(*bytes)
            })
        });
        let relation_boundary = relations.iter().any(|oid| self.routes.contains_key(oid))
            && (self.inflight.is_some() || self.first_dirty_at.is_some());
        if overflow
            || relation_boundary
            || truncates.iter().any(|oid| self.routes.contains_key(oid))
        {
            self.flush()?;
        }
        Ok(())
    }
    fn poison(&mut self) {
        self.poisoned = true;
        self.tables.clear();
        self.routes.clear();
    }
    fn apply(&mut self, end: u64, tx_xid: u32, event: Event, credits: &mut Credits) -> Result<()> {
        let oid = match &event {
            Event::Relation(rel) => {
                if self.removed_tables.contains(&rel.name) {
                    self.routes.remove(&rel.id);
                    return Ok(());
                }
                let Some(index) = self.tables.iter().position(|t| {
                    let current = t.coordinator.relation();
                    current.namespace == rel.namespace && current.name == rel.name
                }) else {
                    ensure!(
                        !self
                            .tables
                            .iter()
                            .any(|t| t.coordinator.relation().id == rel.id),
                        CliError::new("source relation renamed")
                    );
                    self.routes.remove(&rel.id);
                    return Ok(());
                };
                // Remember the mapping even when this transaction was already published.
                ensure!(
                    self.tables[index].coordinator.relation().id == rel.id,
                    CliError::new("source table changed")
                );
                self.routes.insert(rel.id, index);
                rel.id
            }
            Event::Insert { rel, .. } | Event::Delete { rel, .. } | Event::Update { rel, .. } => {
                *rel
            }
            Event::Truncate {
                relations, cascade, ..
            } => {
                if relations.iter().any(|oid| !self.routes.contains_key(oid))
                    && let Some(refresher) = &self.refresh_partition_leaves
                {
                    let root_oids: Vec<u32> = self.routes.keys().copied().collect();
                    let refreshed = refresher(&root_oids)?;
                    for (root, leaves) in refreshed {
                        self.partition_leaves.insert(root, leaves);
                    }
                }
                for (&root_oid, leaves) in &self.partition_leaves {
                    if self.routes.contains_key(&root_oid) {
                        postberg_pg::validate_partition_truncate(
                            root_oid,
                            leaves,
                            &[],
                            relations,
                            *cascade,
                        )
                        .map_err(from_exn)?;
                    }
                }
                for oid in relations {
                    if let Some(&index) = self.routes.get(oid) {
                        let table = &mut self.tables[index];
                        if end > table.coordinator.acknowledged() {
                            table.shutdown_worker();
                            self.overlay_bytes -= table.coordinator.overlay_bytes();
                            table.coordinator.truncate();
                            table
                                .coordinator
                                .begin_commit(self.sequencer.commit_seq + 1, end);
                            table.dirty_at = Some(end);
                            self.pending_events += 1;
                        }
                    }
                }
                return Ok(());
            }
            _ => return Ok(()),
        };
        let Some(&index) = self.routes.get(&oid) else {
            return Ok(());
        };
        let (before, rest) = self.tables.split_at_mut(index);
        let (table, after) = rest.split_first_mut().unwrap();
        if end <= table.coordinator.acknowledged() {
            return Ok(());
        }
        let relation = matches!(event, Event::Relation(_));
        let event = if let Event::Relation(wire_rel) = event {
            let resolved =
                (self.resolve_relation)(&wire_rel, table.coordinator.relation(), tx_xid)?;
            if resolved.columns != table.coordinator.relation().columns {
                table.shutdown_worker();
            }
            Event::Relation(resolved)
        } else {
            event
        };
        if table.dirty_at != Some(end) && !relation {
            table
                .coordinator
                .begin_commit(self.sequencer.commit_seq + 1, end);
        }
        self.overlay_bytes -= table.coordinator.overlay_bytes();
        // The current window is accounted separately until apply returns.
        // Let a cold read evict siblings without joining any publication.
        table
            .coordinator
            .apply_with_reclaim(event, Some(credits), || {
                if self.overlay_bytes == 0 {
                    return Ok(false);
                }
                spill_largest(
                    before.iter_mut().chain(after.iter_mut()),
                    &mut self.overlay_bytes,
                )
                .map_err(to_engine)?;
                Ok(true)
            })
            .map_err(from_exn)?;
        self.overlay_bytes += table.coordinator.overlay_bytes();
        #[cfg(test)]
        {
            self.peak_overlay_bytes = self.peak_overlay_bytes.max(self.overlay_bytes);
        }
        if relation {
            if table.coordinator.schema_dirty() {
                if table.dirty_at != Some(end) {
                    table
                        .coordinator
                        .begin_commit(self.sequencer.commit_seq + 1, end);
                }
                table.dirty_at = Some(end);
            }
            return Ok(());
        }
        table.dirty_at = Some(end);
        self.pending_events += 1;
        self.make_worker_room(credits.bytes())
    }
}

impl ReplicationLoop {
    #[cfg(test)]
    fn new(coordinators: Vec<Coordinator>, config: &Config) -> Result<Self> {
        Self::certified(coordinators, config, || Ok(()))
    }
    pub fn certified(
        coordinators: Vec<Coordinator>,
        config: &Config,
        verify: impl Fn() -> Result<()> + Send + 'static,
    ) -> Result<Self> {
        let checkpoint = coordinators
            .first()
            .and_then(Coordinator::checkpoint)
            .ok_or_raise(|| CliError::new("durable checkpoint required"))?;
        let root = checkpoint.root();
        let acked_lsn = root.checkpointed_lsn;
        let spool_dir = config
            .spool_dir
            .clone()
            .ok_or_raise(|| CliError::new("missing explicit spool_dir"))?;
        let threshold = config.spool_threshold();
        let spill_pool = postberg_engine::SpillPool::new(&spool_dir).map_err(from_exn)?;
        let spool_dir = spool_dir.canonicalize().map_err(failure)?;
        let spool_limits = config.spool_limits();
        let allow_tmp_spool = config.allow_tmp_spool();
        let _ = SpoolQuota::new(&spool_dir, spool_limits, allow_tmp_spool).map_err(from_exn)?;
        let mut routes = HashMap::new();
        let mut tables = Vec::new();
        for mut coordinator in coordinators {
            ensure!(
                coordinator
                    .checkpoint()
                    .is_some_and(|c| Arc::ptr_eq(&c, &checkpoint))
                    && coordinator.acknowledged() >= acked_lsn,
                CliError::new("inconsistent slot checkpoint")
            );
            coordinator.use_spill_pool(spill_pool.clone(), threshold);
            coordinator
                .configure_compaction(postberg_engine::CompactionLimits {
                    memory: config
                        .compaction_memory_bytes
                        .unwrap_or(postberg_engine::memory_budget().compaction),
                    l0_trigger: config.compaction_file_threshold.unwrap_or(8).clamp(1, 8),
                    ..Default::default()
                })
                .map_err(from_exn)?;
            ensure!(
                routes
                    .insert(coordinator.relation().id, tables.len())
                    .is_none(),
                CliError::new("duplicate source OID")
            );
            tables.push(Table {
                coordinator,
                dirty_at: None,
                automatic_base: None,
                automatic_class: None,
                skipped_automatic: std::collections::BTreeSet::new(),
                worker: None,
                cancel: None,
            });
        }
        let mut sequencer = Sequencer::new(acked_lsn, Some(&root));
        sequencer.restore_barrier(checkpoint.cancellation_through());
        let mut mem_disk = MemDiskController::new(postberg_engine::memory_budget().ceiling as u64);
        let index_budget = config.index_budget(tables.len())?;
        let index_total = index_budget
            .total_bytes()
            .saturating_mul(u64::try_from(tables.len().max(1)).map_err(failure)?);
        ensure!(
            mem_disk.try_reserve(CreditPool::Index, 0, index_total),
            CliError::new("aggregate index budget exceeds 20% credit pool")
        );
        let (gc_policy, gc_interval) = match config.online_gc_settings()? {
            Some((policy, interval)) => (Some(policy), interval),
            None => (None, Duration::ZERO),
        };
        Ok(Self {
            verify: Box::new(verify),
            resolve_relation: Box::new(|wire, _, _| Ok(wire.clone())),
            refresh_partition_leaves: None,
            tables,
            routes,
            partition_leaves: BTreeMap::new(),
            checkpoint,
            spool_dir,
            threshold,
            poisoned: false,
            inflight: None,
            #[cfg(test)]
            upload_gate: None,
            #[cfg(test)]
            admission_gate: None,
            #[cfg(test)]
            replay_gate: None,
            sequencer,
            interval: Duration::from_millis(config.flush_interval_ms.unwrap_or(0)),
            max_events: config.flush_max_events.unwrap_or(0),
            compaction_threshold: config.compaction_file_threshold.unwrap_or(8),
            waiting: BTreeMap::new(),
            dispatches: 0,
            overlay_bytes: 0,
            #[cfg(test)]
            peak_overlay_bytes: 0,
            pending_lsn: acked_lsn,
            pending_events: 0,
            first_dirty_at: None,
            mem_disk,
            wal_lag: WalLagLevel::Normal,
            wal_headroom: None,
            wal_lag_bytes: 0,
            wal_tte_seconds: None,
            spool_limits,
            allow_tmp_spool,
            heartbeat_interval: Duration::from_millis(
                config.heartbeat_interval_ms.unwrap_or(2_000),
            ),
            heartbeat_write_timeout: Duration::from_millis(
                config.heartbeat_write_timeout_ms.unwrap_or(2_000),
            ),
            wal_elevated: Duration::from_secs(config.wal_elevated_tte_secs.unwrap_or(900)),
            wal_critical: Duration::from_secs(config.wal_critical_tte_secs.unwrap_or(300)),
            db_free_storage_bytes: config.db_free_storage_bytes,
            #[cfg(test)]
            max_no_progress_replays: config.max_no_progress_replays.unwrap_or(3),
            shutdown: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            metrics: None,
            aimd: Arc::new(postberg_iceberg::S3AimdLimiter::default()),
            last_memory_used_bytes: 0,
            last_disk_used_bytes: 0,
            last_disk_limit_bytes: spool_limits.max_bytes,
            reload_rx: None,
            on_tables_retired: None,
            removed_tables: std::collections::BTreeSet::new(),
            pending_added_tables: std::collections::BTreeSet::new(),
            gc_policy,
            gc_interval,
            last_gc_at: Instant::now(),
            gc_worker: OnlineGcWorker::default(),
            gc_runs: 0,
            gc_expired_snapshots: 0,
            gc_deleted_objects: 0,
            gc_deleted_metadata_files: 0,
            gc_errors: 0,
        })
    }

    pub fn with_on_tables_retired(mut self, cb: impl Fn(&[String]) + Send + 'static) -> Self {
        self.on_tables_retired = Some(Box::new(cb));
        self
    }

    pub fn active_table_names(&self) -> Vec<String> {
        self.tables
            .iter()
            .filter_map(|t| {
                let name = &t.coordinator.relation().name;
                (!self.removed_tables.contains(name)).then(|| name.clone())
            })
            .collect()
    }

    pub fn with_shutdown(mut self, shutdown: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.shutdown = shutdown;
        self
    }

    pub fn with_metrics(mut self, metrics: crate::metrics::MetricsRegistry) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn with_aimd(mut self, aimd: Arc<postberg_iceberg::S3AimdLimiter>) -> Self {
        self.aimd = aimd;
        self
    }

    pub fn with_reload_rx(mut self, rx: std::sync::mpsc::Receiver<Vec<String>>) -> Self {
        self.reload_rx = Some(rx);
        self
    }

    pub fn with_partition_leaves(mut self, leaves: BTreeMap<u32, Vec<u32>>) -> Self {
        self.partition_leaves = leaves;
        self
    }

    pub fn with_partition_leaves_refresher(
        mut self,
        refresher: impl Fn(&[u32]) -> Result<BTreeMap<u32, Vec<u32>>> + Send + 'static,
    ) -> Self {
        self.refresh_partition_leaves = Some(Box::new(refresher));
        self
    }

    pub fn with_relation_resolver(
        mut self,
        resolver: impl Fn(
            &postberg_pg::Relation,
            &postberg_pg::Relation,
            u32,
        ) -> Result<postberg_pg::Relation>
        + Send
        + 'static,
    ) -> Self {
        self.resolve_relation = Box::new(resolver);
        self
    }

    pub fn take_reload_rx(&mut self) -> Option<std::sync::mpsc::Receiver<Vec<String>>> {
        self.reload_rx.take()
    }

    /// Reconcile live table routing against a reloaded declarative table list (e.g. `SIGHUP`).
    /// Removed tables are flushed and unrouted without deleting destination data; re-added
    /// known tables are re-enabled and newly declared tables are tracked for activation.
    pub fn apply_table_reload(
        &mut self,
        desired: &[String],
    ) -> Result<crate::reconcile_tables::ReconcilePlan> {
        use crate::reconcile_tables::TableState;

        let mut current = BTreeMap::new();
        for table in &self.tables {
            let name = table.coordinator.relation().name.clone();
            let state = if self.removed_tables.contains(&name) {
                TableState::Retired
            } else {
                TableState::Active
            };
            current.insert(name, state);
        }
        let plan = crate::reconcile_tables::plan(desired, &current);

        if !plan.to_remove.is_empty() {
            // Drain any buffered events for removed tables before detaching their routes.
            if self.inflight.is_some()
                || self.tables.iter().any(|t| {
                    plan.to_remove.contains(&t.coordinator.relation().name) && t.dirty_at.is_some()
                })
            {
                self.flush()?;
            }
            for name in &plan.to_remove {
                for table in &mut self.tables {
                    if table.coordinator.relation().name == *name {
                        table.shutdown_worker();
                    }
                }
            }
            // Atomically persist retirement into Checkpoint (`SlotRecord` + `View.tables`)
            // before dropping live routes so reconnects and crash-restarts see the reduced
            // table membership without resurrecting removed tables.
            self.checkpoint
                .retire_tables(&plan.to_remove)
                .map_err(from_exn)?;
            for name in &plan.to_remove {
                for table in &mut self.tables {
                    if table.coordinator.relation().name == *name {
                        let oid = table.coordinator.relation().id;
                        self.routes.remove(&oid);
                        self.removed_tables.insert(name.clone());
                    }
                }
            }
            if let Some(cb) = &self.on_tables_retired {
                cb(&plan.to_remove);
            }
        }

        // Re-adding a retired table or adding a brand-new table requires an explicit
        // backfill / resnapshot onboarding transition (`postberg apply`) rather than
        // restoring a stale route whose WAL window was already skipped by checkpoint
        // advances during retirement.
        for name in &plan.to_add {
            self.pending_added_tables.insert(name.clone());
        }
        self.pending_added_tables
            .retain(|name| desired.contains(name));

        if let Some(reg) = &self.metrics {
            let removed = self.removed_tables.clone();
            reg.update(|status| {
                for name in &removed {
                    status.tables.remove(name);
                }
            });
        }
        self.publish_metrics("streaming", true);
        Ok(plan)
    }

    fn poll_reload(&mut self) -> Result<()> {
        let mut latest = None;
        if let Some(rx) = &self.reload_rx {
            while let Ok(desired) = rx.try_recv() {
                latest = Some(desired);
            }
        }
        if let Some(desired) = latest {
            let plan = self.apply_table_reload(&desired)?;
            eprintln!(
                "SIGHUP applied table reconciliation: add={:?} remove={:?} pending_add={:?} unchanged={}",
                plan.to_add,
                plan.to_remove,
                self.pending_added_tables,
                plan.unchanged.len()
            );
        }
        Ok(())
    }

    fn record_sample(&mut self, sample: Sample, spool_used_bytes: u64) {
        let live_mem = sample.cgroup.max(sample.rss);
        if live_mem > 0 {
            self.last_memory_used_bytes = live_mem;
        }
        self.last_disk_used_bytes = spool_used_bytes;
        self.last_disk_limit_bytes = if sample.disk.bytes > 0 {
            self.spool_limits.max_bytes.min(sample.disk.bytes)
        } else {
            self.spool_limits.max_bytes
        };
    }

    fn publish_metrics(&self, phase: &str, ready: bool) {
        let Some(reg) = &self.metrics else {
            return;
        };
        let shutting_down = self.shutdown.load(std::sync::atomic::Ordering::Acquire);
        let mem_limit = postberg_engine::memory_budget().ceiling as u64;
        let mut index_cache_bytes = 0u64;
        let mut index_sst_bytes = 0u64;
        let mut index_live_mem = 0u64;
        let mut seen_indexes = Vec::new();
        let mut table_updates: Vec<(String, u64, u64, u64, u64)> = Vec::new();
        for t in &self.tables {
            let name = t.coordinator.relation().name.clone();
            if self.removed_tables.contains(&name) {
                continue;
            }
            let ptr = t.coordinator.index_identity_ptr();
            if !seen_indexes.contains(&ptr) {
                seen_indexes.push(ptr);
                if let Some(m) = t.coordinator.index_metrics() {
                    index_cache_bytes =
                        index_cache_bytes.saturating_add(m.cache_bytes_used() as u64);
                    index_sst_bytes = index_sst_bytes.saturating_add(m.total_sst_bytes);
                    index_live_mem = index_live_mem.saturating_add(m.live_memory_bytes() as u64);
                }
            }
            let s = t.coordinator.state();
            let rows = crate::metrics::estimated_rows(s);
            table_updates.push((name, s.lsn, s.id, rows, s.files.len() as u64));
        }
        // Prefer live OS RSS / cgroup anon memory; fall back to tracked resident
        // memory (never inflated speculative admission reservations).
        let mem_used = if self.last_memory_used_bytes > 0 {
            self.last_memory_used_bytes
        } else if let Ok(sample) = Sample::capture(&self.spool_dir)
            && sample.cgroup.max(sample.rss) > 0
        {
            sample.cgroup.max(sample.rss)
        } else {
            (self.overlay_bytes as u64).saturating_add(index_live_mem)
        };
        let disk_used = self.last_disk_used_bytes.saturating_add(index_sst_bytes);
        let disk_limit = self.last_disk_limit_bytes.max(1);
        let data_snap = self.aimd.snapshot(postberg_iceberg::PermitPool::DataPut);
        let ctrl_snap = self.aimd.snapshot(postberg_iceberg::PermitPool::Control);
        let wal_lag_bytes = self
            .wal_lag_bytes
            .max(self.pending_lsn.saturating_sub(self.acked_lsn()));
        let wal_tte_seconds = self.wal_tte_seconds;
        let gc_runs = self.gc_runs;
        let gc_expired_snapshots = self.gc_expired_snapshots;
        let gc_deleted_objects = self.gc_deleted_objects;
        let gc_deleted_metadata_files = self.gc_deleted_metadata_files;
        let gc_errors = self.gc_errors;
        let removed = &self.removed_tables;
        reg.update(|status| {
            status.healthy = !self.poisoned;
            status.ready = ready && !self.poisoned && !shutting_down;
            status.shutting_down = shutting_down;
            status.phase = phase.to_owned();
            status.memory_used_bytes = mem_used;
            status.memory_limit_bytes = mem_limit;
            status.disk_used_bytes = disk_used;
            status.disk_limit_bytes = disk_limit;
            status.index_cache_bytes = index_cache_bytes;
            status.index_sst_bytes = index_sst_bytes;
            status.s3_data_limit = data_snap.limit;
            status.s3_data_in_flight = data_snap.in_flight;
            status.s3_control_limit = ctrl_snap.limit;
            status.s3_control_in_flight = ctrl_snap.in_flight;
            status.wal_lag_bytes = wal_lag_bytes;
            status.wal_tte_seconds = wal_tte_seconds;
            status.gc_runs = gc_runs;
            status.gc_expired_snapshots = gc_expired_snapshots;
            status.gc_deleted_objects = gc_deleted_objects;
            status.gc_deleted_metadata_files = gc_deleted_metadata_files;
            status.gc_errors = gc_errors;
            for name in removed {
                status.tables.remove(name);
            }
            for (name, lsn, snap_id, rows, files) in table_updates {
                let entry = status.tables.entry(name).or_default();
                entry.committed_lsn = lsn;
                entry.snapshot_id = (snap_id != 0).then_some(snap_id);
                entry.rows = rows;
                entry.files = files;
            }
        });
    }

    pub fn acked_lsn(&self) -> u64 {
        self.sequencer.checkpointed_lsn
    }
    fn accept(&mut self, transactions: &mut Transactions, payload: &[u8]) -> Result<()> {
        let result = self.accept_frame(transactions, payload);
        if result.is_err() {
            (&mut *self).poison();
        }
        result
    }
    fn accept_frame(&mut self, transactions: &mut Transactions, payload: &[u8]) -> Result<()> {
        ensure!(!self.poisoned, CliError::new("poisoned sequencer"));
        if self.sequencer.needs_drain() {
            self.flush()?;
        }
        let Some(end) = transactions.accept(payload, self.acked_lsn(), &mut *self)? else {
            return Ok(());
        };
        if end <= self.acked_lsn() {
            return Ok(());
        }
        let pending = self
            .tables
            .iter()
            .filter(|t| t.dirty_at == Some(end))
            .map(|t| t.coordinator.relation().id)
            .collect();
        self.sequencer.seal(end, pending)?;
        self.pending_lsn = end;
        self.first_dirty_at.get_or_insert_with(Instant::now);
        Ok(())
    }

    fn update_closure(&mut self) {
        let inflight: BTreeSet<u32> = if self.inflight.is_some() {
            self.tables
                .iter()
                .map(|t| t.coordinator.relation().id)
                .collect()
        } else {
            BTreeSet::new()
        };
        let (root, deps) = self.sequencer.closure_dependencies(&inflight);
        self.mem_disk.set_oldest(root, &deps);
    }

    fn remaining(&self) -> Option<Duration> {
        let first = self.first_dirty_at?;
        if self.wal_lag != WalLagLevel::Normal
            || self.mem_disk.level() >= MemDiskLevel::Orange
            || self.tables.iter().any(|t| t.coordinator.pressure())
            || self.pending_lsn.saturating_sub(self.acked_lsn()) >= 256 << 20
            || self.pending_events == 0
            || (self.max_events > 0 && self.pending_events >= self.max_events)
        {
            return Some(Duration::ZERO);
        }
        if self.interval.is_zero() {
            return Some(if self.max_events == 0 {
                Duration::ZERO
            } else {
                Duration::from_secs(2).saturating_sub(first.elapsed())
            });
        }
        Some(self.interval.saturating_sub(first.elapsed()))
    }

    fn dispatch(&mut self) -> Result<()> {
        self.admit(false)
    }
    // Every new prefix, including a truncate drain during spool replay
    // and an idle extension of an existing flight, enters here.
    fn admit(&mut self, idle: bool) -> Result<()> {
        self.admit_with_workers(idle, postberg_iceberg::effective_cpus().clamp(1, 64))
    }

    fn admit_with_workers(&mut self, idle: bool, workers: usize) -> Result<()> {
        (self.verify)()?;
        if idle
            && let Some(flight) = &mut self.inflight
            && self.pending_events == 0
            && self.tables.iter().all(|t| t.dirty_at.is_none())
        {
            flight.end = self.pending_lsn;
            self.first_dirty_at = None;
            return Ok(());
        }
        ensure!(
            !self.poisoned && self.inflight.is_none(),
            CliError::new("sequencer unavailable")
        );
        let end = self.pending_lsn;
        // Once frozen the sequencer can no longer evict these overlays.
        // Leave the largest participant enough room to run even if every
        // sibling is queued behind it. Include the worker's state clones.
        let mut largest = 0;
        let mut copies = 0;
        for t in self.tables.iter().filter(|t| t.dirty_at.is_some()) {
            largest = largest.max(t.coordinator.publication_bound().map_err(from_exn)?);
            copies += t.coordinator.resident_bytes_for_dispatch();
        }
        while self.overlay_bytes != 0 && Credits::available() < largest + copies + (16 << 20) {
            self.spill_largest()?;
        }
        let mut jobs = VecDeque::new();
        for (i, table) in self.tables.iter_mut().enumerate() {
            if table.dirty_at.take().is_none() {
                continue;
            }
            let binding = table.coordinator.binding_id();
            let cancelled_only = table.coordinator.cancelled_only().map_err(from_exn)?;
            for cert in table.coordinator.cancellations() {
                ensure!(
                    cert.table_binding_id == binding,
                    CliError::new("wrong cancellation binding")
                );
                self.sequencer.certificate(
                    table.coordinator.relation().id,
                    cert,
                    cancelled_only,
                )?;
            }
            if cancelled_only {
                table.coordinator.retire_cancellations();
                continue;
            }
            if let Some(proof) = self.sequencer.take_deferred(&binding) {
                table
                    .coordinator
                    .carry_cancellations(proof)
                    .map_err(from_exn)?;
            }
            let job = table.coordinator.dispatch(end).map_err(from_exn)?;
            #[cfg(test)]
            let gate = self.upload_gate.take();
            #[cfg(test)]
            let admission = self.admission_gate.take();
            jobs.push_back((i, move || {
                #[cfg(test)]
                if let Some(gate) = gate {
                    gate.recv_timeout(Duration::from_secs(60))
                        .map_err(|e| exn::Exn::new(e).raise(EngineError::new("upload gate")))?;
                }
                #[cfg(test)]
                if let Some(gate) = admission {
                    return job.run_with_admission(gate);
                }
                job.run()
            }));
        }
        // Limit thread stacks independently of peak-byte admission. All
        // jobs are immutable before any worker starts staging objects.
        let count = jobs.len().min(workers);
        let jobs = Arc::new(std::sync::Mutex::new(jobs));
        let mut workers = Vec::with_capacity(count);
        for _ in 0..count {
            let queue = jobs.clone();
            workers.push(std::thread::spawn(move || {
                let mut results = Vec::new();
                loop {
                    let Some((i, run)) = queue.lock().unwrap().pop_front() else {
                        return results;
                    };
                    results.push((i, run()));
                }
            }));
        }
        self.overlay_bytes = 0;
        self.inflight = Some(Flight {
            end,
            largest,
            workers,
        });
        self.pending_events = 0;
        self.first_dirty_at = None;
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        let Some(flight) = self.inflight.take() else {
            return Ok(());
        };
        let end = flight.end;
        for (i, result) in flight.join()? {
            self.tables[i]
                .coordinator
                .install(result.map_err(from_exn)?)
                .map_err(from_exn)?;
        }
        let mut participants = std::collections::BTreeMap::new();
        for t in &self.tables {
            let c = &t.coordinator;
            if self.removed_tables.contains(&c.relation().name) {
                continue;
            }
            participants.insert(c.binding_id(), c.published_batch_id());
            self.sequencer.complete(c.relation().id, end);
        }

        let candidate = self.sequencer.candidate(end)?;
        // A table installed before a crash can suppress replay of both
        // endpoints. Keep the candidate and feedback pinned until that cut.
        if end < self.checkpoint.cancellation_through() {
            ensure!(
                candidate == self.acked_lsn(),
                CliError::new("candidate split a cancellation group")
            );
            return Ok(());
        }
        ensure!(
            candidate == end,
            CliError::new("unresolved obligation in completed window")
        );
        let root = self
            .checkpoint
            .checkpoint_certified(
                candidate,
                participants,
                self.sequencer
                    .certificates
                    .values()
                    .map(|(proof, _)| proof.clone())
                    .collect(),
            )
            .map_err(from_exn)?;
        self.sequencer.installed(&root)?;
        self.update_closure();
        // Shed non-essential background compaction during shutdown or under WAL lag / memory
        // pressure.
        if self.shutdown.load(std::sync::atomic::Ordering::Acquire)
            || self.wal_lag != WalLagLevel::Normal
            || self.mem_disk.level() >= MemDiskLevel::Orange
        {
            return Ok(());
        }
        let mut jobs = self.tables.iter().filter(|t| t.worker.is_some()).count();
        if self.compaction_threshold == 0 {
            return Ok(());
        }
        use postberg_engine::Class;
        let now = Instant::now();
        let mut eligible = vec![];
        for (i, table) in self.tables.iter().enumerate() {
            if self
                .removed_tables
                .contains(&table.coordinator.relation().name)
                || table.worker.is_some()
                || table.dirty_at.is_some()
                || !table.coordinator.can_compact()
                || table.automatic_base == Some(table.coordinator.state().id)
            {
                continue;
            }
            let cur_id = table.coordinator.state().id;
            for selection in table.coordinator.compactions() {
                if table.skipped_automatic.contains(&(cur_id, selection.class)) {
                    continue;
                }
                let key = (i, selection.class);
                let since = *self.waiting.entry(key).or_insert(now);
                let base = match selection.class {
                    Class::O => 4.,
                    Class::A => 3.,
                    Class::B => 2.,
                    Class::C => 1.,
                };
                eligible.push((
                    key,
                    since,
                    base + now.duration_since(since).as_secs_f64() / 600.,
                ));
            }
        }
        self.waiting
            .retain(|key, _| eligible.iter().any(|(k, _, _)| k == key));
        while jobs < 2 && !eligible.is_empty() {
            // Every fourth dispatch goes to the oldest maintenance job,
            // including cold tables. Other slots age by 0.1 per minute.
            let reserved = self.dispatches % 4 == 3;
            eligible.sort_by(|a, b| {
                if reserved {
                    (a.0.1 == Class::A, a.1).cmp(&(b.0.1 == Class::A, b.1))
                } else {
                    b.2.total_cmp(&a.2)
                }
            });
            let (i, class) = eligible[0].0;
            let table = &mut self.tables[i];
            let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let plan = table
                .coordinator
                .plan_class(Some(class))
                .map_err(from_exn)?
                .with_cancel(cancel.clone());
            table.automatic_base = Some(table.coordinator.state().id);
            table.automatic_class = Some(class);
            table.cancel = Some(cancel);
            table.worker = Some(std::thread::spawn(move || plan.execute()));
            eligible.retain(|((j, _), _, _)| *j != i);
            self.waiting.remove(&(i, class));
            self.dispatches += 1;
            jobs += 1;
        }
        Ok(())
    }
    fn idle_cut(&mut self) -> Result<()> {
        if self.pending_events != 0 || self.tables.iter().any(|t| t.dirty_at.is_some()) {
            self.finish()?;
        }
        self.admit(true)
    }
    fn cancel_compaction_workers(&mut self) {
        for table in &mut self.tables {
            if let Some(flag) = &table.cancel {
                flag.store(true, std::sync::atomic::Ordering::Release);
            }
        }
        for table in &mut self.tables {
            table.shutdown_worker();
        }
    }

    fn cancel_gc_worker(&mut self) {
        self.gc_worker.cancel_and_join();
    }

    fn poll_gc(&mut self) -> bool {
        if self.gc_worker.is_finished() {
            let _ = self.gc_worker.cancel.take();
            let joined = self.gc_worker.worker.take().unwrap().join();
            self.last_gc_at = Instant::now();
            match joined {
                Ok(outcome) => {
                    self.gc_runs = self.gc_runs.saturating_add(1);
                    self.gc_expired_snapshots = self
                        .gc_expired_snapshots
                        .saturating_add(outcome.expired_snapshots);
                    self.gc_deleted_objects = self
                        .gc_deleted_objects
                        .saturating_add(outcome.deleted_objects);
                    self.gc_deleted_metadata_files = self
                        .gc_deleted_metadata_files
                        .saturating_add(outcome.deleted_metadata_files);
                    self.gc_errors = self.gc_errors.saturating_add(outcome.errors);
                    if let Some(err) = outcome.last_error {
                        eprintln!("online GC pass completed with transient error: {err}");
                    }
                }
                Err(_) => {
                    self.gc_errors = self.gc_errors.saturating_add(1);
                    eprintln!("online GC worker panicked");
                }
            }
            self.publish_metrics("streaming", true);
        }
        self.gc_worker.is_running()
    }

    fn maybe_spawn_gc(&mut self) {
        let Some(policy) = self.gc_policy else {
            return;
        };
        if self.gc_worker.is_running()
            || self.shutdown.load(std::sync::atomic::Ordering::Acquire)
            || self.wal_lag != WalLagLevel::Normal
            || self.mem_disk.level() >= MemDiskLevel::Orange
            || self.last_gc_at.elapsed() < self.gc_interval
        {
            return;
        }
        let targets: Vec<_> = self
            .tables
            .iter()
            .filter(|t| !self.removed_tables.contains(&t.coordinator.relation().name))
            .filter_map(|t| {
                let entry = self.checkpoint.table(&t.coordinator.binding_id())?;
                Some((entry.binding, t.coordinator.catalog()))
            })
            .collect();
        if targets.is_empty() {
            self.last_gc_at = Instant::now();
            return;
        }
        let cp = self.checkpoint.clone();
        let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel_worker = cancel.clone();
        let shutdown_worker = self.shutdown.clone();
        match std::thread::Builder::new()
            .name("postberg-online-gc".into())
            .spawn(move || {
                let mut outcome = GcWorkerOutcome::default();
                for (binding, catalog) in targets {
                    if cancel_worker.load(std::sync::atomic::Ordering::Acquire)
                        || shutdown_worker.load(std::sync::atomic::Ordering::Acquire)
                    {
                        break;
                    }
                    match cp.gc_table_online(&binding, &*catalog, policy, &cancel_worker) {
                        Ok(report) => {
                            outcome.expired_snapshots = outcome
                                .expired_snapshots
                                .saturating_add(report.expired_snapshots.len() as u64);
                            outcome.deleted_objects = outcome
                                .deleted_objects
                                .saturating_add(report.deleted_objects.len() as u64);
                            outcome.deleted_metadata_files = outcome
                                .deleted_metadata_files
                                .saturating_add(report.deleted_metadata_files as u64);
                        }
                        Err(err) => {
                            outcome.errors = outcome.errors.saturating_add(1);
                            outcome.last_error = Some(err.to_string());
                        }
                    }
                }
                outcome
            }) {
            Ok(handle) => {
                self.gc_worker.cancel = Some(cancel);
                self.gc_worker.worker = Some(handle);
            }
            Err(err) => {
                self.last_gc_at = Instant::now();
                self.gc_errors = self.gc_errors.saturating_add(1);
                eprintln!("failed to spawn online GC worker: {err}");
            }
        }
    }

    fn flush(&mut self) -> Result<()> {
        ensure!(!self.poisoned, CliError::new("poisoned replay"));
        self.finish()?;
        if self.first_dirty_at.is_some() {
            self.dispatch()?;
            self.finish()?;
        }
        Ok(())
    }

    pub fn stream(
        &mut self,
        rt: &Runtime,
        replication: Replication,
        cert: &postberg_pg::Certification,
        watchdog: &mut ProgressWatchdog,
    ) -> Result<()> {
        let (mut pg, feedback) = replication.into_split();
        let checkpointed = Arc::new(AtomicU64::new(self.acked_lsn()));
        let mut hb = {
            let _guard = rt.enter();
            HeartbeatWriter {
                interval: self.heartbeat_interval,
                write_timeout: self.heartbeat_write_timeout,
            }
            .spawn(feedback, checkpointed.clone())
            .map_err(from_exn)?
        };
        let mut wal_monitor =
            WalMonitor::new(self.wal_elevated, self.wal_critical).map_err(from_exn)?;
        let spool_dir = self.spool_dir.clone();
        let db_free_override = self.db_free_storage_bytes;
        self.stream_with_controllers(
            rt,
            pg.progress(),
            async || pg.next_payload().await.map_err(classify_pg_transport),
            || rt.block_on(cert.marker()).map_err(classify_pg_transport),
            |lsn| {
                hb.check().map_err(classify_pg_transport)?;
                if let Some(lsn) = lsn {
                    publish_checkpoint(&checkpointed, lsn).map_err(from_exn)?;
                    rt.block_on(hb.wake()).map_err(classify_pg_transport)?;
                }
                Ok(())
            },
            || Sample::capture(&spool_dir).map_err(from_exn),
            || {
                // Never substitute the local consumer spool mount for the PostgreSQL DB volume.
                rt.block_on(wal_monitor.poll(cert, || Ok(db_free_override)))
                    .map_err(classify_pg_transport)
            },
            watchdog,
        )
    }

    #[cfg(test)]
    fn stream_with<P: AsRef<[u8]>>(
        &mut self,
        rt: &Runtime,
        progress: Arc<std::sync::atomic::AtomicU64>,
        receive: impl AsyncFnMut() -> Result<Option<P>>,
        marker: impl FnMut() -> Result<(u64, Vec<u8>)>,
        mut acknowledge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let mut watchdog = ProgressWatchdog::new(self.acked_lsn(), self.max_no_progress_replays);
        let healthy = Sample {
            rss: 0,
            cgroup: 0,
            disk: postberg_engine::admission::Space {
                bytes: 100 << 30,
                free_bytes: 50 << 30,
                inodes: 1_000_000,
                free_inodes: 500_000,
            },
        };
        let mut wal_monitor = WalMonitor::default();
        self.stream_with_controllers(
            rt,
            progress,
            receive,
            marker,
            |lsn| match lsn {
                Some(lsn) => acknowledge(lsn),
                None => Ok(()),
            },
            || Ok(healthy),
            || {
                wal_monitor
                    .observe(
                        Instant::now(),
                        postberg_pg::WalSample {
                            current_lsn: 100,
                            slot: postberg_pg::SlotObservation {
                                confirmed: 100,
                                restart: Some(100),
                                wal_status: Some("reserved".into()),
                                invalidation_reason: None,
                                safe_wal_size: None,
                            },
                            xmin: None,
                            catalog_xmin: None,
                            oldest_active_seconds: None,
                            oldest_prepared_seconds: None,
                            physical_free_bytes: Some(50 << 30),
                        },
                    )
                    .map_err(from_exn)
            },
            &mut watchdog,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "streaming replication loop threads explicit runtime controllers and shutdown hooks"
    )]
    fn stream_with_controllers<P: AsRef<[u8]>>(
        &mut self,
        rt: &Runtime,
        progress: Arc<std::sync::atomic::AtomicU64>,
        mut receive: impl AsyncFnMut() -> Result<Option<P>>,
        mut marker: impl FnMut() -> Result<(u64, Vec<u8>)>,
        mut heartbeat: impl FnMut(Option<u64>) -> Result<()>,
        mut sample_mem_disk: impl FnMut() -> Result<Sample>,
        mut poll_wal: impl FnMut() -> Result<WalHealthSnapshot>,
        watchdog: &mut ProgressWatchdog,
    ) -> Result<()> {
        use tokio::time::Instant;
        let _runtime = rt.enter();
        let quota = SpoolQuota::new(&self.spool_dir, self.spool_limits, self.allow_tmp_spool)
            .map_err(from_exn)?;
        let mut transactions =
            Transactions::with_quota(self.spool_dir.clone(), self.threshold, quota);
        let mut last_frontier_advance = Instant::now();
        let mut marker_wait = Duration::ZERO;
        let mut next_mem_sample = Instant::now();
        let mut next_wal_poll = Instant::now();
        self.publish_metrics("streaming", true);
        loop {
            if self.shutdown.load(std::sync::atomic::Ordering::Acquire) {
                self.publish_metrics("draining", false);
                self.cancel_gc_worker();
                self.cancel_compaction_workers();
                self.flush()?;
                if self.sequencer.feedback_lsn < self.acked_lsn() {
                    heartbeat(Some(self.acked_lsn()))?;
                    self.sequencer.sent(self.acked_lsn())?;
                }
                self.publish_metrics("stopped", false);
                return Ok(());
            }
            // A timeout can occur anywhere in a PG frame. Keep the exact same
            // future alive while flushing, sending feedback and polling workers.
            let mut received = progress.load(std::sync::atomic::Ordering::Relaxed);
            let mut next = std::pin::pin!(receive());
            let payload = loop {
                if self.shutdown.load(std::sync::atomic::Ordering::Acquire) {
                    self.publish_metrics("draining", false);
                    self.cancel_gc_worker();
                    self.cancel_compaction_workers();
                    self.flush()?;
                    if self.sequencer.feedback_lsn < self.acked_lsn() {
                        heartbeat(Some(self.acked_lsn()))?;
                        self.sequencer.sent(self.acked_lsn())?;
                    }
                    self.publish_metrics("stopped", false);
                    return Ok(());
                }
                heartbeat(None)?;
                self.poll_reload()?;
                if Instant::now() >= next_mem_sample {
                    let sample = sample_mem_disk()?;
                    let spool_used = transactions
                        .quota()
                        .map_or(0, postberg_engine::admission::SpoolQuota::bytes_used);
                    self.record_sample(sample, spool_used);
                    let level = self.mem_disk.sample(sample);
                    self.update_closure();
                    self.publish_metrics("streaming", true);
                    next_mem_sample = Instant::now() + Duration::from_secs(1);
                    if level == MemDiskLevel::Red {
                        // Drain oldest blocking obligation's transitive dependency closure using
                        // the reserved 15% Closure Drain Pool; if queue is already empty under
                        // sustained RED, disconnect cleanly and consult ProgressWatchdog.
                        let drained = if self.inflight.is_some() || self.first_dirty_at.is_some() {
                            let oldest_work = self
                                .sequencer
                                .oldest_pending()
                                .map(|(seq, _)| seq)
                                .unwrap_or(u64::MAX);
                            let reserved =
                                self.mem_disk
                                    .try_reserve(CreditPool::ClosureDrain, oldest_work, 1);
                            let res = self.flush();
                            if reserved {
                                self.mem_disk.release(CreditPool::ClosureDrain, 1);
                            }
                            res?;
                            if self.sequencer.feedback_lsn < self.acked_lsn() {
                                heartbeat(Some(self.acked_lsn()))?;
                                self.sequencer.sent(self.acked_lsn())?;
                            }
                            true
                        } else {
                            false
                        };
                        if !drained {
                            let recheck = sample_mem_disk()?;
                            if self.mem_disk.sample(recheck) == MemDiskLevel::Red {
                                if let Some(q) = transactions.quota() {
                                    watchdog.replay(self.acked_lsn(), q, self.wal_headroom).map_err(
                                        |diag| {
                                            let disk_pct = if recheck.disk.bytes > 0 {
                                                (recheck.disk.free_bytes as f64
                                                    / recheck.disk.bytes as f64)
                                                    * 100.0
                                            } else {
                                                0.0
                                            };
                                            exn::Exn::new(diag).raise(CliError::new(format!(
                                                "MEM_DISK RED persisted (rss={} MiB, cgroup={} MiB, disk_free={:.1}%)",
                                                recheck.rss / (1 << 20),
                                                recheck.cgroup / (1 << 20),
                                                disk_pct
                                            )))
                                        },
                                    )?;
                                }
                                return Err(failure(RedDrainDisconnect));
                            }
                        }
                    }
                }
                if Instant::now() >= next_wal_poll {
                    let snap = poll_wal()?;
                    self.wal_lag = snap.level;
                    self.wal_lag_bytes = snap.retained_bytes.max(snap.confirmed_lag_bytes);
                    self.wal_tte_seconds = snap.tte.map(|d| d.as_secs());
                    self.wal_headroom = match (
                        snap.sample
                            .slot
                            .safe_wal_size
                            .map(|b| u64::try_from(b).unwrap_or(0)),
                        snap.sample.physical_free_bytes,
                    ) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    };
                    transactions.set_wal_headroom(self.wal_headroom);
                    next_wal_poll = Instant::now() + snap.poll_interval();
                }
                let bytes = progress.load(std::sync::atomic::Ordering::Relaxed);
                if received != bytes {
                    received = bytes;
                    marker_wait = Duration::ZERO;
                }
                ensure!(
                    transactions.idle.is_none() || marker_wait < Duration::from_secs(60),
                    CliError::new("idle marker delivery timed out after 60s")
                );
                if transactions.idle.is_none()
                    && last_frontier_advance.elapsed() >= Duration::from_millis(250)
                {
                    transactions.idle = Some(marker()?);
                    marker_wait = Duration::ZERO;
                }
                let mut working = self.inflight.is_some();
                if self
                    .inflight
                    .as_ref()
                    .is_some_and(|flight| flight.workers.iter().all(JoinHandle::is_finished))
                {
                    self.finish()?;
                }
                if self.sequencer.feedback_lsn < self.acked_lsn() {
                    heartbeat(Some(self.acked_lsn()))?;
                    self.sequencer.sent(self.acked_lsn())?;
                }
                if self.inflight.is_none() {
                    for table in &mut self.tables {
                        working |= table.poll()?;
                    }
                }
                let _ = self.poll_gc();
                self.maybe_spawn_gc();
                // A soft flush trigger can coalesce behind the preceding
                // publication. Hard limits still apply at every commit.
                let mut wait = if self.inflight.is_some()
                    && self.max_events > 0
                    && self.pending_events < self.max_events.saturating_mul(2)
                    && !self.tables.iter().any(|t| t.coordinator.pressure())
                {
                    None
                } else {
                    self.remaining()
                };
                if wait == Some(Duration::ZERO) {
                    self.finish()?;
                    self.dispatch()?;
                    continue;
                }
                if working {
                    let poll = Duration::from_millis(5);
                    wait = Some(wait.unwrap_or(poll).min(poll));
                }
                let wait = wait
                    .unwrap_or(Duration::from_millis(250))
                    .min(Duration::from_millis(250));
                // Count only time spent polling the pinned receive. Local
                // publication, certification and feedback can suspend it.
                let start = Instant::now();
                let result = rt.block_on(async { tokio::time::timeout(wait, &mut next).await });
                if transactions.idle.is_some() {
                    marker_wait += start.elapsed();
                }
                if let Ok(payload) = result {
                    break payload?;
                }
            };
            if let Some(payload) = payload {
                let payload = payload.as_ref();
                #[cfg(debug_assertions)]
                if std::env::var_os("POSTBERG_TEST_TRACE_FRAMES").is_some()
                    && let Some(tag) = payload.first()
                {
                    eprintln!("frame {}", char::from(*tag));
                }
                let marker_pending = transactions.idle.is_some();
                let before = self.pending_lsn;
                self.accept(&mut transactions, payload)?;
                if marker_pending && transactions.tx_frame_progress {
                    // A regular commit can take minutes to arrive. Its ordered
                    // marker cannot overtake the frames still being spooled.
                    marker_wait = Duration::ZERO;
                }
                // Only a sealed commit or a verified marker moves this clock.
                // Aborted transactions can keep arriving without advancing WAL feedback.
                if self.pending_lsn > before {
                    last_frontier_advance = Instant::now();
                }
                if marker_pending && transactions.idle.is_none() {
                    // A verified idle cut closes this window. Do not pay
                    // another full freshness interval after OLTP stops.
                    self.idle_cut()?;
                }
            } else {
                // Requested keepalive: never send the pending LSN.
                heartbeat(Some(self.acked_lsn()))?;
                self.sequencer.sent(self.acked_lsn())?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use postberg_engine::checkpoint::Binding;
    use postberg_engine::checkpoint::SlotIncarnation;
    use postberg_engine::checkpoint::SourceRelationIncarnation;
    use postberg_iceberg::IcebergError;
    use postberg_iceberg::LocalFsCatalog;
    use postberg_index::InMemoryPkIndex;
    use postberg_pg::Column;
    use postberg_pg::PgValue;
    use postberg_pg::Relation;

    use super::*;
    use crate::error::find_error;
    use crate::transactions::begin;

    type Result<T = ()> = std::result::Result<T, exn::Exn>;
    type IcebergResult<T> = postberg_iceberg::Result<T>;

    fn checkpoint(dir: &Path) -> Result<Arc<Checkpoint>> {
        let store = Arc::new(postberg_iceberg::LocalStore::new(&dir.join("root"))?);
        let epoch = Checkpoint::next_epoch(&*store)?;
        Ok(Checkpoint::acquire_after_drain(
            store,
            &SlotIncarnation {
                slot_name: "slot".into(),
                creation_consistent_point_lsn: 10,
                created_at: 0,
                source_system_id: "pg".into(),
                database_oid: 1,
                plugin: "pgoutput".into(),
                publication_name: "pub".into(),
                publication_epoch: 1,
                timeline_id: 1,
                timeline_divergence_lsn: None,
                tables: Default::default(),
                attributes: Default::default(),
            },
            epoch,
        )?)
    }
    fn open(dir: &Path, id: u32, name: &str, cp: &Arc<Checkpoint>) -> Result<Coordinator> {
        // Parallel fixtures share the production credit pool. Serialize only
        // their catalog bootstrap, leaving replication and workers concurrent.
        static BOOTSTRAP: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _setup = BOOTSTRAP.lock().unwrap();
        let catalog = Arc::new(LocalFsCatalog::new(dir.join(name))?);
        let mut c = Coordinator::open(
            catalog.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(Relation {
                id,
                name: name.into(),
                namespace: "public".into(),
                identity: b'd',
                columns: vec![Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                }],
                attnum_field_ids: Default::default(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            }),
            "slot",
            3,
        )?;
        c.bind(
            cp.clone(),
            Binding {
                source_relation_incarnation: SourceRelationIncarnation {
                    source_system_id: "pg".into(),
                    database_oid: 1,
                    table_oid: id,
                    topology_generation: 1,
                },
                membership_epoch: 1,
                destination_catalog_id: name.into(),
                table_uuid: catalog.metadata()?["table-uuid"].as_str().unwrap().into(),
                target_ref: "main".into(),
                destination_generation: 1,
                activation_id: "initial".into(),
            },
        )?;
        if c.acknowledged() == 0 {
            c.flush(10, Crash::None)?;
        }
        Ok(c)
    }

    fn commit(end: u64) -> [u8; 26] {
        let mut frame = [0; 26];
        frame[0] = b'C';
        frame[10..18].copy_from_slice(&end.to_be_bytes());
        frame
    }

    const INSERT: &[u8] = b"I\0\0\0\x01N\0\x01t\0\0\0\x011";
    const DELETE: &[u8] = b"D\0\0\0\x01K\0\x01t\0\0\0\x011";
    const SECOND: &[u8] = b"I\0\0\0\x02N\0\x01t\0\0\0\x012";

    #[test]
    fn delayed_stream_truncate_cannot_certify_filtered_delete() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let tables = vec![
            open(dir.path(), 1, "items", &cp)?,
            open(dir.path(), 2, "orders", &cp)?,
        ];
        cp.checkpoint_only(
            10,
            tables
                .iter()
                .map(|c| (c.binding_id(), c.published_batch_id()))
                .collect(),
        )?;
        let config = Config {
            spool_dir: Some(dir.path().into()),
            flush_interval_ms: Some(60000),
            ..Default::default()
        };
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        let publication = Arc::new(AtomicUsize::new(1));
        let observed = publication.clone();
        let mut writer = ReplicationLoop::certified(tables, &config, move || {
            ensure!(
                observed.load(Ordering::SeqCst) == 1,
                CliError::new("publication tuple changed")
            );
            Ok(())
        })?;
        let mut tx = Transactions::new(dir.path().into(), 1);
        for frame in [&begin()[..], INSERT, &commit(20)] {
            writer.accept(&mut tx, frame)?;
        }
        writer.flush()?;
        writer.sequencer.sent(20)?;
        for frame in [
            &b"S\0\0\0\x01\x01"[..],
            b"T\0\0\0\x01\0\0\0\x01\0\0\0\0\x02",
            b"E",
            &begin(),
            b"I\0\0\0\x01N\0\x01t\0\0\0\x012",
            &commit(30),
        ] {
            writer.accept(&mut tx, frame)?;
        }
        // DELETE of row 1 was filtered. Only the transactional message survives.
        publication.store(2, Ordering::SeqCst);
        for frame in [
            &begin()[..],
            b"M\x01\0\0\0\0\0\0\0\x26test\0\0\0\0\x01x",
            &commit(40),
        ] {
            writer.accept(&mut tx, frame)?;
        }
        assert_eq!(writer.pending_lsn, 40);
        publication.store(3, Ordering::SeqCst); // same actions, new tuple
        let mut delayed = [0; 30];
        delayed[0] = b'c';
        delayed[4] = 1;
        delayed[21] = 50;
        assert!(
            writer
                .accept(&mut tx, &delayed)
                .unwrap_err()
                .to_string()
                .contains("publication tuple changed")
        );
        assert_eq!(cp.root().checkpointed_lsn, 20);
        assert_eq!(writer.sequencer.feedback_lsn, 20);
        assert!(writer.sequencer.sent(40).is_err());
        assert_eq!(physical_ids(dir.path(), "items")?, [1]);
        Ok(())
    }

    #[test]
    fn replay_partial_flush_and_advance_past_static_table() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut config: Config = toml::from_str(include_str!("../../../postberg.example.toml"))?;
        let source = config.source.as_mut().unwrap();
        source.table = None;
        source.tables = Some(vec!["items".into(), "orders".into(), "region".into()]);
        config.spool_dir = Some(dir.path().join("spool"));
        let restart = || -> Result<ReplicationLoop> {
            let cp = checkpoint(dir.path())?;
            let coordinators = vec![
                open(dir.path(), 1, "items", &cp)?,
                open(dir.path(), 2, "orders", &cp)?,
                open(dir.path(), 3, "region", &cp)?,
            ];
            if cp.root().checkpointed_lsn == 0 {
                cp.checkpoint_only(
                    10,
                    coordinators
                        .iter()
                        .map(|c| (c.binding_id(), c.published_batch_id()))
                        .collect(),
                )?;
            }
            Ok(ReplicationLoop::new(coordinators, &config)?)
        };
        let mut tx = Transactions::default();
        let mut writer = restart()?;
        for frame in [&begin()[..], INSERT, SECOND, &commit(20)] {
            writer.accept(&mut tx, frame)?;
        }
        writer.tables[0].flush(20)?;
        assert_eq!(writer.acked_lsn(), 10);
        drop(writer);

        let mut writer = restart()?;
        assert_eq!(writer.acked_lsn(), 10);
        writer.routes.clear();
        for frame in [
            &begin()[..],
            &b"R\0\0\0\x01public\0items\0d\0\x01\x01id\0\0\0\0\x17\xff\xff\xff\xff"[..],
            b"R\0\0\0\x02public\0orders\0d\0\x01\x01id\0\0\0\0\x17\xff\xff\xff\xff",
            b"R\0\0\0\x04other\0items\0d\0\0",
            b"I\0\0\0\x04N\0\0",
            INSERT,
            SECOND,
            &commit(20),
        ] {
            writer.accept(&mut tx, frame)?;
        }
        assert_eq!(writer.pending_events, 1);
        writer.flush()?;
        assert_eq!(writer.acked_lsn(), 20);
        for table in &writer.tables[..2] {
            assert_eq!(table.coordinator.state().sequence, 2);
            assert_eq!(table.coordinator.live()?.len(), 1);
        }
        assert_eq!(writer.tables[2].coordinator.acknowledged(), 10);
        for frame in [
            &begin()[..],
            &b"T\0\0\0\x03\0\0\0\0\x01\0\0\0\x02\0\0\0\x04"[..],
            SECOND,
            &commit(30),
        ] {
            writer.accept(&mut tx, frame)?;
        }
        writer.flush()?;
        assert!(writer.tables[0].coordinator.live()?.is_empty());
        assert_eq!(writer.tables[1].coordinator.live()?.len(), 1);
        assert_eq!(writer.tables[2].coordinator.state().sequence, 1);
        assert_eq!(writer.acked_lsn(), 30);
        Ok(())
    }

    #[test]
    fn coalesce_commits_until_event_limit_or_deadline() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            flush_max_events: Some(3),
            ..Config::default()
        };
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), c.published_batch_id())].into())?;
        let mut writer = ReplicationLoop::new(vec![c], &config)?;
        let mut tx = Transactions::default();
        for (i, change) in [INSERT, DELETE, INSERT].into_iter().enumerate() {
            writer.accept(&mut tx, &begin())?;
            writer.accept(&mut tx, change)?;
            assert_eq!(writer.pending_events, i);
            assert_eq!(writer.remaining().is_none(), i == 0);
            writer.accept(&mut tx, &commit(11 + i as u64))?;
            assert_eq!(writer.acked_lsn(), 10);
        }
        assert_eq!(writer.remaining(), Some(Duration::ZERO));
        writer.flush()?;
        let c = &writer.tables[0].coordinator;
        assert_eq!(c.state().sequence, 2);
        assert_eq!(
            c.live()?.into_values().collect::<Vec<_>>(),
            [vec![PgValue::I32(1)]]
        );
        assert_eq!(writer.acked_lsn(), 13);
        assert_eq!(writer.remaining(), None);

        writer.interval = Duration::from_secs(60);
        writer.accept(&mut tx, &begin())?;
        writer.accept(&mut tx, DELETE)?;
        writer.accept(&mut tx, &commit(14))?;
        assert!(writer.remaining().unwrap() > Duration::ZERO);
        writer.first_dirty_at = Some(Instant::now() - writer.interval);
        writer.accept(&mut tx, &begin())?;
        writer.accept(&mut tx, INSERT)?; // uncommitted when the deadline expires
        assert_eq!(writer.remaining(), Some(Duration::ZERO));
        writer.flush()?;
        assert!(writer.tables[0].coordinator.live()?.is_empty());
        assert_eq!(writer.acked_lsn(), 14);
        writer.accept(&mut tx, &commit(15))?;
        assert_eq!(writer.pending_events, 1);
        assert_eq!(writer.acked_lsn(), 14);
        Ok(())
    }

    struct PausedCatalog {
        inner: LocalFsCatalog,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl postberg_iceberg::IcebergCatalog for PausedCatalog {
        fn store(&self) -> Arc<dyn postberg_iceberg::Store> {
            self.inner.store()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            self.inner.metadata()
        }
        fn load(&self) -> IcebergResult<Option<postberg_iceberg::State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.entered
                .send(())
                .map_err(|e| exn::Exn::new(e).raise(IcebergError::new("entered send failed")))?;
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .map_err(|e| exn::Exn::new(e).raise(IcebergError::new("release wait failed")))?;
            self.inner.submit(body)
        }
    }

    #[test]
    fn concurrent_catalog_commits_and_checkpoint_only_cancellation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let (tx, rx) = std::sync::mpsc::channel();
        let mut releases = vec![];
        let mut tables = vec![];
        for (oid, name) in [(1, "items"), (2, "orders")] {
            let c = open(dir.path(), oid, name, &cp)?;
            let binding = cp.table(&c.binding_id()).unwrap().binding;
            let (release, gate) = std::sync::mpsc::channel();
            releases.push(release);
            let cat = PausedCatalog {
                inner: LocalFsCatalog::new(dir.path().join(name))?,
                entered: tx.clone(),
                release: std::sync::Mutex::new(gate),
            };
            tables.push(Coordinator::open_managed(
                Arc::new(cat),
                Arc::new(InMemoryPkIndex::default()),
                None,
                "slot",
                3,
                cp.clone(),
                binding,
            )?);
        }
        cp.checkpoint_only(
            10,
            tables
                .iter()
                .map(|c| (c.binding_id(), c.published_batch_id()))
                .collect(),
        )?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            ..Default::default()
        };
        let mut writer = ReplicationLoop::new(tables, &config)?;
        writer.sequencer.sent(10)?;
        let mut tx = Transactions::new(dir.path().into(), 1);
        for frame in [&begin()[..], INSERT, SECOND, &commit(20)] {
            writer.accept(&mut tx, frame)?;
        }
        writer.dispatch()?;
        // Both POSTs must be inside submit before either can return.
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(3))?;
        }
        assert!(writer.sequencer.sent(20).is_err());
        assert_eq!(cp.root().checkpointed_lsn, 10);
        let p = b"I\0\0\0\x01N\0\x01t\0\0\0\x013";
        let d = b"D\0\0\0\x01K\0\x01t\0\0\0\x013";
        let update = b"U\0\0\0\x01K\0\x01t\0\0\0\x013N\0\x01u";
        for frame in [
            &begin()[..],
            &p[..],
            &commit(100),
            &begin(),
            update,
            &commit(125),
            &begin(),
            d,
            &commit(150),
        ] {
            writer.accept(&mut tx, frame)?;
        }
        let draining = cp.clone();
        let drain = std::thread::spawn(move || draining.drain());
        assert!(!drain.is_finished());
        for release in releases {
            release.send(())?;
        }
        drain.join().unwrap()?;
        writer.finish()?;
        assert_eq!(writer.acked_lsn(), 20);
        writer.sequencer.sent(20)?;
        writer.flush()?;
        let seq = &writer.sequencer;
        assert!(
            seq.feedback_lsn <= seq.checkpointed_lsn && seq.checkpointed_lsn <= seq.candidate_lsn
        );
        assert_eq!(cp.root().checkpointed_lsn, 150);
        assert!(cp.table("1:1").unwrap().cancellation_manifest.is_some());
        for table in writer.tables {
            assert_eq!(table.coordinator.state().sequence, 2);
            assert_eq!(table.coordinator.live()?.len(), 1);
        }
        Ok(())
    }

    #[test]
    fn mixed_key_certificate_cannot_release_intervening_work() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let mut a = open(dir.path(), 1, "items", &cp)?;
        let mut seq = Sequencer::new(10, Some(&cp.root()));
        for (i, lsn) in [100, 110, 125, 150].into_iter().enumerate() {
            a.begin_commit(i as u64 + 1, lsn);
            match lsn {
                100 => a.insert(vec![PgValue::I32(1)])?,
                110 => a.insert(vec![PgValue::I32(2)])?,
                125 => a.update(vec![PgValue::Unchanged], Some(&vec![PgValue::I32(1)]), true)?,
                _ => a.delete(&vec![PgValue::I32(1)])?,
            }
            a.seal_commit()?;
            seq.seal(lsn, [1].into())?;
        }
        let cert = &a.cancellations()[0];
        assert_eq!(cert.contributing_commit_seqs, [1, 3, 4]);
        assert_eq!((cert.min_lsn, cert.max_lsn), (100, 150));
        let mut invalid = cert.clone();
        invalid.min_lsn += 1;
        assert!(seq.certificate(1, &invalid, false).is_err());
        assert!(seq.certificate(2, cert, false).is_err());
        seq.certificate(1, cert, false)?;
        seq.complete(1, 100);
        assert_eq!(seq.candidate(150)?, 10);
        assert!(seq.sent(150).is_err());
        let installed = a.dispatch(150)?.run()?;
        a.install(installed)?;
        seq.complete(1, 150);
        assert_eq!(seq.candidate(150)?, 150);
        assert_eq!(
            a.live()?.into_values().collect::<Vec<_>>(),
            [vec![PgValue::I32(2)]]
        );
        assert_eq!(physical_ids(dir.path(), "items")?, [2]);
        assert!(seq.seal(125, Default::default()).is_err());
        Ok(())
    }

    // Independent data-only oracle. Neither managed recovery nor the
    // coordinator's index, relation decoder or live() participates.
    fn physical(
        cat: &LocalFsCatalog,
        snap: &serde_json::Value,
        mut visit: impl FnMut(i32, Option<&str>),
    ) -> Result<()> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use postberg_iceberg::IcebergCatalog;
        let store = cat.store();
        let records = |path: &serde_json::Value| -> Result<Vec<serde_json::Value>> {
            let b = store.get(path.as_str().unwrap())?;
            apache_avro::Reader::new(b.as_ref())?
                .map(|item| Ok(serde_json::Value::try_from(item?)?))
                .collect()
        };
        for manifest in records(&snap["manifest-list"])? {
            assert_eq!(manifest["content"], 0);
            for entry in records(&manifest["manifest_path"])? {
                if entry["status"] == 2 {
                    continue;
                }
                let file = &entry["data_file"];
                assert_eq!(file["content"], 0);
                let data = store.get(file["file_path"].as_str().unwrap())?;
                let mut count = 0;
                for batch in ParquetRecordBatchReaderBuilder::try_new(data)?
                    .with_batch_size(64)
                    .build()?
                {
                    let batch = batch?;
                    let ids = batch
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::Int32Array>()
                        .unwrap();
                    let values = batch.column_by_name("payload").map(|a| {
                        a.as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .unwrap()
                    });
                    for i in 0..batch.num_rows() {
                        visit(ids.value(i), values.map(|v| v.value(i)));
                        count += 1;
                    }
                }
                assert_eq!(file["record_count"], count);
            }
        }
        Ok(())
    }
    fn physical_ids(dir: &Path, name: &str) -> Result<Vec<i32>> {
        let cat = LocalFsCatalog::new(dir.join(name))?;
        let meta = cat.metadata()?;
        let head = meta["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == meta["current-snapshot-id"])
            .unwrap();
        let mut ids = vec![];
        physical(&cat, head, |id, _| ids.push(id))?;
        ids.sort();
        Ok(ids)
    }
    fn items_binding() -> Binding {
        Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: "pg".into(),
                database_oid: 1,
                table_oid: 1,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "items".into(),
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        }
    }
    fn payload_relation(oid: u32) -> Relation {
        Relation {
            id: 1,
            name: "items".into(),
            namespace: "public".into(),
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
                    name: "payload".into(),
                    oid,
                    typmod: -1,
                    key: false,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        }
    }
    // These fixtures share the production credit pool. Run the jumbo rows
    // one at a time, including the cold index rebuild.
    static LARGE_ROWS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn binary_writer(dir: &Path, threshold: usize, seed: Option<usize>) -> Result<ReplicationLoop> {
        binary_writer_with_budget(dir, threshold, seed, None)
    }

    fn binary_writer_with_budget(
        dir: &Path,
        threshold: usize,
        seed: Option<usize>,
        compaction_memory_bytes: Option<usize>,
    ) -> Result<ReplicationLoop> {
        let cp = checkpoint(dir)?;
        let cat = Arc::new(LocalFsCatalog::new(dir.join("items"))?);
        let mut c = Coordinator::open_managed(
            cat,
            Arc::new(InMemoryPkIndex::default()),
            Some(payload_relation(17)),
            "slot",
            3,
            cp.clone(),
            items_binding(),
        )?;
        c.configure_spill(dir, FIXTURE_THRESHOLD)?;
        if let Some(len) = seed {
            c.insert(vec![PgValue::I32(1), PgValue::Bytes(vec![0x41; len])])?;
        }
        c.flush(10, Crash::None)?;
        cp.checkpoint_only(10, [(c.binding_id(), c.published_batch_id())].into())?;
        Ok(ReplicationLoop::new(
            vec![c],
            &Config {
                spool_dir: Some(dir.into()),
                compaction_file_threshold: Some(threshold),
                compaction_memory_bytes,
                ..Default::default()
            },
        )?)
    }

    const BINARY_DELETE: &[u8] = b"D\0\0\0\x01K\0\x02t\0\0\0\x011n";

    const UNCHANGED: &[u8] = b"U\0\0\0\x01N\0\x02b\0\0\0\x04\0\0\0\x01u";

    fn binary_insert(streamed: bool, id: i32, width: u32) -> Vec<u8> {
        table_insert(streamed, 1, id, width)
    }

    fn table_insert(streamed: bool, oid: u32, id: i32, width: u32) -> Vec<u8> {
        let mut frame = vec![b'I'];
        if streamed {
            frame.extend(1u32.to_be_bytes());
        }
        frame.extend(oid.to_be_bytes());
        frame.extend(b"N\0\x02b\0\0\0\x04");
        frame.extend(id.to_be_bytes());
        frame.push(b'b');
        frame.extend(width.to_be_bytes());
        frame.resize(frame.len() + width as usize, 0xff);
        frame
    }

    #[test]
    fn regular_jumbo_bytea_spill_recovery() -> Result<()> {
        jumbo_bytea_spill_recovery(false)
    }

    #[test]
    fn streamed_jumbo_bytea_spill_recovery() -> Result<()> {
        jumbo_bytea_spill_recovery(true)
    }

    fn jumbo_bytea_spill_recovery(streamed: bool) -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        const WIDTH: u32 = 56 << 20;
        let dir = tempfile::tempdir()?;
        let mut writer = binary_writer(dir.path(), 16, None)?;
        let mut tx = Transactions::new(dir.path().into(), FIXTURE_THRESHOLD);
        begin_xid(&mut writer, &mut tx, streamed)?;
        writer.accept(&mut tx, &binary_insert(streamed, 1, WIDTH))?;
        commit_xid(&mut writer, &mut tx, streamed)?;
        assert_eq!(writer.acked_lsn(), 10);
        writer.flush()?;
        assert_eq!(writer.acked_lsn(), 20);
        let state = writer.tables[0].coordinator.state();
        assert_eq!((state.sequence, state.lsn, state.files.len()), (2, 20, 1));
        // The repeated byte compresses well. Full-size Parquet maxima
        // would exceed the recovery limit at the 64 MiB row boundary.
        assert!(state.files.values().next().unwrap().size < u64::from(WIDTH));
        let snapshot = state.id;
        drop(writer);
        drop(tx);

        let cp = checkpoint(dir.path())?;
        assert_eq!(cp.root().checkpointed_lsn, 20);
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("items"))?);
        let recovered = Coordinator::open_managed(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            None,
            "slot",
            3,
            cp.clone(),
            cp.table("1:1").unwrap().binding,
        )?;
        assert_eq!(recovered.acknowledged(), 20);
        assert_eq!(recovered.state().id, snapshot);
        assert_eq!(cat.metadata()?["current-snapshot-id"], snapshot);
        let rows = recovered.live()?;
        assert_eq!(rows.len(), 1);
        let [PgValue::I32(1), PgValue::Bytes(payload)] = rows.values().next().unwrap().as_slice()
        else {
            panic!("unexpected recovered row");
        };
        assert_eq!(payload.len(), WIDTH as usize);
        assert!(payload.iter().all(|&b| b == 0xff));
        Ok(())
    }

    fn idle_marker(writer: &mut ReplicationLoop, lsn: u64) -> Result<()> {
        let mut tx = Transactions::new(writer.spool_dir.clone(), writer.threshold);
        tx.idle = Some((lsn, vec![1]));
        let mut msg = b"M\0\0\0\0\0\0\0\0\0postberg.idle\0\0\0\0\x01\x01".to_vec();
        msg[2..10].copy_from_slice(&lsn.to_be_bytes());
        writer.accept(&mut tx, &msg)?;
        assert!(tx.idle.is_none());
        writer.idle_cut()?;
        writer.finish()?;
        assert_eq!(writer.acked_lsn(), lsn);
        Ok(())
    }

    fn assert_quiet(dir: &Path, writer: &mut ReplicationLoop) -> Result<()> {
        use postberg_iceberg::IcebergCatalog;
        let cat = LocalFsCatalog::new(dir.join("items"))?;
        let store = cat.store();
        let objects = || store.list_prefix(&format!("{}/", store.root()));
        let before = objects()?;
        let meta = cat.metadata()?;
        let start = writer.acked_lsn();
        for lsn in start + 1..=start + 4 {
            idle_marker(writer, lsn)?;
            // Every automatic scan has a worker. Even a finished worker
            // stays present until poll(), so this cannot miss a fast scan.
            assert!(writer.tables[0].worker.is_none());
            assert_eq!(
                writer.tables[0].coordinator.state().id,
                meta["current-snapshot-id"]
            );
            assert_eq!(cat.metadata()?, meta);
            assert_eq!(objects()?, before);
        }
        Ok(())
    }

    fn finish_compaction(writer: &mut ReplicationLoop) -> Result<()> {
        let table = &mut writer.tables[0];
        assert!(table.worker.is_some());
        let start = Instant::now();
        while table.poll()? {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "compaction timeout"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    #[test]
    fn idle_markers_skip_single_clean_file_but_allow_delete_cleanup() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut writer = binary_writer(dir.path(), 1, Some(1))?;
        assert_eq!(writer.tables[0].coordinator.state().files.len(), 1);
        assert_quiet(dir.path(), &mut writer)?;
        let mut tx = Transactions::default();
        for frame in [&begin()[..], BINARY_DELETE, &commit(20)] {
            writer.accept(&mut tx, frame)?;
        }
        writer.flush()?;
        finish_compaction(&mut writer)?;
        assert!(writer.tables[0].coordinator.state().files.is_empty());
        assert_quiet(dir.path(), &mut writer)
    }

    #[test]
    fn oversized_compaction_reports_capacity_and_retries_on_new_snapshot() -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        let dir = tempfile::tempdir()?;
        // Pin an explicit compaction budget below the 33 MiB row so the capacity
        // guard fires deterministically regardless of host RAM size.
        let mut writer = binary_writer_with_budget(dir.path(), 2, Some(33 << 20), Some(16 << 20))?;
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()?,
        );
        let phase = std::cell::Cell::new(0usize);
        let ack20_at = std::cell::Cell::new(None::<Instant>);
        let ack30_at = std::cell::Cell::new(None::<Instant>);
        let jumbo = binary_insert(false, 2, 1);
        let initial_frames: Vec<Vec<u8>> = vec![begin().to_vec(), jumbo, commit(20).to_vec()];
        let delete_frames: Vec<Vec<u8>> = vec![
            begin().to_vec(),
            BINARY_DELETE.to_vec(),
            commit(30).to_vec(),
        ];
        let mut idx = 0usize;
        let end = writer
            .stream_with(
                &rt,
                Arc::default(),
                async || match phase.get() {
                    0 => {
                        if idx < initial_frames.len() {
                            let frame = initial_frames[idx].clone();
                            idx += 1;
                            return Ok(Some(frame));
                        }
                        phase.set(1);
                        idx = 0;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    1 => {
                        // Wait after LSN 20 ack so the production polling loop
                        // dispatches automatic compaction, catches Capacity, records
                        // skipped_automatic, and keeps streaming without exiting.
                        if ack20_at
                            .get()
                            .is_some_and(|t| t.elapsed() >= Duration::from_millis(800))
                        {
                            phase.set(2);
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    2 => {
                        if idx < delete_frames.len() {
                            let frame = delete_frames[idx].clone();
                            idx += 1;
                            return Ok(Some(frame));
                        }
                        phase.set(3);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    _ => {
                        if ack30_at
                            .get()
                            .is_some_and(|t| t.elapsed() >= Duration::from_millis(800))
                        {
                            exn::bail!(CliError::new("test EOF"));
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                },
                || Ok((if phase.get() < 2 { 25 } else { 35 }, vec![1])),
                |lsn| {
                    if lsn >= 20 && ack20_at.get().is_none() {
                        ack20_at.set(Some(Instant::now()));
                    }
                    if lsn >= 30 && ack30_at.get().is_none() {
                        ack30_at.set(Some(Instant::now()));
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(end.to_string(), "test EOF");
        if writer.tables[0].worker.is_some() {
            finish_compaction(&mut writer)?;
        }
        assert_eq!(writer.tables[0].coordinator.state().files.len(), 1);
        assert_quiet(dir.path(), &mut writer)?;

        // Also verify automatic skip + manual Capacity propagation directly.
        let dir2 = tempfile::tempdir()?;
        let mut manual_writer =
            binary_writer_with_budget(dir2.path(), 2, Some(33 << 20), Some(16 << 20))?;
        let mut tx = Transactions::default();
        for frame in [&begin()[..], &binary_insert(false, 2, 1), &commit(20)] {
            manual_writer.accept(&mut tx, frame)?;
        }
        manual_writer.flush()?;
        let oversized = manual_writer.tables[0].coordinator.state().id;
        assert!(manual_writer.tables[0].coordinator.fits_compaction());
        // Automatic poll skips without returning an error and records the skip.
        finish_compaction(&mut manual_writer)?;
        assert!(
            manual_writer.tables[0]
                .skipped_automatic
                .iter()
                .any(|(id, _)| *id == oversized)
        );
        assert_eq!(manual_writer.tables[0].coordinator.state().id, oversized);
        // Manual execution still propagates the typed Capacity error.
        let err = manual_writer.tables[0]
            .coordinator
            .plan()?
            .execute()
            .err()
            .expect("manual compaction must propagate Capacity");
        assert!(
            postberg_engine::find_error::<postberg_engine::CompactionCapacity>(&err).is_some(),
            "{err:?}"
        );
        manual_writer.tables[0].coordinator.cancel_compaction();
        assert_quiet(dir2.path(), &mut manual_writer)
    }

    #[test]
    fn oversized_puffin_and_parquet_footers_report_capacity_and_keep_stream_running() -> Result<()>
    {
        use postberg_iceberg::CompactionCapacity;
        use postberg_iceberg::DataFile;
        use postberg_iceberg::IcebergCatalog;
        use postberg_iceberg::LocalFsCatalog;
        use postberg_iceberg::Tier;
        use postberg_iceberg::admitted_batches;
        use postberg_iceberg::commit_request;
        use postberg_pg::Column;
        use postberg_pg::PgValue;
        use postberg_pg::Relation;

        // Part A: Exact R6-P1-01 production trace — 800 v3 L2 files (4 rows each,
        // ~180-byte paths), delete 1 row from each in one publication so
        // write_deletes() emits 1 shared Puffin object whose valid footer exceeds
        // the 4 MiB worker's 131,072-byte limit. Automatic Table::poll() inside
        // stream_with() must catch CompactionCapacity, record skipped_automatic,
        // and continue replicating new inserts without terminating.
        let dir = tempfile::tempdir()?;
        let rel = Relation {
            id: 1,
            name: "items".into(),
            namespace: "public".into(),
            identity: b'd',
            columns: vec![Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            }],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("items"))?);
        let cp = checkpoint(dir.path())?;
        cp.trust_external_replacements();
        let mut coord = Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel.clone()),
            "slot",
            2,
        )?;
        let mut b = items_binding();
        b.table_uuid = cat.metadata()?["table-uuid"].as_str().unwrap().into();
        coord.bind(cp.clone(), b.clone())?;
        for i in 1..=800u32 {
            let base = (i as i32) * 10;
            for j in 0..4 {
                coord.insert(vec![PgValue::I32(base + j)])?;
            }
        }
        coord.flush(10, Crash::None)?;

        // External trusted replacement in v2 redistributes the 3,200 rows into
        // 800 L2 files with ~180-byte paths, then upgrade the table to v3.
        let store = cat.store();
        let pad = "p".repeat(140);
        let mut state = coord.state().successor();
        state.lsn = 10;
        state.files.clear();
        state.stats.clear();
        let mut del_keys = Vec::with_capacity(800);
        for i in 1..=800u32 {
            let base = (i as i32) * 10;
            let rows: Vec<Vec<PgValue>> = (0..4).map(|j| vec![PgValue::I32(base + j)]).collect();
            let batch = rel.batch(&rows)?;
            let bytes = postberg_iceberg::sorted_parquet(&batch, &[0, 1, 2, 3])?;
            let path = format!("{}/data/puffin-{i:04}-{pad}.parquet", store.root());
            store.put(&path, bytes.clone())?;
            let min_pk = postberg_index::EncodedPk::default().i32(base).0;
            let max_pk = postberg_index::EncodedPk::default().i32(base + 3).0;
            state.files.insert(
                i,
                DataFile {
                    path,
                    size: bytes.len() as u64,
                    count: 4,
                    first_row: None,
                    snapshot: state.id,
                    sequence: state.sequence,
                    file_sequence_number: Some(state.sequence),
                    lsn: 10,
                    delete: None,
                },
            );
            state.stats.insert(
                i,
                postberg_iceberg::FileStats {
                    tier: Tier::L2,
                    min_pk,
                    max_pk,
                    ..Default::default()
                },
            );
            del_keys.push(vec![PgValue::I32(base)]);
        }
        state.next_file = 800;
        let meta = cat.metadata()?;
        state.allocate(&meta)?;
        let req = commit_request(&*store, &meta, coord.state().id, &state, "replace")?;
        cat.submit(&req)?;
        coord.recover()?;
        drop(coord);

        // Upgrade catalog to Iceberg v3 and reopen managed coordinator at v3.
        let meta_dir = dir.path().join("items").join("metadata");
        let ver: u64 = std::fs::read_to_string(meta_dir.join("version-hint.text"))?
            .trim()
            .parse()?;
        let meta_file = meta_dir.join(format!("v{ver}.metadata.json"));
        let mut meta_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&meta_file)?)?;
        meta_json["format-version"] = serde_json::json!(3);
        meta_json["next-row-id"] = serde_json::json!(3200);
        std::fs::write(&meta_file, serde_json::to_vec(&meta_json)?)?;
        let mut coord = Coordinator::open_managed(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel.clone()),
            "slot",
            3,
            cp.clone(),
            b,
        )?;

        // Delete 1 row from each of the 800 L2 files in one publication so
        // postberg-engine emits 1 shared Puffin DV object whose valid footer
        // exceeds 4 MiB / 32 (131,072 bytes).
        for key_row in del_keys {
            coord.delete(&key_row)?;
        }
        coord.flush(15, Crash::None)?;
        cp.checkpoint_only(
            15,
            [(coord.binding_id(), coord.published_batch_id())].into(),
        )?;
        let initial_snap = coord.state().id;

        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            compaction_memory_bytes: Some(4 << 20),
            ..Default::default()
        };
        let mut writer = ReplicationLoop::new(vec![coord], &config)?;

        // Manual execution must return typed CompactionCapacity on the valid
        // oversized Puffin footer.
        let manual_err = writer.tables[0]
            .coordinator
            .plan()?
            .execute()
            .err()
            .expect("oversized Puffin footer must fail under 4 MiB budget");
        assert!(
            postberg_engine::find_error::<CompactionCapacity>(&manual_err).is_some(),
            "expected CompactionCapacity, got: {manual_err:?}"
        );
        writer.tables[0].coordinator.cancel_compaction();

        // Production stream_with() loop must catch CompactionCapacity, record
        // skipped_automatic, and continue replicating a new insert cleanly.
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()?,
        );
        let phase = std::cell::Cell::new(0usize);
        let ack20_at = std::cell::Cell::new(None::<Instant>);
        let ack30_at = std::cell::Cell::new(None::<Instant>);
        let first_frames: Vec<Vec<u8>> =
            vec![begin().to_vec(), INSERT.to_vec(), commit(20).to_vec()];
        let second_frames: Vec<Vec<u8>> = vec![
            begin().to_vec(),
            b"I\0\0\0\x01N\0\x01t\0\0\0\x012".to_vec(),
            commit(30).to_vec(),
        ];
        let mut idx = 0usize;
        let end = writer
            .stream_with(
                &rt,
                Arc::default(),
                async || match phase.get() {
                    0 => {
                        if idx < first_frames.len() {
                            let f = first_frames[idx].clone();
                            idx += 1;
                            return Ok(Some(f));
                        }
                        phase.set(1);
                        idx = 0;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    1 => {
                        // Wait after LSN 20 ack so stream_with() spawns
                        // automatic Class B compaction on the oversized Puffin
                        // footer, catches CompactionCapacity, and keeps running.
                        if ack20_at
                            .get()
                            .is_some_and(|t| t.elapsed() >= Duration::from_millis(1000))
                        {
                            phase.set(2);
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    2 => {
                        if idx < second_frames.len() {
                            let f = second_frames[idx].clone();
                            idx += 1;
                            return Ok(Some(f));
                        }
                        phase.set(3);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                    _ => {
                        if ack30_at
                            .get()
                            .is_some_and(|t| t.elapsed() >= Duration::from_millis(1000))
                        {
                            exn::bail!(CliError::new("test EOF"));
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(None)
                    }
                },
                || Ok((if phase.get() < 2 { 25 } else { 35 }, vec![1])),
                |lsn| {
                    if lsn >= 20 && ack20_at.get().is_none() {
                        ack20_at.set(Some(Instant::now()));
                    }
                    if lsn >= 30 && ack30_at.get().is_none() {
                        ack30_at.set(Some(Instant::now()));
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(end.to_string(), "test EOF");
        if writer.tables[0].worker.is_some() {
            finish_compaction(&mut writer)?;
        }
        let final_snap = writer.tables[0].coordinator.state().id;
        assert_ne!(final_snap, initial_snap);
        assert!(
            writer.tables[0]
                .skipped_automatic
                .iter()
                .any(|(id, _)| *id == final_snap),
            "automatic poll must record skip for oversized Puffin footer on snapshot {final_snap}"
        );
        assert!(writer.tables[0].coordinator.state().lsn >= 30);

        // Part B: Valid Parquet footer exceeding memory/16 must return typed
        // CompactionCapacity while structurally corrupt trailers remain fatal.
        let sample_batch = rel.batch(&[vec![PgValue::I32(1)]])?;
        let mut props = parquet::file::properties::WriterProperties::builder();
        let big_meta = "m".repeat(300 * 1024);
        props = props.set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue {
            key: "postberg.pad".into(),
            value: Some(big_meta),
        }]));
        let mut pq_buf = Vec::new();
        {
            let mut pw = parquet::arrow::ArrowWriter::try_new(
                &mut pq_buf,
                sample_batch.schema(),
                Some(props.build()),
            )?;
            pw.write(&sample_batch)?;
            pw.close()?;
        }
        let mut tmp_pq = tempfile::tempfile()?;
        std::io::Write::write_all(&mut tmp_pq, &pq_buf)?;
        let pq_err = admitted_batches(tmp_pq, 4 << 20)
            .expect_err("oversized valid Parquet footer must fail under 4 MiB budget");
        assert!(
            postberg_iceberg::find_error::<CompactionCapacity>(&pq_err).is_some(),
            "expected CompactionCapacity for valid oversized Parquet footer, got: {pq_err:?}"
        );
        // Structurally corrupt Parquet trailer must NOT be classified as CompactionCapacity.
        let mut corrupt = pq_buf;
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xFF;
        let mut tmp_bad = tempfile::tempfile()?;
        std::io::Write::write_all(&mut tmp_bad, &corrupt)?;
        let corrupt_err =
            admitted_batches(tmp_bad, 4 << 20).expect_err("corrupt Parquet trailer must fail");
        assert!(
            postberg_iceberg::find_error::<CompactionCapacity>(&corrupt_err).is_none(),
            "corrupt trailer must remain fatal, not CompactionCapacity"
        );
        Ok(())
    }

    fn begin_xid(w: &mut ReplicationLoop, tx: &mut Transactions, streamed: bool) -> Result<()> {
        if streamed {
            Ok(w.accept(tx, b"S\0\0\0\x01\x01")?)
        } else {
            Ok(w.accept(tx, &begin())?)
        }
    }

    fn commit_xid(w: &mut ReplicationLoop, tx: &mut Transactions, streamed: bool) -> Result<()> {
        commit_at(w, tx, streamed, 20)
    }

    fn commit_at(
        w: &mut ReplicationLoop,
        tx: &mut Transactions,
        streamed: bool,
        lsn: u64,
    ) -> Result<()> {
        if streamed {
            w.accept(tx, b"E")?;
            let mut end = [0; 30];
            end[0] = b'c';
            end[4] = 1;
            end[14..22].copy_from_slice(&lsn.to_be_bytes());
            Ok(w.accept(tx, &end)?)
        } else {
            Ok(w.accept(tx, &commit(lsn))?)
        }
    }

    #[test]
    fn regular_index_prefix() -> Result<()> {
        index_prefix(false)
    }

    #[test]
    fn streamed_index_prefix() -> Result<()> {
        index_prefix(true)
    }

    fn index_prefix(streamed: bool) -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            flush_interval_ms: Some(600_000),
            flush_max_events: Some(0),
            ..Default::default()
        };
        let mut w = ReplicationLoop::new(vec![c], &config)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        for (range, lsn) in [(0i32..20_000, 20), (20_000..340_000, 30)] {
            begin_xid(&mut w, &mut tx, streamed)?;
            let mut frame = vec![b'I'];
            if streamed {
                frame.extend(1u32.to_be_bytes());
            }
            frame.extend(b"\0\0\0\x01N\0\x01b\0\0\0\x04");
            let prefix = frame.len();
            for id in range {
                frame.truncate(prefix);
                frame.extend(id.to_be_bytes());
                w.accept(&mut tx, &frame)?;
            }
            assert_eq!(w.acked_lsn(), 10);
            commit_at(&mut w, &mut tx, streamed, lsn)?;
            if lsn == 20 {
                assert!(w.remaining().unwrap() > Duration::ZERO);
            }
        }
        assert_eq!(cp.root().checkpointed_lsn, 20);
        assert_eq!(w.pending_events, 320_000);
        assert_eq!(
            physical_ids(dir.path(), "items")?,
            (0..20_000).collect::<Vec<_>>()
        );
        w.sequencer.sent(20)?;
        assert!(w.sequencer.sent(30).is_err());
        w.flush()?;
        w.sequencer.sent(30)?;
        assert_eq!(cp.root().checkpointed_lsn, 30);
        assert_eq!(w.tables[0].coordinator.state().sequence, 3);
        drop((w, tx, cp));
        let c = cold_items(dir.path(), 30)?;
        let rows = c.live()?;
        assert_eq!(rows.len(), 340_000);
        for (id, row) in (0i32..).zip(rows.values()) {
            assert_eq!(row.as_slice(), [PgValue::I32(id)]);
        }
        eprintln!(
            "streamed={streamed}, prefix=20000, rows=340000, checkpoint and feedback=30, cold restart verified"
        );
        Ok(())
    }

    fn cold_items(dir: &Path, end: u64) -> Result<Coordinator> {
        let cp = checkpoint(dir)?;
        assert_eq!(cp.root().checkpointed_lsn, end);
        let c = Coordinator::open_managed(
            Arc::new(LocalFsCatalog::new(dir.join("items"))?),
            Arc::new(InMemoryPkIndex::default()),
            None,
            "slot",
            3,
            cp.clone(),
            cp.table("1:1").unwrap().binding,
        )?;
        assert_eq!(c.acknowledged(), end);
        Ok(c)
    }

    #[test]
    fn regular_mixed_size() -> Result<()> {
        mixed_size(false)
    }

    #[test]
    fn streamed_mixed_size() -> Result<()> {
        mixed_size(true)
    }

    const MIXED_ROWS: i32 = 300_000;
    const JUMBO: u32 = 62 << 20;

    fn mixed_source(tables: usize) -> Result<Credits> {
        Ok(Credits::reserve(
            (1 << 30)
                + postberg_pg::contract_buffer_bytes(tables)
                + tables * postberg_pg::contract_entry_bytes("items", "id,payload"),
        )?)
    }

    fn verify_binary(row: &[PgValue], id: i32, width: u32) {
        let [PgValue::I32(key), PgValue::Bytes(bytes)] = row else {
            panic!("missing binary row");
        };
        assert_eq!(*key, id);
        assert_eq!(bytes.len(), width as usize);
        assert!(bytes.iter().all(|&b| b == 0xff));
    }

    // The production ledger is process-wide. Run each memory-pressure
    // workload with an independent wire reservation.
    fn isolated_mixed() -> Result<bool> {
        isolated_replay(2 << 30)
    }

    fn isolated_replay(ceiling: usize) -> Result<bool> {
        if std::env::var_os("POSTBERG_MIXED_CHILD").is_some() {
            postberg_engine::set_process_credit_bytes(ceiling)?;
            return Ok(false);
        }
        let name = std::thread::current();
        let status = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", name.name().unwrap(), "--nocapture"])
            .env("POSTBERG_MIXED_CHILD", "1")
            .status()?;
        assert!(status.success(), "mixed-size child failed");
        Ok(true)
    }

    #[test]
    fn small_overlay_batches_replayed_rows() -> Result<()> {
        if isolated_replay((512 << 20) * 7 / 10)? {
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        let mut w = binary_writer(dir.path(), 0, None)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, false)?;
        for id in 1..=32 {
            w.accept(&mut tx, &binary_insert(false, id, 4096))?;
        }
        commit_xid(&mut w, &mut tx, false)?;
        assert!(w.peak_overlay_bytes >= 32 * 4096);
        w.flush()?;
        assert_eq!(w.tables[0].coordinator.live()?.len(), 32);
        Ok(())
    }

    fn mixed_size(streamed: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(1)?;
        let dir = tempfile::tempdir()?;
        let mut w = binary_writer(dir.path(), 0, None)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, streamed)?;
        for id in 0..MIXED_ROWS {
            w.accept(
                &mut tx,
                &binary_insert(streamed, id, if id == 0 { JUMBO } else { 0 }),
            )?;
        }
        commit_xid(&mut w, &mut tx, streamed)?;
        assert_eq!(w.acked_lsn(), 10);
        w.flush()?;
        w.sequencer.sent(20)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        drop((w, tx));
        let c = cold_items(dir.path(), 20)?;
        let rows = c.live()?;
        assert_eq!(rows.len(), MIXED_ROWS as usize);
        for (id, row) in (0..MIXED_ROWS).zip(rows.values()) {
            verify_binary(row, id, if id == 0 { JUMBO } else { 0 });
        }
        eprintln!(
            "streamed={streamed}, wire=1 GiB, rows={MIXED_ROWS}, jumbo=62 MiB, checkpoint and feedback=20, cold restart verified"
        );
        Ok(())
    }

    // Build a real shared object without replaying 12 million setup deletes.
    // Every live file has one survivor and a dense 8 KiB Roaring container.
    const TARGETS: u32 = 3072;
    const PER_FILE: i32 = 4098;
    const TOAST_WIDTH: u32 = 16 << 10;
    fn seed_shared_puffin(dir: &Path, targets: u32, tables: u32) -> Result<u64> {
        seed_puffin(dir, targets, tables, false)
    }

    fn seed_puffin(dir: &Path, targets: u32, tables: u32, extra_toast: bool) -> Result<u64> {
        use postberg_engine::checkpoint::Outcome;
        use postberg_engine::checkpoint::Proposal;
        use postberg_iceberg::IcebergCatalog;
        use postberg_iceberg::Vectors;

        let cp = checkpoint(dir)?;
        let mut participants = BTreeMap::new();
        for id in 2..=tables {
            let mut rel = payload_relation(17);
            rel.id = id;
            rel.name = format!("items{id}");
            let mut binding = items_binding();
            binding.source_relation_incarnation.table_oid = id;
            binding.destination_catalog_id = rel.name.clone();
            let mut other = Coordinator::open_managed(
                Arc::new(LocalFsCatalog::new(dir.join(&rel.name))?),
                Arc::new(InMemoryPkIndex::default()),
                Some(rel),
                "slot",
                3,
                cp.clone(),
                binding,
            )?;
            other.flush(10, Crash::None)?;
            participants.insert(other.binding_id(), other.published_batch_id());
        }
        let mut rel = payload_relation(17);
        if extra_toast {
            rel.columns.push(Column {
                id: 3,
                name: "extra".into(),
                ..rel.columns[1].clone()
            });
        }
        let mut c = Coordinator::open_managed(
            Arc::new(LocalFsCatalog::new(dir.join("items"))?),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel),
            "slot",
            3,
            cp.clone(),
            items_binding(),
        )?;
        c.flush(10, Crash::None)?;
        participants.insert(c.binding_id(), 1);
        cp.checkpoint_only(10, participants.clone())?;
        let cat = LocalFsCatalog::new(dir.join("items"))?;
        let store = cat.store();
        let binding = cp.table("1:1").unwrap().binding;
        let lease = cp.lease(&binding, store.root().into())?;
        let mut next = c.state().successor();
        next.staging_id = Some(lease.clone());
        next.lsn = 11;
        let prefix = format!("{}/data/postberg/{lease}", store.root());
        let mut vectors = Vectors::new();
        for i in 0..targets {
            let first = 1 + i as i32 * PER_FILE;
            let keys: Vec<_> = (first..first + PER_FILE).collect();
            let mut rows: Vec<_> = keys
                .iter()
                .map(|&key| vec![PgValue::I32(key), PgValue::Bytes(vec![])])
                .collect();
            if extra_toast {
                for row in &mut rows {
                    row.push(PgValue::Null);
                }
                if i == 0 {
                    rows[0][1] = PgValue::Bytes(vec![0xff; FULL_WIDTH as usize]);
                    rows[0][2] = PgValue::Bytes(vec![0xff; TOAST_WIDTH as usize]);
                }
            } else if i == 0 {
                rows[0][1] = PgValue::Bytes(vec![0xff; TOAST_WIDTH as usize]);
            }
            let data = postberg_iceberg::sorted_parquet(&c.relation().batch(&rows)?, &keys)?;
            let path = format!("{prefix}-{i:04}.parquet");
            let size = data.len() as u64;
            store.put(&path, data)?;
            vectors.insert(path.clone(), (1..PER_FILE as u64).collect());
            next.next_file += 1;
            next.files.insert(
                next.next_file,
                postberg_iceberg::DataFile {
                    path,
                    size,
                    count: PER_FILE as u64,
                    delete: None,
                    snapshot: next.id,
                    sequence: next.sequence,
                    file_sequence_number: Some(next.sequence),
                    first_row: Some(next.next_row),
                    lsn: next.lsn,
                },
            );
            next.next_row += PER_FILE as u64;
        }
        let data = postberg_iceberg::write_puffin(&vectors)?;
        let size = data.len() as u64;
        assert!(size > 24 << 20);
        let path = format!("{prefix}-shared.puffin");
        let blobs = postberg_iceberg::puffin_blobs(&data)?;
        assert_eq!(blobs.len(), targets as usize);
        for (f, b) in next.files.values_mut().zip(blobs) {
            assert_eq!(b.properties["referenced-data-file"], f.path);
            f.delete = Some(postberg_iceberg::DeleteFile {
                path: path.clone(),
                size,
                offset: b.offset,
                length: b.length,
                count: PER_FILE as u64 - 1,
                snapshot: next.id,
                sequence: next.sequence,
                file_sequence_number: Some(next.sequence),
            });
        }
        store.put(&path, data)?;
        let parent = c.state().id;
        let body = postberg_iceberg::commit_request(
            &*store,
            &cat.metadata()?,
            parent,
            &next,
            "overwrite",
        )?;
        let p = cp.prepare(
            Proposal {
                key: binding.key(),
                lease,
                parent,
                predecessor: 1,
                successor: 2,
                commits: vec![1],
                cancellations: vec![],
            },
            &next,
            body,
        )?;
        let outcome = cp.post(&p, &cat)?;
        assert_eq!(outcome, Outcome::Committed);
        cp.finish(&p, outcome)?;
        participants.insert(binding.key(), 2);
        cp.checkpoint_only(11, participants)?;
        Ok(size)
    }

    #[test]
    fn mixed_shared_puffin() -> Result<()> {
        shared_puffin(false)
    }

    #[test]
    fn mixed_toast_shared_puffin() -> Result<()> {
        shared_puffin(true)
    }

    fn shared_puffin(toast: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(1)?;
        let dir = tempfile::tempdir()?;
        let size = seed_shared_puffin(dir.path(), TARGETS, 1)?;
        let c = cold_items(dir.path(), 11)?;
        let shared = c.state().files[&1].delete.as_ref().unwrap().path.clone();
        let mut w = ReplicationLoop::new(
            vec![c],
            &Config {
                spool_dir: Some(dir.path().into()),
                compaction_file_threshold: Some(0),
                ..Default::default()
            },
        )?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, false)?;
        w.accept(&mut tx, if toast { UNCHANGED } else { BINARY_DELETE })?;
        let base = 20_000_000;
        for id in 0..MIXED_ROWS - 1 {
            w.accept(
                &mut tx,
                &binary_insert(false, base + id, if id == 0 { JUMBO } else { 0 }),
            )?;
        }
        commit_xid(&mut w, &mut tx, false)?;
        assert_eq!(w.acked_lsn(), 11);
        assert!(w.tables[0].coordinator.state().masks.is_empty());
        w.flush()?;
        w.sequencer.sent(20)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        drop((w, tx));
        let c = cold_items(dir.path(), 20)?;
        let changed = c.state().files[&1].delete.as_ref().unwrap();
        assert_ne!(changed.path, shared);
        assert_eq!(changed.count, PER_FILE as u64);
        assert_eq!(c.state().files[&2].delete.as_ref().unwrap().path, shared);
        let rows = c.live()?;
        let first = u32::from(!toast);
        assert_eq!(
            rows.len(),
            (TARGETS - first) as usize + MIXED_ROWS as usize - 1
        );
        let ids = (first..TARGETS)
            .map(|i| 1 + i as i32 * PER_FILE)
            .chain(base..base + MIXED_ROWS - 1);
        for (id, row) in ids.zip(rows.values()) {
            verify_binary(
                row,
                id,
                if id == base {
                    JUMBO
                } else if id == 1 {
                    TOAST_WIDTH
                } else {
                    0
                },
            );
        }
        eprintln!(
            "unchanged TOAST={toast}, wire=1 GiB, shared Puffin bytes={size}, targets={TARGETS}, keys=300000, jumbo=62 MiB, checkpoint and feedback=20, cold restart verified"
        );
        Ok(())
    }

    const DENSE_TARGETS: u32 = 3860;
    const FULL_WIDTH: u32 = 52 << 20;

    fn cold_puffin_writer(dir: &Path, count: u32) -> Result<ReplicationLoop> {
        let cold = cold_items(dir, 11)?;
        assert!(cold.state().masks.is_empty());
        let cp = cold.checkpoint().unwrap();
        let mut tables = vec![cold];
        for id in 2..=count {
            let binding = cp.table(&format!("{id}:1")).unwrap().binding;
            tables.push(Coordinator::open_managed(
                Arc::new(LocalFsCatalog::new(
                    dir.join(&binding.destination_catalog_id),
                )?),
                Arc::new(InMemoryPkIndex::default()),
                None,
                "slot",
                3,
                cp.clone(),
                binding,
            )?);
        }
        let w = ReplicationLoop::new(
            tables,
            &Config {
                spool_dir: Some(dir.join("spool")),
                compaction_file_threshold: Some(0),
                ..Default::default()
            },
        )?;
        assert_eq!(w.threshold, 8 << 20);
        assert_eq!(w.acked_lsn(), 11);
        Ok(w)
    }

    fn full_relation(streamed: bool, rel: &Relation) -> Vec<u8> {
        let mut frame = vec![b'R'];
        if streamed {
            frame.extend(1u32.to_be_bytes());
        }
        frame.extend(rel.id.to_be_bytes());
        frame.extend(format!("{}\0{}\0f", rel.namespace, rel.name).bytes());
        frame.extend((rel.columns.len() as u16).to_be_bytes());
        for col in &rel.columns {
            frame.push(1);
            frame.extend(col.name.bytes());
            frame.push(0);
            frame.extend(col.oid.to_be_bytes());
            frame.extend(col.typmod.to_be_bytes());
        }
        frame
    }

    fn full_update(streamed: bool, oid: u32, toast: bool) -> Vec<u8> {
        let mut frame = vec![b'U'];
        if streamed {
            frame.extend(1u32.to_be_bytes());
        }
        frame.extend(oid.to_be_bytes());
        for (tag, byte) in [(b'O', 0xff), (b'N', 0x42)] {
            frame.push(tag);
            frame.extend(if toast { 3u16 } else { 2u16 }.to_be_bytes());
            frame.extend(b"b\0\0\0\x04\0\0\0\x01b");
            frame.extend(FULL_WIDTH.to_be_bytes());
            frame.resize(frame.len() + FULL_WIDTH as usize, byte);
            if toast {
                frame.push(b'u');
            }
        }
        frame
    }

    #[test]
    fn regular_full_update_cold_toast() -> Result<()> {
        full_update_cold_toast(false)
    }

    #[test]
    fn streamed_full_update_cold_toast() -> Result<()> {
        full_update_cold_toast(true)
    }

    fn full_update_cold_toast(streamed: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(2)?;
        let dir = tempfile::tempdir()?;
        let size = seed_shared_puffin(dir.path(), DENSE_TARGETS, 2)?;
        let mut w = cold_puffin_writer(dir.path(), 2)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, streamed)?;
        let relation = full_relation(streamed, w.tables[1].coordinator.relation());
        let mut update = UNCHANGED.to_vec();
        if streamed {
            update.splice(1..1, 1u32.to_be_bytes());
        }
        w.accept(&mut tx, &relation)?;
        w.accept(&mut tx, &table_insert(streamed, 2, 1, FULL_WIDTH))?;
        w.accept(&mut tx, &full_update(streamed, 2, false))?;
        w.accept(&mut tx, &update)?;
        commit_xid(&mut w, &mut tx, streamed)?;
        assert_eq!(w.acked_lsn(), 11);
        assert!(w.sequencer.sent(20).is_err());
        w.flush()?;
        w.sequencer.sent(20)?;
        assert!(!w.poisoned);
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        assert_eq!(w.sequencer.feedback_lsn, 20);
        for t in &w.tables {
            assert_eq!(t.coordinator.acknowledged(), 20);
        }
        let survivors = w.tables[0].coordinator.live()?;
        assert_eq!(survivors.len(), DENSE_TARGETS as usize);
        for (n, row) in (0..DENSE_TARGETS).zip(survivors.values()) {
            verify_binary(
                row,
                1 + n as i32 * PER_FILE,
                if n == 0 { TOAST_WIDTH } else { 0 },
            );
        }
        let updated = w.tables[1].coordinator.live()?;
        assert_eq!(updated.len(), 1);
        verify_full_update(updated.values().next().unwrap());
        eprintln!(
            "streamed={streamed}, wire=1 GiB, shared Puffin bytes={size}, targets={DENSE_TARGETS}, threshold=8 MiB, FULL=52+52 MiB, cold TOAST verified, checkpoint and feedback=20"
        );
        Ok(())
    }

    fn verify_full_update(row: &[PgValue]) {
        let [PgValue::I32(1), PgValue::Bytes(bytes)] = row else {
            panic!("missing updated row");
        };
        assert_eq!(bytes.len(), FULL_WIDTH as usize);
        assert!(bytes.iter().all(|&b| b == 0x42));
    }

    #[test]
    fn full_update_same_frame_cold_toast() -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(1)?;
        let dir = tempfile::tempdir()?;
        seed_puffin(dir.path(), DENSE_TARGETS, 1, true)?;
        let mut w = cold_puffin_writer(dir.path(), 1)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, false)?;
        let relation = full_relation(false, w.tables[0].coordinator.relation());
        w.accept(&mut tx, &relation)?;
        // The third column is unresolved in both images. The typed old
        // row cannot supply it, so this frame must read the shared Puffin.
        w.accept(&mut tx, &full_update(false, 1, true))?;
        commit_xid(&mut w, &mut tx, false)?;
        w.flush()?;
        w.sequencer.sent(20)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        assert_eq!(w.sequencer.feedback_lsn, 20);
        let rows = w.tables[0].coordinator.live()?;
        assert_eq!(rows.len(), DENSE_TARGETS as usize);
        let first = rows.values().next().unwrap();
        verify_full_update(&first[..2]);
        assert_eq!(first[2], PgValue::Bytes(vec![0xff; TOAST_WIDTH as usize]));
        eprintln!("FULL=52+52 MiB, same-frame cold TOAST verified, checkpoint and feedback=20");
        Ok(())
    }

    #[test]
    fn regular_cold_toast_siblings() -> Result<()> {
        cold_toast_siblings(false)
    }

    #[test]
    fn streamed_cold_toast_siblings() -> Result<()> {
        cold_toast_siblings(true)
    }

    fn cold_toast_siblings(streamed: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        const WIDTH: u32 = 31 << 18;
        const JUMBO_ID: i32 = 20_000_000;
        let _source = mixed_source(25)?;
        let dir = tempfile::tempdir()?;
        let size = seed_shared_puffin(dir.path(), DENSE_TARGETS, 25)?;
        let mut w = cold_puffin_writer(dir.path(), 25)?;
        let cp = w.checkpoint.clone();
        let (masks, _) = postberg_iceberg::delete_footprint(w.tables[0].coordinator.state())?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, streamed)?;
        w.accept(&mut tx, &binary_insert(streamed, JUMBO_ID, JUMBO))?;
        for oid in 2..=25 {
            w.accept(&mut tx, &table_insert(streamed, oid, oid as i32, WIDTH))?;
        }
        let mut update = UNCHANGED.to_vec();
        if streamed {
            update.splice(1..1, 1u32.to_be_bytes());
        }
        w.accept(&mut tx, &update)?;
        // Model other retained state now that the jumbo frame no longer
        // pins scratch. Only the cold GET should force sibling eviction.
        let pressure = Credits::reserve(384 << 20)?;
        commit_xid(&mut w, &mut tx, streamed)?;
        drop(pressure);
        assert!(w.peak_overlay_bytes >= 186 << 20);
        assert!(w.overlay_bytes < 186 << 20);
        assert_eq!(w.acked_lsn(), 11);
        assert!(w.sequencer.sent(20).is_err());
        w.flush()?;
        w.sequencer.sent(20)?;
        assert!(!w.poisoned);
        assert_eq!(cp.root().checkpointed_lsn, 20);
        assert_eq!(w.sequencer.feedback_lsn, 20);
        assert_eq!(w.tables.len(), 25);
        for (i, t) in w.tables.iter().enumerate() {
            assert_eq!(t.coordinator.acknowledged(), 20);
            let rows = t.coordinator.live()?;
            if i == 0 {
                assert_eq!(rows.len(), DENSE_TARGETS as usize + 1);
                for (n, row) in (0..DENSE_TARGETS).zip(rows.values()) {
                    verify_binary(
                        row,
                        1 + n as i32 * PER_FILE,
                        if n == 0 { TOAST_WIDTH } else { 0 },
                    );
                }
                verify_binary(rows.values().next_back().unwrap(), JUMBO_ID, JUMBO);
            } else {
                assert_eq!(rows.len(), 1);
                verify_binary(rows.values().next().unwrap(), i as i32 + 1, WIDTH);
            }
        }
        eprintln!(
            "streamed={streamed}, wire=1 GiB, shared Puffin bytes={size}, mask bytes={masks}, targets={DENSE_TARGETS}, threshold=8 MiB, jumbo=62 MiB, siblings=24 x 7.75 MiB, cold TOAST verified, checkpoint and feedback=20"
        );
        Ok(())
    }

    #[test]
    fn regular_mixed_siblings() -> Result<()> {
        mixed_siblings(false)
    }

    #[test]
    fn streamed_mixed_siblings() -> Result<()> {
        mixed_siblings(true)
    }

    fn sibling_writer(dir: &Path) -> Result<ReplicationLoop> {
        let cp = checkpoint(dir)?;
        let mut tables = Vec::new();
        for id in 1..=25 {
            let mut relation = payload_relation(17);
            relation.id = id;
            relation.name = format!("items{id}");
            let mut binding = items_binding();
            binding.source_relation_incarnation.table_oid = id;
            binding.destination_catalog_id = relation.name.clone();
            let destination = dir.join(&relation.name);
            let mut c = Coordinator::open_managed(
                Arc::new(LocalFsCatalog::new(&destination)?),
                Arc::new(postberg_index::LsmPkIndex::open(destination.join("index"))?),
                Some(relation),
                "slot",
                3,
                cp.clone(),
                binding,
            )?;
            c.flush(10, Crash::None)?;
            tables.push(c);
        }
        cp.checkpoint_only(10, tables.iter().map(|c| (c.binding_id(), 1)).collect())?;
        Ok(ReplicationLoop::new(
            tables,
            &Config {
                spool_dir: Some(dir.join("spool")),
                compaction_file_threshold: Some(0),
                ..Default::default()
            },
        )?)
    }

    fn mixed_siblings(streamed: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        const WIDTH: u32 = 31 << 18;
        let _source = mixed_source(25)?;
        let dir = tempfile::tempdir()?;
        let mut w = sibling_writer(dir.path())?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, streamed)?;
        for id in 0..MIXED_ROWS {
            w.accept(
                &mut tx,
                &binary_insert(streamed, id, if id == MIXED_ROWS - 1 { JUMBO } else { 0 }),
            )?;
        }
        for oid in 2u32..=25 {
            w.accept(&mut tx, &table_insert(streamed, oid, oid as i32, WIDTH))?;
        }
        commit_xid(&mut w, &mut tx, streamed)?;
        assert!(w.overlay_bytes >= 186 << 20);
        assert_eq!(w.acked_lsn(), 10);
        w.flush()?;
        w.sequencer.sent(20)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        for (i, t) in w.tables.iter().enumerate() {
            assert_eq!(t.coordinator.acknowledged(), 20);
            let rows = t.coordinator.live()?;
            if i == 0 {
                assert_eq!(rows.len(), MIXED_ROWS as usize);
                for (id, row) in (0..MIXED_ROWS).zip(rows.values()) {
                    verify_binary(row, id, if id == MIXED_ROWS - 1 { JUMBO } else { 0 });
                }
            } else {
                assert_eq!(rows.len(), 1);
                verify_binary(rows.values().next().unwrap(), i as i32 + 1, WIDTH);
            }
        }
        eprintln!(
            "streamed={streamed}, wire=1 GiB, rows=300000, jumbo=62 MiB, siblings=24 x 7.75 MiB, checkpoint and feedback=20, no restart"
        );
        Ok(())
    }

    #[test]
    fn regular_high_cardinality_siblings() -> Result<()> {
        high_cardinality_siblings(false)
    }

    #[test]
    fn streamed_high_cardinality_siblings() -> Result<()> {
        high_cardinality_siblings(true)
    }

    fn high_cardinality_siblings(streamed: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(25)?;
        let dir = tempfile::tempdir()?;
        let mut w = sibling_writer(dir.path())?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        // Queue the jumbo table last. Its admission must survive all
        // earlier completions while the global checkpoint is still pinned.
        // Run the 7.5M-key full scale in release/gate runs so debug CI stays fast.
        let rows = if !cfg!(debug_assertions) || std::env::var_os("POSTBERG_2G_GATE").is_some() {
            MIXED_ROWS
        } else {
            2_000
        };
        begin_xid(&mut w, &mut tx, streamed)?;
        for oid in 1..=25 {
            for id in 0..rows {
                let width = if oid == 25 && id == 0 { JUMBO } else { 0 };
                w.accept(&mut tx, &table_insert(streamed, oid, id, width))?;
            }
        }
        commit_xid(&mut w, &mut tx, streamed)?;
        w.dispatch()?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 10);
        assert!(w.sequencer.sent(20).is_err());
        w.finish()?;
        w.sequencer.sent(20)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 20);
        assert_eq!(w.tables.len(), 25);
        for t in &w.tables {
            let c = &t.coordinator;
            assert_eq!(c.acknowledged(), 20);
            assert_eq!(c.published_batch_id(), 2);
            let live = c.live()?;
            assert_eq!(live.len(), rows as usize);
            for (id, row) in (0..rows).zip(live.values()) {
                verify_binary(
                    row,
                    id,
                    if c.relation().id == 25 && id == 0 {
                        JUMBO
                    } else {
                        0
                    },
                );
            }
        }
        eprintln!(
            "streamed={streamed}, wire=1 GiB, tables=25, keys each={rows}, last jumbo=62 MiB, checkpoint and feedback=20, no restart"
        );
        Ok(())
    }

    #[test]
    fn mixed_replay_overlap() -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(1)?;
        let dir = tempfile::tempdir()?;
        let mut w = binary_writer(dir.path(), 0, None)?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, false)?;
        for id in 0..MIXED_ROWS {
            w.accept(
                &mut tx,
                &binary_insert(false, id, if id == 0 { JUMBO } else { 0 }),
            )?;
        }
        commit_xid(&mut w, &mut tx, false)?;
        let (report, sized) = std::sync::mpsc::channel();
        let (resume, gate) = std::sync::mpsc::channel();
        let timeout = Duration::from_secs(120);
        w.admission_gate = Some(Box::new(move |peak| {
            report
                .send(peak)
                .map_err(|e| exn::Exn::new(e).raise(EngineError::new("report send")))?;
            gate.recv_timeout(timeout)
                .map_err(|e| exn::Exn::new(e).raise(EngineError::new("gate timeout")))?;
            Ok(())
        }));
        w.dispatch()?;
        let peak = sized.recv_timeout(timeout)?;
        let _pressure = Credits::reserve(24 << 20)?;
        assert!(Credits::available() >= peak);
        begin_xid(&mut w, &mut tx, false)?;
        w.replay_gate = Some(Box::new(move |bytes| {
            assert!(bytes >= 186 << 20 && Credits::available() < peak);
            resume.send(()).map_err(failure)?;
            let start = Instant::now();
            while Credits::waiting_workers() == 0 {
                ensure!(
                    start.elapsed() < timeout,
                    CliError::new("publication did not wait for frame")
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        }));
        w.accept(&mut tx, &binary_insert(false, MIXED_ROWS, JUMBO))?;
        assert!(w.replay_gate.is_none());
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 10);
        commit_at(&mut w, &mut tx, false, 30)?;
        w.flush()?;
        w.sequencer.sent(30)?;
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 30);
        let rows = w.tables[0].coordinator.live()?;
        assert_eq!(rows.len(), MIXED_ROWS as usize + 1);
        for (id, row) in (0..=MIXED_ROWS).zip(rows.values()) {
            verify_binary(
                row,
                id,
                if id == 0 || id == MIXED_ROWS {
                    JUMBO
                } else {
                    0
                },
            );
        }
        eprintln!(
            "wire=1 GiB, peak={peak}, worker waited for 62 MiB frame, rows=300001, checkpoint and feedback=30"
        );
        Ok(())
    }

    #[test]
    fn regular_single_xid_cancellations() -> Result<()> {
        single_xid_cancellations(false)
    }

    #[test]
    fn streamed_single_xid_cancellations() -> Result<()> {
        single_xid_cancellations(true)
    }

    fn single_xid_cancellations(streamed: bool) -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        let dir = tempfile::tempdir()?;
        let config = Config {
            spool_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        let snapshot = c.state().id;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let mut writer = ReplicationLoop::new(vec![c], &config)?;
        let mut tx = Transactions::new(dir.path().into(), FIXTURE_THRESHOLD);
        begin_xid(&mut writer, &mut tx, streamed)?;
        for (op, kind) in [(b'I', b'N'), (b'D', b'K')] {
            let mut frame = vec![op];
            if streamed {
                frame.extend(1u32.to_be_bytes());
            }
            frame.extend(1u32.to_be_bytes());
            frame.extend([kind, 0, 1, b'b', 0, 0, 0, 4]);
            let prefix = frame.len();
            for id in 1..=65536i32 {
                frame.truncate(prefix);
                frame.extend(id.to_be_bytes());
                writer.accept(&mut tx, &frame)?;
            }
        }
        commit_xid(&mut writer, &mut tx, streamed)?;
        let [proof] = writer.tables[0].coordinator.cancellations() else {
            panic!("expected one aggregate proof");
        };
        assert_eq!(proof.cancelled_count, 65536);
        assert_eq!(proof.contributing_commit_seqs, [1]);
        assert_eq!((proof.min_lsn, proof.max_lsn), (20, 20));
        assert!(proof.charge() < 1024);
        eprintln!(
            "streamed={streamed}, cancelled={}, proof charge={} bytes",
            proof.cancelled_count,
            proof.charge()
        );
        writer.dispatch()?;
        assert!(writer.inflight.as_ref().unwrap().workers.is_empty());
        assert_eq!(cp.root().checkpointed_lsn, 10);
        assert!(writer.sequencer.sent(20).is_err());
        writer.finish()?;
        writer.sequencer.sent(20)?;
        let hash = cp.table("1:1").unwrap().cancellation_manifest.unwrap();
        drop((writer, cp, tx));

        let cp = checkpoint(dir.path())?;
        assert_eq!(cp.root().checkpointed_lsn, 20);
        assert_eq!(cp.cancellation_through(), 0);
        assert_eq!(cp.table("1:1").unwrap().cancellation_manifest, Some(hash));
        let file = std::fs::read_dir(dir.path().join("root/cancellations"))?
            .find(|e| {
                e.as_ref()
                    .is_ok_and(|f| !f.file_name().as_encoded_bytes().starts_with(b"."))
            })
            .unwrap()?;
        let bytes = std::fs::read(file.path())?;
        assert!(bytes.len() < 1024);
        assert_eq!(postberg_engine::checkpoint::digest(&bytes), hash);
        let page: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(page["proofs"].as_array().unwrap().len(), 1);
        assert_eq!(page["proofs"][0]["cancelled_count"], 65536);
        eprintln!(
            "proof page={} bytes, checkpoint and feedback=20, cold restart verified",
            bytes.len()
        );
        let c = open(dir.path(), 1, "items", &cp)?;
        assert_eq!((c.state().id, c.acknowledged()), (snapshot, 20));
        assert!(c.live()?.is_empty());
        let writer = ReplicationLoop::new(vec![c], &config)?;
        assert_eq!(writer.acked_lsn(), 20);
        Ok(())
    }

    #[test]
    fn idle_markers_reuse_all_checkpoint_shards() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let tables = (1..=50)
            .map(|id| open(dir.path(), id, &format!("items{id}"), &cp))
            .collect::<Result<Vec<_>>>()?;
        let root = cp.checkpoint_only(10, tables.iter().map(|c| (c.binding_id(), 1)).collect())?;
        let mut writer = ReplicationLoop::new(
            tables,
            &Config {
                spool_dir: Some(dir.path().into()),
                ..Default::default()
            },
        )?;
        let objects = || -> Result<BTreeSet<_>> {
            Ok(std::fs::read_dir(dir.path().join("root/tables"))?
                .map(|e| e.map(|e| e.file_name()))
                .collect::<std::io::Result<_>>()?)
        };
        let before = objects()?;
        let hash = root
            .table_manifest_sha256
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let directory: serde_json::Value = serde_json::from_slice(&std::fs::read(
            dir.path().join(format!("root/tables/{hash}.bin")),
        )?)?;
        assert_eq!(directory["Shards"].as_object().unwrap().len(), 16);
        for lsn in 11..=30 {
            idle_marker(&mut writer, lsn)?;
            let next = cp.root();
            assert_eq!(next.checkpoint_version, root.checkpoint_version + lsn - 10);
            assert_eq!(next.idle_covered_through_lsn, lsn);
            assert_eq!(next.table_manifest_sha256, root.table_manifest_sha256);
            assert_eq!(objects()?, before);
        }
        drop((writer, cp));
        let cp = checkpoint(dir.path())?;
        for id in 1..=50 {
            let t = cp.table(&format!("{id}:1")).unwrap();
            assert_eq!((t.covered_through_lsn, t.last_data_lsn), (30, 10));
        }
        Ok(())
    }

    struct DelayedData {
        enabled: std::sync::atomic::AtomicBool,
        inner: Arc<dyn postberg_iceberg::Store>,
        arrivals: std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>,
    }
    impl postberg_iceberg::Store for DelayedData {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn get(&self, path: &str) -> IcebergResult<bytes::Bytes> {
            self.inner.get(path)
        }
        fn get_with_etag(
            &self,
            path: &str,
            limit: usize,
        ) -> IcebergResult<Option<(bytes::Bytes, String)>> {
            self.inner.get_with_etag(path, limit)
        }
        fn put_if_match(&self, p: &str, b: Vec<u8>, tag: &str) -> IcebergResult<String> {
            self.inner.put_if_match(p, b, tag)
        }
        fn put_if_none_match(&self, p: &str, b: Vec<u8>) -> IcebergResult<String> {
            self.inner.put_if_none_match(p, b)
        }
        fn list_prefix(&self, prefix: &str) -> IcebergResult<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
        fn delete(&self, path: &str) -> IcebergResult<()> {
            self.inner.delete(path)
        }
        fn put(&self, path: &str, data: Vec<u8>) -> IcebergResult<()> {
            if path.ends_with(".parquet") && self.enabled.load(std::sync::atomic::Ordering::Relaxed)
            {
                let (resume, wait) = std::sync::mpsc::channel();
                self.arrivals.send(resume).map_err(|e| {
                    exn::Exn::new(e).raise(IcebergError::new("arrival send failed"))
                })?;
                wait.recv_timeout(Duration::from_secs(60)).map_err(|e| {
                    exn::Exn::new(e).raise(IcebergError::new("arrival wait timeout"))
                })?;
            }
            self.inner.put(path, data)
        }
    }
    struct DelayedCatalog(LocalFsCatalog, Arc<DelayedData>);
    impl postberg_iceberg::IcebergCatalog for DelayedCatalog {
        fn store(&self) -> Arc<dyn postberg_iceberg::Store> {
            self.1.clone()
        }
        fn is_exclusive_local(&self) -> bool {
            self.0.is_exclusive_local()
        }
        fn prepare(&self, s: &postberg_iceberg::State) -> IcebergResult<()> {
            self.0.prepare(s)
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            self.0.metadata()
        }
        fn load(&self) -> IcebergResult<Option<postberg_iceberg::State>> {
            self.0.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.0.submit(body)
        }
    }

    #[test]
    fn paused_put_toast_shared_puffin() -> Result<()> {
        use std::sync::atomic::Ordering;

        use postberg_iceberg::IcebergCatalog;

        if isolated_mixed()? {
            return Ok(());
        }
        let _source = mixed_source(2)?;
        let dir = tempfile::tempdir()?;
        let size = seed_shared_puffin(dir.path(), TARGETS, 2)?;
        let cold = cold_items(dir.path(), 11)?;
        let cp = cold.checkpoint().unwrap();
        let (arrivals, uploads) = std::sync::mpsc::channel();
        let cat = LocalFsCatalog::new(dir.path().join("items2"))?;
        let store = Arc::new(DelayedData {
            enabled: true.into(),
            inner: cat.store(),
            arrivals,
        });
        let other = Coordinator::open_managed(
            Arc::new(DelayedCatalog(cat, store.clone())),
            Arc::new(InMemoryPkIndex::default()),
            None,
            "slot",
            3,
            cp.clone(),
            cp.table("2:1").unwrap().binding,
        )?;
        let mut w = ReplicationLoop::new(
            vec![cold, other],
            &Config {
                spool_dir: Some(dir.path().join("spool")),
                compaction_file_threshold: Some(0),
                ..Default::default()
            },
        )?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        begin_xid(&mut w, &mut tx, false)?;
        for id in 0..180_000 {
            w.accept(
                &mut tx,
                &table_insert(false, 2, id, if id == 0 { JUMBO } else { 0 }),
            )?;
        }
        commit_xid(&mut w, &mut tx, false)?;
        w.dispatch()?;
        let timeout = Duration::from_secs(60);
        let resume = uploads.recv_timeout(timeout)?;
        store.enabled.store(false, Ordering::Relaxed);
        assert!(Credits::available() > REPLAY_ALLOWANCE);
        assert_eq!(Credits::waiting_workers(), 0);
        begin_xid(&mut w, &mut tx, false)?;
        w.accept(&mut tx, UNCHANGED)?;
        // Only the cold point read can be waiting. Release the first PUT
        // once the ledger reports the waiter, never on a timing guess.
        let checkpoint = cp.clone();
        let unblock = std::thread::spawn(move || -> Result<()> {
            let start = Instant::now();
            while Credits::waiting_workers() == 0 {
                assert!(start.elapsed() < timeout, "cold read did not wait");
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(checkpoint.root().checkpointed_lsn, 11);
            resume.send(())?;
            Ok(())
        });
        commit_at(&mut w, &mut tx, false, 30)?;
        unblock.join().unwrap()?;
        assert_eq!(w.acked_lsn(), 11);
        assert!(w.sequencer.sent(30).is_err());
        w.flush()?;
        w.sequencer.sent(30)?;
        assert_eq!(cp.root().checkpointed_lsn, 30);
        let rows = w.tables[0].coordinator.live()?;
        assert_eq!(rows.len(), TARGETS as usize);
        verify_binary(rows.values().next().unwrap(), 1, TOAST_WIDTH);
        let other = w.tables[1].coordinator.live()?;
        assert_eq!(other.len(), 180_000);
        for (id, row) in (0..180_000).zip(other.values()) {
            verify_binary(row, id, if id == 0 { JUMBO } else { 0 });
        }
        eprintln!(
            "wire=1 GiB, shared Puffin bytes={size}, cold TOAST waited for paused PUT, keys=180000, jumbo=62 MiB, checkpoint and feedback=30"
        );
        Ok(())
    }

    #[test]
    fn four_jumbo_tables_queue_delayed_uploads() -> Result<()> {
        delayed_uploads(4, 56 << 20, false)
    }

    #[test]
    fn jumbo_uploads_with_active_compactions() -> Result<()> {
        delayed_uploads(2, 62 << 20, true)
    }

    fn delayed_uploads(count: u32, width: usize, pressure: bool) -> Result<()> {
        if isolated_mixed()? {
            return Ok(());
        }
        use postberg_iceberg::IcebergCatalog;
        let _guard = LARGE_ROWS.lock().unwrap();
        let _wire = Credits::reserve(
            postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES as usize
                + postberg_pg::contract_buffer_bytes(4),
        )?;
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let (arrivals, uploads) = std::sync::mpsc::channel();
        let mut tables = vec![];
        for oid in 1..=4 {
            let mut rel = payload_relation(25);
            rel.name = format!("items{oid}");
            rel.id = oid;
            let mut binding = items_binding();
            binding.source_relation_incarnation.table_oid = oid;
            binding.destination_catalog_id = rel.name.clone();
            let cat = LocalFsCatalog::new(dir.path().join(&rel.name))?;
            let store = Arc::new(DelayedData {
                enabled: false.into(),
                inner: cat.store(),
                arrivals: arrivals.clone(),
            });
            let mut c = Coordinator::open_managed(
                Arc::new(DelayedCatalog(cat, store.clone())),
                Arc::new(InMemoryPkIndex::default()),
                Some(rel),
                "slot",
                3,
                cp.clone(),
                binding,
            )?;
            if pressure && oid > 2 {
                for id in 1..=2 {
                    c.insert(vec![PgValue::I32(id), PgValue::Text("small".into())])?;
                    c.flush(8 + id as u64, Crash::None)?;
                }
            } else {
                c.flush(10, Crash::None)?;
            }
            store
                .enabled
                .store(true, std::sync::atomic::Ordering::Relaxed);
            tables.push(c);
        }
        cp.checkpoint_only(
            10,
            tables
                .iter()
                .map(|c| (c.binding_id(), c.published_batch_id()))
                .collect(),
        )?;
        let mut w = ReplicationLoop::new(
            tables,
            &Config {
                compaction_file_threshold: Some(2),
                spool_dir: Some(dir.path().join("spool")),
                ..Default::default()
            },
        )?;
        let timeout = Duration::from_secs(60);
        // Keep the M2-A pressure boundary after reducing each compactor
        // from 256 to 64 MiB. The same second PUT must still wait.
        let mut background = if pressure {
            Some(Credits::reserve(384 << 20)?)
        } else {
            None
        };
        let mut compactions = vec![];
        if pressure {
            idle_marker(&mut w, 11)?;
            for table in &w.tables[2..] {
                assert!(table.worker.is_some());
                compactions.push(uploads.recv_timeout(timeout)?);
            }
        }
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        w.accept(&mut tx, &begin())?;
        for oid in 1..=count {
            let mut frame = vec![b'I'];
            frame.extend(oid.to_be_bytes());
            frame.extend(b"N\0\x02b\0\0\0\x04");
            frame.extend(oid.to_be_bytes());
            frame.push(b't');
            frame.extend((width as u32).to_be_bytes());
            frame.resize(frame.len() + width, b'x');
            w.accept(&mut tx, &frame)?;
        }
        w.accept(&mut tx, &commit(20))?;
        w.admit_with_workers(false, count as usize)?;
        assert_eq!(w.inflight.as_ref().unwrap().workers.len(), count as usize);
        for _ in 0..count / 2 {
            let first = uploads.recv_timeout(timeout)?;
            if pressure {
                // Hold the first jumbo PUT. Only releasing the compaction
                // scratch can admit the second. No sequencer poll or join.
                assert!(matches!(
                    uploads.recv_timeout(Duration::from_millis(200)),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ));
                drop(background.take());
                for resume in compactions.drain(..) {
                    resume.send(())?;
                }
            }
            let second = uploads.recv_timeout(timeout)?;
            assert_eq!(cp.root().checkpointed_lsn, if pressure { 11 } else { 10 });
            assert!(w.sequencer.sent(20).is_err());
            assert!(uploads.try_recv().is_err());
            first.send(())?;
            second.send(())?;
        }
        w.finish()?;
        w.sequencer.sent(20)?;
        assert_eq!(cp.root().checkpointed_lsn, 20);
        if pressure {
            for table in &mut w.tables[2..] {
                let start = Instant::now();
                while table.poll()? {
                    assert!(start.elapsed() < timeout, "compaction timeout");
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!(table.coordinator.state().files.len(), 1);
                assert_eq!(table.coordinator.live()?.len(), 2);
                assert_eq!(table.coordinator.published_batch_id(), 3);
            }
            eprintln!(
                "compactions=2 x 64 MiB, jumbo=2 x 62 MiB, all four PUTs completed, checkpoint and feedback=20"
            );
        }
        for oid in 1..=count as i32 {
            let cat = LocalFsCatalog::new(dir.path().join(format!("items{oid}")))?;
            let meta = cat.metadata()?;
            assert_eq!(meta["snapshots"].as_array().unwrap().len(), 2);
            let mut ids = vec![];
            physical(&cat, &meta["snapshots"][1], |id, payload| {
                ids.push(id);
                let value = payload.unwrap();
                assert_eq!(value.len(), width);
                assert!(value.bytes().all(|b| b == b'x'));
            })?;
            assert_eq!(ids, [oid]);
        }
        #[cfg(target_os = "linux")]
        eprintln!(
            "tables={count}, payload={} MiB each, delayed PUTs=4, checkpoint and feedback=20, peak RSS={} KiB",
            width >> 20,
            peak_rss_kib()?
        );
        Ok(())
    }

    #[test]
    fn regular_multi_table_spill_gate() -> Result<()> {
        multi_table_spill_gate(false, 64)
    }
    #[test]
    fn streamed_multi_table_spill_gate() -> Result<()> {
        multi_table_spill_gate(true, 64)
    }
    #[test]
    fn regular_aggregate_spill_gate() -> Result<()> {
        multi_table_spill_gate(false, 256)
    }
    #[test]
    fn streamed_aggregate_spill_gate() -> Result<()> {
        multi_table_spill_gate(true, 256)
    }
    fn multi_table_spill_gate(streamed: bool, tables: u32) -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        let huge = std::env::var_os("POSTBERG_2G_GATE").is_some();
        if huge {
            postberg_engine::set_process_credit_bytes(2 << 30)?;
        }
        let (count, rows, width) = if huge {
            (tables, 16384i32 / tables as i32, 128usize << 10)
        } else {
            (3, 8, 1024)
        };
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let _wire =
            postberg_engine::Credits::reserve(postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES as usize)?;
        let mut tables = Vec::new();
        for oid in 1..=count {
            let name = format!("items{oid}");
            let mut rel = payload_relation(25);
            rel.id = oid;
            rel.name = name.clone();
            let mut binding = items_binding();
            binding.source_relation_incarnation.table_oid = oid;
            binding.destination_catalog_id = name.clone();
            let mut c = Coordinator::open_managed(
                Arc::new(LocalFsCatalog::new(dir.path().join(&name))?),
                Arc::new(postberg_index::LsmPkIndex::open(
                    dir.path().join(&name).join("index"),
                )?),
                Some(rel),
                "slot",
                3,
                cp.clone(),
                binding,
            )?;
            c.flush(10, Crash::None)?;
            tables.push(c);
        }
        cp.checkpoint_only(10, tables.iter().map(|c| (c.binding_id(), 1)).collect())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            tx_spool_threshold_bytes: Some(if huge { FIXTURE_THRESHOLD } else { 4096 }),
            compaction_file_threshold: Some(0),
            ..Default::default()
        };
        let mut writer = ReplicationLoop::new(tables, &config)?;
        let mut tx = Transactions::new(writer.spool_dir.clone(), writer.threshold);
        begin_xid(&mut writer, &mut tx, streamed)?;
        // Identical PKs in all partitions, globally distinct payloads.
        for id in 0..rows {
            for oid in 1..=count {
                let mut frame = vec![b'I'];
                if streamed {
                    frame.extend(1u32.to_be_bytes());
                }
                frame.extend(oid.to_be_bytes());
                frame.extend(b"N\0\x02b\0\0\0\x04");
                frame.extend(id.to_be_bytes());
                frame.push(b't');
                frame.extend((width as u32).to_be_bytes());
                let start = frame.len();
                frame.extend(format!("{oid}/{id}/").as_bytes());
                frame.resize(start + width, b'x');
                writer.accept(&mut tx, &frame)?;
            }
        }
        commit_xid(&mut writer, &mut tx, streamed)?;
        assert_eq!(writer.sequencer.commit_seq, 1);
        assert_eq!(std::fs::read_dir(&writer.spool_dir)?.count(), 1);
        let (release, gate) = std::sync::mpsc::channel();
        writer.upload_gate = Some(gate);
        writer.dispatch()?;
        assert_eq!(
            writer.inflight.as_ref().unwrap().workers.len(),
            (count as usize).min(postberg_iceberg::effective_cpus().clamp(1, 64))
        );
        assert_eq!(cp.root().checkpointed_lsn, 10);
        assert_eq!(writer.sequencer.candidate(20)?, 10);
        assert!(writer.sequencer.sent(20).is_err());
        release.send(())?;
        writer.finish()?;
        writer.sequencer.sent(20)?;
        assert_eq!(cp.root().checkpointed_lsn, 20);
        assert_eq!(std::fs::read_dir(&writer.spool_dir)?.count(), 0);
        for oid in 1..=count {
            let t = cp.table(&format!("{oid}:1")).unwrap();
            assert_eq!((t.last_published_batch_id, t.last_data_lsn), (2, 20));
            let cat = LocalFsCatalog::new(dir.path().join(format!("items{oid}")))?;
            let meta = cat.metadata()?;
            let snaps = meta["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 2);
            let mut seen = BTreeSet::new();
            physical(&cat, &snaps[1], |id, payload| {
                assert!(seen.insert(id));
                let value = payload.unwrap();
                assert_eq!(value.len(), width);
                let rest = value.strip_prefix(&format!("{oid}/{id}/")).unwrap();
                assert!(rest.bytes().all(|b| b == b'x'));
            })?;
            assert_eq!(seen, (0..rows).collect());
        }
        if huge {
            let peak = peak_rss_kib()?;
            assert!(writer.peak_overlay_bytes <= postberg_engine::memory_budget().overlay);
            eprintln!(
                "peak mutable overlay={} bytes, physical rows={}",
                writer.peak_overlay_bytes,
                count * rows as u32
            );
            eprintln!(
                "streamed={streamed}, tables={count}, rows={rows}, bytes={}, peak RSS={peak} KiB",
                count as usize * rows as usize * width
            );
            assert!(peak * 1024 < 2 << 30);
            if count == 256 {
                assert!(peak * 1024 < 1536 << 20);
            }
        }
        Ok(())
    }

    fn peak_rss_kib() -> Result<usize> {
        let status = std::fs::read_to_string("/proc/self/status")?;
        Ok(status
            .lines()
            .find(|line| line.starts_with("VmHWM:"))
            .ok_or_raise(|| CliError::new("missing peak RSS"))?
            .split_whitespace()
            .nth(1)
            .ok_or_raise(|| CliError::new("missing VmHWM"))?
            .parse()?)
    }

    #[test]
    fn regular_wire_spool_distinct_key_gate() -> Result<()> {
        wire_spool_distinct_key_gate(false)
    }
    #[test]
    fn streamed_wire_spool_distinct_key_gate() -> Result<()> {
        wire_spool_distinct_key_gate(true)
    }
    fn wire_spool_distinct_key_gate(streamed: bool) -> Result<()> {
        let huge = std::env::var_os("POSTBERG_2G_GATE").is_some();
        if huge {
            postberg_engine::set_process_credit_bytes(2 << 30)?;
        }
        let rows = if huge { 16384i32 } else { 24 };
        let width = if huge { 128 << 10 } else { 1024 };
        {
            let dir = tempfile::tempdir()?;
            let cp = checkpoint(dir.path())?;
            let cat = Arc::new(LocalFsCatalog::new(dir.path().join("items"))?);
            let binding = items_binding();
            let rel = payload_relation(25);
            let idx = Arc::new(postberg_index::LsmPkIndex::open(dir.path().join("index"))?);
            let mut c = Coordinator::open_managed(
                cat.clone(),
                idx,
                Some(rel.clone()),
                "slot",
                3,
                cp.clone(),
                binding,
            )?;
            c.flush(10, Crash::None)?;
            cp.checkpoint_only(10, [(c.binding_id(), c.published_batch_id())].into())?;
            let config = Config {
                spool_dir: Some(dir.path().into()),
                tx_spool_threshold_bytes: Some(if huge { 4 << 20 } else { 4096 }),
                ..Default::default()
            };
            let mut writer = ReplicationLoop::new(vec![c], &config)?;
            let first = if streamed {
                vec![b'S', 0, 0, 0, 1, 1]
            } else {
                begin().to_vec()
            };
            let data = |op: u8, xid: u32, id: i32| {
                let mut f = vec![op];
                if streamed {
                    f.extend(xid.to_be_bytes());
                }
                f.extend(1u32.to_be_bytes());
                f.extend([if op == b'D' { b'K' } else { b'N' }, 0, 2, b'b', 0, 0, 0, 4]);
                f.extend(id.to_be_bytes());
                if op == b'D' {
                    f.push(b'n')
                } else {
                    f.push(b't');
                    f.extend((width as u32).to_be_bytes());
                    f.resize(f.len() + width, b'a' + id.rem_euclid(26) as u8);
                }
                f
            };
            let last = if streamed {
                let mut commit = vec![0; 30];
                commit[0] = b'c';
                commit[4] = 1;
                commit[21] = 20;
                vec![
                    data(b'I', 2, -2),
                    b"E".to_vec(),
                    vec![b'A', 0, 0, 0, 1, 0, 0, 0, 2],
                    commit,
                ]
            } else {
                vec![commit(20).to_vec()]
            };
            // Generate one frame at a time through the production watchdog.
            // Pause after BEGIN to get a marker in flight, then deliver more
            // than 100 seconds of transaction frames before its ordered echo.
            let mut frames = [first, data(b'I', 1, -1)]
                .into_iter()
                .chain((0..rows / 2).map(|id| data(b'I', 1, id)))
                .chain([data(b'U', 1, -1)])
                .chain((rows / 2..rows).map(|id| data(b'I', 1, id)))
                .chain([data(b'D', 1, -1)])
                .chain(last)
                .chain([b"M\0\0\0\0\0\0\0\0\x15postberg.idle\0\0\0\0\x01\x01".to_vec()])
                .enumerate();
            let (release, gate) = std::sync::mpsc::channel();
            writer.upload_gate = Some(gate);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()?;
            let _runtime = rt.enter();
            let start = tokio::time::Instant::now();
            let mut markers = 0;
            let end = writer
                .stream_with(
                    &rt,
                    Arc::default(),
                    async || {
                        let (i, frame) = frames.next().ok_or_raise(|| CliError::new("test EOF"))?;
                        if i != 0 {
                            let ms = if i == 1 {
                                500
                            } else if huge {
                                7
                            } else {
                                4200
                            };
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                        Ok(Some(frame))
                    },
                    || {
                        markers += 1;
                        Ok((21, vec![1]))
                    },
                    |lsn| {
                        assert_eq!(lsn, 10);
                        Ok(())
                    },
                )
                .unwrap_err();
            assert_eq!(end.to_string(), "test EOF");
            assert_eq!(markers, 1);
            assert!(start.elapsed() > Duration::from_secs(100));
            assert_eq!(writer.inflight.as_ref().unwrap().end, 21);
            assert_eq!(cp.root().checkpointed_lsn, 10);
            let c = &mut writer.tables[0].coordinator;
            c.begin_commit(3, 30);
            c.insert(vec![PgValue::I32(rows), PgValue::Text("successor".into())])?;
            let later = c.freeze(30)?.execute(Crash::None)?;
            assert_eq!(cat.metadata()?["snapshots"].as_array().unwrap().len(), 1);
            release.send(())?;
            writer.finish()?;
            assert_eq!(writer.acked_lsn(), 21);
            writer.tables[0]
                .coordinator
                .publish_uploaded(later, Crash::None)?;
            let meta = cat.metadata()?;
            let snaps = meta["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 3);
            assert_eq!(snaps[2]["parent-snapshot-id"], snaps[1]["snapshot-id"]);
            for (index, snap) in snaps.iter().enumerate().skip(1) {
                let mut next = 0;
                physical(&cat, snap, |id, payload| {
                    assert_eq!(id, next);
                    let value = payload.unwrap();
                    if id == rows {
                        assert_eq!(value, "successor");
                    } else {
                        assert_eq!(value.len(), width);
                        assert!(value.bytes().all(|v| v == b'a' + (next % 26) as u8));
                    }
                    next += 1;
                })?;
                assert_eq!(next, rows + (index - 1) as i32);
            }
            if huge {
                let peak = peak_rss_kib()?;
                eprintln!(
                    "watchdog elapsed={:?}, streamed={streamed}, distinct={rows}, bytes={}, peak RSS={peak} KiB",
                    start.elapsed(),
                    rows as usize * width
                );
                assert!(peak < 1024 * 1024, "peak RSS exceeded 1 GiB");
            }
        }
        Ok(())
    }
    #[test]
    fn lost_idle_cut_then_truncate_preserves_pre_reset_proof() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let restart = || -> Result<ReplicationLoop> {
            let cp = checkpoint(dir.path())?;
            let tables = vec![
                open(dir.path(), 1, "items", &cp)?,
                open(dir.path(), 2, "orders", &cp)?,
            ];
            if cp.root().checkpointed_lsn == 0 {
                cp.checkpoint_only(10, [("1:1".into(), 1), ("2:1".into(), 1)].into())?;
            }
            Ok(ReplicationLoop::new(
                tables,
                &Config {
                    spool_dir: Some(dir.path().into()),
                    ..Default::default()
                },
            )?)
        };
        let replay = |w: &mut ReplicationLoop, tx: &mut Transactions| -> Result<()> {
            for frame in [
                &begin()[..],
                INSERT,
                SECOND,
                &commit(100),
                &begin(),
                b"I\0\0\0\x01N\0\x01t\0\0\0\x012",
                &commit(110),
                &begin(),
                DELETE,
                b"D\0\0\0\x02K\0\x01t\0\0\0\x012",
                &commit(120),
            ] {
                w.accept(tx, frame)?;
            }
            Ok(())
        };
        let marker = b"M\0\0\0\0\0\0\0\0\x96postberg.idle\0\0\0\0\x01\x02";
        {
            let mut w = restart()?;
            let mut tx = Transactions::default();
            replay(&mut w, &mut tx)?;
            tx.idle = Some((150, vec![2]));
            w.accept(&mut tx, marker)?;
            w.idle_cut()?;
            // Crash after the table CAS, before finish's global CAS.
            let flight = w.inflight.take().unwrap();
            assert_eq!(flight.workers.len(), 1);
            for (i, installed) in flight.join()? {
                assert_eq!(i, 0);
                w.tables[i].coordinator.install(installed?)?;
            }
            assert_eq!(w.checkpoint.table("1:1").unwrap().cancellation_through, 150);
            assert_eq!(w.checkpoint.root().checkpointed_lsn, 10);
        }
        let mut w = restart()?;
        let mut tx = Transactions::default();
        replay(&mut w, &mut tx)?;
        w.accept(&mut tx, marker)?;
        assert_eq!(w.pending_lsn, 120);
        for frame in [&begin()[..], b"T\0\0\0\x01\0\0\0\0\x02", &commit(160)] {
            w.accept(&mut tx, frame)?;
        }
        assert_eq!(w.acked_lsn(), 10);
        assert_eq!(w.sequencer.certificates.len(), 1);
        w.flush()?;
        assert_eq!(w.acked_lsn(), 160);
        assert_eq!(w.checkpoint.cancellation_through(), 0);
        let b = w.checkpoint.table("2:1").unwrap();
        assert_eq!(b.reset_generation, 1);
        let hash: String = b
            .cancellation_manifest
            .unwrap()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let page: serde_json::Value = serde_json::from_slice(&std::fs::read(
            dir.path().join(format!("root/cancellations/{hash}.bin")),
        )?)?;
        assert_eq!(page["proofs"][0]["generation"][1], 0);
        assert_eq!(page["proofs"][0]["max_lsn"], 120);
        drop(w);
        assert_eq!(restart()?.acked_lsn(), 160);
        assert_eq!(physical_ids(dir.path(), "items")?, [2]);
        assert!(physical_ids(dir.path(), "orders")?.is_empty());
        Ok(())
    }
    #[test]
    fn recovery_aggregates_1024_cancellation_windows() -> Result<()> {
        let _guard = LARGE_ROWS.lock().unwrap();
        const WINDOWS: u64 = 1024;
        let dir = tempfile::tempdir()?;
        let restart = |interval| -> Result<ReplicationLoop> {
            let cp = checkpoint(dir.path())?;
            let tables = (1..=64)
                .map(|id| open(dir.path(), id, &format!("items{id}"), &cp))
                .collect::<Result<Vec<_>>>()?;
            if cp.root().checkpointed_lsn == 0 {
                cp.checkpoint_only(10, tables.iter().map(|c| (c.binding_id(), 1)).collect())?;
            }
            Ok(ReplicationLoop::new(
                tables,
                &Config {
                    spool_dir: Some(dir.path().join("spool")),
                    flush_interval_ms: interval,
                    ..Default::default()
                },
            )?)
        };
        let apply = |w: &mut ReplicationLoop, seq: u64| -> Result<()> {
            let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
            w.accept(&mut tx, &begin())?;
            if seq == 1 {
                w.accept(&mut tx, INSERT)?;
                w.accept(&mut tx, b"I\0\0\0\x01N\0\x01t\0\0\0\x012")?;
            }
            if seq == WINDOWS {
                w.accept(&mut tx, DELETE)?;
            }
            for oid in 2..=64u32 {
                for op in [INSERT, DELETE] {
                    let mut frame = op.to_vec();
                    frame[1..5].copy_from_slice(&oid.to_be_bytes());
                    w.accept(&mut tx, &frame)?;
                }
            }
            Ok(w.accept(&mut tx, &commit(10 + seq))?)
        };
        let mut w = restart(Some(600_000))?;
        for seq in 1..=WINDOWS {
            apply(&mut w, seq)?;
        }
        assert!(!w.remaining().unwrap().is_zero());
        let expected: Vec<_> = w.tables[1..]
            .iter()
            .map(|t| t.coordinator.cancellations()[0].compact())
            .collect::<postberg_engine::Result<_>>()?;
        w.dispatch()?;
        // Join A's actual publication without invoking finish's global CAS.
        let flight = w.inflight.take().unwrap();
        assert_eq!(flight.workers.len(), 1);
        for (i, installed) in flight.join()? {
            assert_eq!(i, 0);
            installed?;
        }
        let boundary = 10 + WINDOWS;
        assert_eq!(w.checkpoint.cancellation_through(), boundary);
        assert_eq!(w.checkpoint.root().checkpointed_lsn, 10);
        drop(w);

        let mut w = restart(None)?;
        let mut peak = 0;
        for seq in 1..=WINDOWS {
            apply(&mut w, seq)?;
            assert_eq!(w.remaining(), Some(Duration::ZERO));
            w.dispatch()?;
            assert!(w.inflight.as_ref().unwrap().workers.is_empty());
            assert_eq!(w.sequencer.certificates.len(), 63);
            peak = peak.max(w.sequencer.certificate_bytes);
            assert!(peak < 64 << 10);
            assert!(w.sequencer.sent(10 + seq).is_err());
            w.finish()?;
            if seq < WINDOWS {
                assert_eq!(w.acked_lsn(), 10);
                assert_eq!(w.checkpoint.root().checkpointed_lsn, 10);
            }
        }
        w.sequencer.sent(boundary)?;
        assert!(w.sequencer.certificates.is_empty());
        assert_eq!(w.sequencer.certificate_bytes, 0);
        drop(w);

        let w = restart(None)?;
        assert_eq!(w.acked_lsn(), boundary);
        assert_eq!(w.checkpoint.cancellation_through(), 0);
        assert_eq!(physical_ids(dir.path(), "items1")?, [2]);
        assert_eq!(w.tables[0].coordinator.published_batch_id(), 2);
        for (table, proof) in w.tables[1..].iter().zip(expected) {
            let c = &table.coordinator;
            assert_eq!(c.published_batch_id(), 1);
            assert_eq!(c.acknowledged(), boundary);
            assert!(c.live()?.is_empty());
            assert_eq!(proof.cancelled_count, WINDOWS);
            assert_eq!(proof.contributing_commit_seqs, [1, WINDOWS]);
            let t = w.checkpoint.table(&c.binding_id()).unwrap();
            let hash = t.cancellation_manifest.unwrap();
            let hex = hash.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let bytes = std::fs::read(dir.path().join(format!("root/cancellations/{hex}.bin")))?;
            assert_eq!(postberg_engine::checkpoint::digest(&bytes), hash);
            let page: serde_json::Value = serde_json::from_slice(&bytes)?;
            assert_eq!(
                page,
                serde_json::json!({"previous": null, "proofs": [proof]})
            );
        }
        eprintln!(
            "windows={WINDOWS}, deferred proofs=63, peak deferred bytes={peak}, checkpoint and feedback={boundary}, cold restart verified"
        );
        Ok(())
    }

    #[test]
    fn partial_table_cancellation_replay_pins_global_frontier() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Config {
            spool_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let restart = || -> Result<ReplicationLoop> {
            let cp = checkpoint(dir.path())?;
            let tables = vec![
                open(dir.path(), 1, "items", &cp)?,
                open(dir.path(), 2, "orders", &cp)?,
            ];
            if cp.root().checkpointed_lsn == 0 {
                cp.checkpoint_only(
                    10,
                    tables
                        .iter()
                        .map(|c| (c.binding_id(), c.published_batch_id()))
                        .collect(),
                )?;
            }
            Ok(ReplicationLoop::new(tables, &config)?)
        };
        let q = b"I\0\0\0\x01N\0\x01t\0\0\0\x012";
        let update = b"U\0\0\0\x01K\0\x01t\0\0\0\x011N\0\x01u";
        let mut tx = Transactions::default();
        let mut writer = restart()?;
        let delete_b = b"D\0\0\0\x02K\0\x01t\0\0\0\x012";
        let insert_b = b"I\0\0\0\x02N\0\x01t\0\0\0\x013";
        let fourth = b"I\0\0\0\x02N\0\x01t\0\0\0\x014";
        let delete_fourth = b"D\0\0\0\x02K\0\x01t\0\0\0\x014";
        let window = [
            (100, INSERT),
            (110, q.as_slice()),
            (120, delete_b.as_slice()),
            (125, update.as_slice()),
            (130, insert_b.as_slice()),
            (140, fourth.as_slice()),
            (150, DELETE),
        ];
        let mut apply = |writer: &mut ReplicationLoop, end, frame: &[u8]| -> Result<()> {
            writer.accept(&mut tx, &begin())?;
            writer.accept(&mut tx, frame)?;
            if end == 100 {
                writer.accept(&mut tx, SECOND)?;
            }
            if end == 150 {
                writer.accept(&mut tx, delete_fourth)?;
            }
            Ok(writer.accept(&mut tx, &commit(end))?)
        };
        for (end, frame) in window {
            apply(&mut writer, end, frame)?;
        }
        // Fail only B's staged data PUT. Both jobs use production dispatch,
        // with A independently installing its mixed-key cancellation.
        let blocked = dir.path().join("orders/data");
        std::fs::write(&blocked, b"not a directory")?;
        writer.dispatch()?;
        assert!(writer.finish().is_err());
        std::fs::remove_file(blocked)?;
        assert_eq!(physical_ids(dir.path(), "items")?, [2]);
        assert!(physical_ids(dir.path(), "orders")?.is_empty());
        assert_eq!(writer.checkpoint.cancellation_through(), 150);
        assert!(
            writer
                .checkpoint
                .checkpoint_only(110, [("1:1".into(), 2), ("2:1".into(), 1)].into())
                .is_err()
        );
        drop(writer);
        for stop in [120, 130, 150] {
            let mut writer = restart()?;
            for (end, frame) in window {
                apply(&mut writer, end, frame)?;
                if end >= 120 && end != 140 {
                    writer.flush()?;
                }
                assert_eq!(writer.acked_lsn(), if end == 150 { 150 } else { 10 });
                if end == 120 && stop != 150 {
                    assert_eq!(writer.sequencer.certificates.len(), 1);
                    assert!(writer.sequencer.sent(120).is_err());
                }
                if end == stop {
                    break;
                }
            }
            if stop == 130 {
                assert_eq!(
                    writer.checkpoint.table("2:1").unwrap().covered_through_lsn,
                    130
                );
                assert_eq!(physical_ids(dir.path(), "orders")?, [3]);
            }
            if stop == 150 {
                assert_eq!(writer.checkpoint.cancellation_through(), 0);
                let digest = writer
                    .checkpoint
                    .table("2:1")
                    .unwrap()
                    .cancellation_manifest
                    .unwrap();
                let hex = digest
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join("");
                let certs: serde_json::Value = serde_json::from_slice(&std::fs::read(
                    dir.path().join(format!("root/cancellations/{hex}.bin")),
                )?)?;
                assert_eq!(certs["proofs"][0]["min_lsn"], 140);
                assert_eq!(certs["proofs"][0]["max_lsn"], 150);
                let previous: [u8; 32] = serde_json::from_value(certs["previous"].clone())?;
                let hex = previous
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join("");
                let prior: serde_json::Value = serde_json::from_slice(&std::fs::read(
                    dir.path().join(format!("root/cancellations/{hex}.bin")),
                )?)?;
                assert_eq!(prior["proofs"][0]["min_lsn"], 100);
                assert_eq!(prior["proofs"][0]["max_lsn"], 120);
            }
        }
        assert_eq!(physical_ids(dir.path(), "items")?, [2]);
        assert_eq!(physical_ids(dir.path(), "orders")?, [3]);
        assert_eq!(restart()?.acked_lsn(), 150);
        Ok(())
    }
    #[test]
    fn sustained_obligations_and_poison_after_replay() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Config {
            spool_dir: Some(dir.path().into()),
            flush_max_events: Some(usize::MAX),
            ..Default::default()
        };
        let cp = checkpoint(dir.path())?;
        let table = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(table.binding_id(), 1)].into())?;
        let mut writer = ReplicationLoop::new(vec![table], &config)?;
        let mut tx = Transactions::default();
        for i in 0..65538 {
            for frame in [
                &begin()[..],
                if i % 2 == 0 { INSERT } else { DELETE },
                &commit(11 + i),
            ] {
                writer.accept(&mut tx, frame)?;
            }
        }
        writer.flush()?;
        assert_eq!(writer.acked_lsn(), 65548);
        assert_eq!(writer.tables[0].coordinator.state().sequence, 1);
        drop(writer);
        let cp = checkpoint(dir.path())?;
        let table = open(dir.path(), 1, "items", &cp)?;
        let mut writer = ReplicationLoop::new(vec![table], &config)?;
        for frame in [&begin()[..], INSERT, &commit(65548)] {
            writer.accept(&mut tx, frame)?;
        }
        assert_eq!(writer.pending_events, 0);
        writer.sequencer.seal(65549, Default::default())?;
        writer.accept(&mut tx, &begin())?;
        writer.accept(&mut tx, INSERT)?;
        assert!(writer.accept(&mut tx, &commit(65549)).is_err());
        assert!(writer.poisoned && writer.tables.is_empty());
        assert_eq!(cp.root().checkpointed_lsn, 65548);
        Ok(())
    }
    #[test]
    fn continuous_stream_aborts_still_advance_verified_idle_feedback() -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()?;
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let mut writer = ReplicationLoop::new(
            vec![c],
            &Config {
                spool_dir: Some(dir.path().into()),
                ..Default::default()
            },
        )?;
        // Each rollback takes 150 ms. Return only the markers actually
        // requested by the loop, between complete streams.
        let mut frames = (1..=12).flat_map(|xid| {
            [
                vec![b'S', 0, 0, 0, xid, 1],
                vec![b'E'],
                vec![b'A', 0, 0, 0, xid, 0, 0, 0, xid],
            ]
        });
        let echo = std::cell::Cell::new(None);
        let mut between = true;
        let mut emitted = 10;
        let mut feedback = vec![];
        let end = writer
            .stream_with(
                &rt,
                Arc::default(),
                async || {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if between && let Some(lsn) = echo.take() {
                        let mut msg = b"M\0\0\0\0\0\0\0\0\0postberg.idle\0\0\0\0\x01\x01".to_vec();
                        msg[9] = lsn;
                        return Ok(Some(msg));
                    }
                    let frame = frames.next().ok_or_raise(|| CliError::new("test EOF"))?;
                    between = frame[0] == b'A';
                    Ok(Some(frame))
                },
                || {
                    emitted += 1;
                    echo.set(Some(emitted));
                    Ok((u64::from(emitted), vec![1]))
                },
                |lsn| {
                    assert_eq!(lsn, cp.root().checkpointed_lsn);
                    if lsn > 10 {
                        feedback.push(lsn);
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(end.to_string(), "test EOF");
        assert_eq!(feedback, [11, 12, 13, 14, 15, 16]);
        assert_eq!(writer.acked_lsn(), 16);
        assert_eq!(writer.tables[0].coordinator.state().sequence, 1);
        Ok(())
    }

    #[test]
    fn buffered_idle_marker_survives_slow_publication_certification() -> Result<()> {
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()?,
        );
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let config = Config {
            spool_dir: Some(dir.path().into()),
            flush_max_events: Some(1),
            ..Default::default()
        };
        let clock = rt.clone();
        let pause = std::sync::Once::new();
        let mut writer = ReplicationLoop::certified(vec![c], &config, move || {
            pause.call_once(|| clock.block_on(tokio::time::advance(Duration::from_secs(70))));
            Ok(())
        })?;
        let (send, buffered) = std::sync::mpsc::channel();
        let mut frames = [begin().to_vec(), INSERT.to_vec(), commit(20).to_vec()].into_iter();
        let err = writer
            .stream_with(
                &rt,
                Arc::default(),
                async || {
                    if let Some(frame) = frames.next() {
                        if frame[0] == b'B' {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                        return Ok(Some(frame));
                    }
                    Ok(Some(
                        buffered
                            .try_recv()
                            .map_err(|_| exn::Exn::new(CliError::new("test EOF")))?,
                    ))
                },
                || {
                    // PostgreSQL has queued the echo behind COMMIT before the
                    // immediate flush suspends receive polling.
                    send.send(b"M\0\0\0\0\0\0\0\0\x15postberg.idle\0\0\0\0\x01\x01".to_vec())
                        .map_err(failure)?;
                    Ok((21, vec![1]))
                },
                |_| Ok(()),
            )
            .unwrap_err();
        assert_eq!(err.to_string(), "test EOF");
        writer.finish()?;
        assert_eq!(writer.acked_lsn(), 21);
        Ok(())
    }

    #[test]
    fn partial_xlogdata_refreshes_watchdog_only_while_receiving() -> Result<()> {
        use tokio::io::AsyncWriteExt;
        use tokio::io::DuplexStream;
        async fn header(socket: &mut DuplexStream, size: usize) -> Result<()> {
            socket.write_u8(b'd').await?;
            socket.write_u32((29 + size).try_into()?).await?;
            socket.write_u8(b'w').await?;
            socket.write_all(&[0; 24]).await?;
            Ok(())
        }
        for stall in [false, true] {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()?;
            let _runtime = rt.enter();
            let dir = tempfile::tempdir()?;
            let cp = checkpoint(dir.path())?;
            let c = open(dir.path(), 1, "items", &cp)?;
            cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
            let mut writer = ReplicationLoop::new(
                vec![c],
                &Config {
                    spool_dir: Some(dir.path().into()),
                    ..Default::default()
                },
            )?;
            let (socket, mut server) = tokio::io::duplex(64 << 10);
            let mut reader =
                postberg_pg::PayloadReader::new(socket, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)?;
            let sender = rt.spawn(async move {
                header(&mut server, begin().len()).await?;
                server.write_all(&begin()).await?;
                let prefix = b"M\x01\0\0\0\0\0\0\0\0test\0";
                header(&mut server, prefix.len() + 4 + (32 << 20)).await?;
                server.write_all(prefix).await?;
                server.write_u32(32 << 20).await?;
                let chunk = vec![0; 512 << 10];
                for i in 0..64 {
                    if stall && i == 3 {
                        tokio::time::sleep(Duration::from_secs(70)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(1250)).await;
                    server.write_all(&chunk).await?;
                }
                let echo = b"M\0\0\0\0\0\0\0\0\x15postberg.idle\0\0\0\0\x01\x01";
                for payload in [&commit(20)[..], echo] {
                    header(&mut server, payload.len()).await?;
                    server.write_all(payload).await?;
                }
                Ok::<_, exn::Exn>(())
            });
            let start = tokio::time::Instant::now();
            let mut markers = 0;
            let err = writer
                .stream_with(
                    &rt,
                    reader.progress(),
                    async || reader.next_payload().await.map_err(from_exn),
                    || {
                        markers += 1;
                        Ok((21, vec![1]))
                    },
                    |_| Ok(()),
                )
                .unwrap_err();
            assert_eq!(markers, 1);
            if stall {
                assert!(
                    err.to_string().contains("idle marker delivery timed out"),
                    "{err}"
                );
                assert!((63..65).contains(&start.elapsed().as_secs()));
                assert_eq!(writer.acked_lsn(), 10);
                sender.abort();
            } else {
                rt.block_on(sender)??;
                assert!(
                    find_error::<std::io::Error>(&err)
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof),
                    "{err:?}"
                );
                assert!(start.elapsed() >= Duration::from_secs(80));
                writer.finish()?;
                assert_eq!(writer.acked_lsn(), 21);
            }
        }
        Ok(())
    }

    #[test]
    fn stream_watchdog_times_out_despite_keepalive_and_foreign_message() -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()?;
        let _runtime = rt.enter();
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let mut writer = ReplicationLoop::new(
            vec![c],
            &Config {
                spool_dir: Some(dir.path().into()),
                ..Default::default()
            },
        )?;
        let start = tokio::time::Instant::now();
        let mut reads = 0;
        let err = writer
            .stream_with(
                &rt,
                Arc::default(),
                async || {
                    reads += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    match reads {
                        1 => Ok(Some(begin().to_vec())),
                        2 => Ok(None),
                        3 => Ok(Some(
                            b"M\0\0\0\0\0\0\0\0\x32foreign\0\0\0\0\x01\x01".to_vec(),
                        )),
                        _ => std::future::pending().await,
                    }
                },
                || Ok((50, vec![1])),
                |_| Ok(()),
            )
            .unwrap_err();
        assert!(err.to_string().contains("idle marker delivery timed out"));
        // The last transaction frame arrived at one second.
        assert_eq!(start.elapsed().as_secs(), 61);
        assert_eq!(writer.acked_lsn(), 10);
        Ok(())
    }
    #[test]
    fn verified_idle_message_uses_ordered_checkpoint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let c = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(10, [(c.binding_id(), 1)].into())?;
        let mut writer = ReplicationLoop::new(
            vec![c],
            &Config {
                spool_dir: Some(dir.path().into()),
                ..Default::default()
            },
        )?;
        let mut tx = Transactions::default();
        tx.idle = Some((50, vec![1]));
        let mut msg = b"M\0\0\0\0\0\0\0\0\x32postberg.idle\0\0\0\0\x01\x02".to_vec();
        writer.accept(&mut tx, &msg)?;
        assert_eq!(writer.pending_lsn, 10);
        *msg.last_mut().unwrap() = 1;
        writer.accept(&mut tx, &msg)?;
        assert_eq!(writer.pending_lsn, 50);
        assert_eq!(writer.acked_lsn(), 10);
        writer.flush()?;
        assert_eq!(writer.acked_lsn(), 50);
        assert_eq!(writer.tables[0].coordinator.state().sequence, 1);
        for frame in [&begin()[..], INSERT, &commit(60)] {
            writer.accept(&mut tx, frame)?;
        }
        writer.dispatch()?;
        tx.idle = Some((70, vec![1]));
        msg[9] = 70;
        writer.accept(&mut tx, &msg)?;
        writer.idle_cut()?;
        assert_eq!(writer.acked_lsn(), 50);
        writer.finish()?;
        assert_eq!(writer.acked_lsn(), 70);
        assert_eq!(writer.tables[0].coordinator.state().lsn, 60);
        assert_eq!(physical_ids(dir.path(), "items")?, [1]);
        Ok(())
    }

    #[test]
    fn automatic_no_debt_progress_compaction_is_discarded_without_failing_replication() -> Result<()>
    {
        use postberg_iceberg::DataFile;
        use postberg_iceberg::DeleteFile;
        use postberg_iceberg::FileStats;
        use postberg_iceberg::IcebergCatalog;
        use postberg_iceberg::LocalFsCatalog;
        use postberg_iceberg::Tier;
        use postberg_iceberg::Vectors;
        use postberg_iceberg::position_deletes;
        use postberg_iceberg::sorted_parquet;
        use postberg_index::EncodedPk;
        use postberg_index::InMemoryPkIndex;
        use postberg_pg::Column;
        use postberg_pg::PgValue;
        use postberg_pg::Relation;

        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("items"))?);
        let rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "items".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "id".into(),
                    oid: 25,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "v".into(),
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
        let mut c = Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel.clone()),
            "slot",
            2,
        )?;
        c.insert(vec![
            PgValue::Text("seed".into()),
            PgValue::Text("v".into()),
        ])?;
        c.flush(5, Crash::None)?;

        let mut s = c.state().successor();
        s.lsn = 15;
        let store = cat.store();
        let payload = "x".repeat(12 << 10);
        let rows: Vec<Vec<PgValue>> = (0..1200u32)
            .map(|i| {
                vec![
                    PgValue::Text(format!("k{i:04}")),
                    PgValue::Text(payload.clone()),
                ]
            })
            .collect();
        let batch = rel.batch(&rows)?;
        let keys: Vec<u32> = (0..1200u32).collect();
        let data_bytes = sorted_parquet(&batch, &keys)?;
        let f1_path = format!("{}/data/auto-sparse-single.parquet", store.root());
        let f1_size = data_bytes.len() as u64;
        store.put(&f1_path, data_bytes)?;
        s.files.clear();
        s.stats.clear();
        s.additional_positions.clear();
        let mut deletes = Vec::with_capacity(64);
        for i in 0..64u64 {
            let masks: Vectors = [(f1_path.clone(), [i].into_iter().collect())].into();
            let d_path = format!("{}/data/auto-sparse-{i:02}.parquet", store.root());
            let d_bytes = position_deletes(&masks)?;
            let d = DeleteFile {
                path: d_path.clone(),
                size: d_bytes.len() as u64,
                count: 1,
                offset: 0,
                length: 0,
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
            };
            store.put(&d_path, d_bytes)?;
            deletes.push(d);
        }
        s.files.insert(
            1,
            DataFile {
                path: f1_path.clone(),
                size: f1_size,
                count: 1200,
                first_row: None,
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
                lsn: 10,
                delete: Some(deletes[0].clone()),
            },
        );
        s.additional_positions
            .insert(f1_path, deletes[1..].to_vec());
        s.stats.insert(
            1,
            FileStats {
                tier: Tier::L1,
                deleted: 64,
                dv_count: 64,
                min_pk: EncodedPk::default().utf8("k0000").0,
                max_pk: EncodedPk::default().utf8("k1199").0,
                ..Default::default()
            },
        );
        s.next_file = 1;
        s.allocate(&cat.metadata()?)?;
        cat.commit(c.state().id, &s, "overwrite")?;
        c.recover()?;

        // Keep the flush threshold at 4 MiB so the surviving rows span multiple
        // outputs and the rewrite cannot reduce debt, regardless of host RAM.
        c.configure_compaction(postberg_engine::CompactionLimits {
            memory: 64 << 20,
            ..Default::default()
        })?;
        let base_id = c.state().id;
        let plan = c.plan_class(Some(postberg_engine::Class::B))?;
        let mut table = Table {
            coordinator: c,
            dirty_at: None,
            automatic_base: Some(base_id),
            automatic_class: Some(postberg_engine::Class::B),
            skipped_automatic: std::collections::BTreeSet::new(),
            worker: Some(std::thread::spawn(move || plan.execute())),
            cancel: None,
        };
        while table.poll()? {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(table.coordinator.state().id, base_id);
        assert!(
            table
                .skipped_automatic
                .contains(&(base_id, postberg_engine::Class::B))
        );
        // Subsequent replication flush still succeeds after safe discard.
        table.coordinator.insert(vec![
            PgValue::Text("k9999".into()),
            PgValue::Text("ok".into()),
        ])?;
        table.flush(20)?;
        assert_ne!(table.coordinator.state().id, base_id);
        Ok(())
    }

    #[test]
    fn m2c_red_with_empty_queue_disconnects_and_watchdog_stops_after_repeated_no_progress()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let mut config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            max_no_progress_replays: Some(3),
            ..Config::default()
        };
        let mut w = ReplicationLoop::new(vec![open(dir.path(), 1, "items", &cp)?], &config)?;
        let rt = Runtime::new()?;
        let mut watchdog = ProgressWatchdog::new(w.acked_lsn(), 3);
        let red_sample = Sample {
            rss: (postberg_engine::memory_budget().ceiling as u64) * 95 / 100,
            cgroup: 0,
            disk: postberg_engine::admission::Space {
                bytes: 100 << 30,
                free_bytes: 5 << 30,
                inodes: 1_000_000,
                free_inodes: 500_000,
            },
        };
        let mut wal_monitor = WalMonitor::default();
        // First two disconnects return RED drain disconnect; third without advancing
        // checkpointed_lsn triggers deterministic ExhaustionDiagnostic stop.
        for attempt in 1..=3 {
            let err = w
                .stream_with_controllers(
                    &rt,
                    Arc::default(),
                    async || {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Ok::<Option<Vec<u8>>, exn::Exn<CliError>>(None)
                    },
                    || Ok((100, b"idle".to_vec())),
                    |_| Ok(()),
                    || Ok(red_sample),
                    || {
                        wal_monitor
                            .observe(
                                Instant::now(),
                                postberg_pg::WalSample {
                                    current_lsn: 100,
                                    slot: postberg_pg::SlotObservation {
                                        confirmed: 100,
                                        restart: Some(100),
                                        wal_status: Some("reserved".into()),
                                        invalidation_reason: None,
                                        safe_wal_size: None,
                                    },
                                    xmin: None,
                                    catalog_xmin: None,
                                    oldest_active_seconds: None,
                                    oldest_prepared_seconds: None,
                                    physical_free_bytes: Some(5 << 30),
                                },
                            )
                            .map_err(from_exn)
                    },
                    &mut watchdog,
                )
                .unwrap_err();
            if attempt < 3 {
                assert!(
                    find_error::<RedDrainDisconnect>(&err).is_some(),
                    "attempt {attempt} expected RedDrainDisconnect, got: {err:?}"
                );
            } else {
                let diag = find_error::<postberg_engine::admission::ExhaustionDiagnostic>(&err)
                    .expect("expected ExhaustionDiagnostic on 3rd no-progress replay");
                assert_eq!(diag.reason, "replay without checkpoint progress");
            }
        }
        // Also verify explicit production /tmp spool rejection when allow_tmp_spool = false.
        config.spool_dir = Some(PathBuf::from("/tmp"));
        config.allow_tmp_spool = Some(false);
        assert!(
            ReplicationLoop::new(vec![open(dir.path(), 2, "other", &cp)?], &config).is_err(),
            "production config must reject /tmp spool_dir unless allow_tmp_spool = true"
        );
        Ok(())
    }

    #[test]
    fn m2c_interleaved_streamed_xids_exhaust_spool_quota_with_diagnostic_and_zero_sealed_obligations()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool)?;
        let limits = SpoolLimits {
            max_bytes: 10 * 1024,
            max_xids: 16,
            max_fds: 32,
            reserve_bytes: 1024,
            reserve_inodes: 16,
        };
        let quota = SpoolQuota::new(&spool, limits, true)?;
        let mut tx = Transactions::with_quota(spool, 4096, quota);
        tx.set_wal_headroom(Some(50 << 20));
        // Build a valid streamed Insert frame (~6 KiB payload) for XID 11 and XID 22.
        let make_streamed_insert = |xid: u32, payload_len: usize| {
            let mut f = vec![b'I'];
            f.extend_from_slice(&xid.to_be_bytes());
            f.extend_from_slice(&1u32.to_be_bytes());
            f.push(b'N');
            f.extend_from_slice(&1u16.to_be_bytes());
            f.push(b't');
            f.extend_from_slice(&(payload_len as u32).to_be_bytes());
            f.extend(std::iter::repeat_n(b'x', payload_len));
            f
        };
        // XID 11 spools ~6 KiB (succeeds; 0 sealed obligations).
        assert_eq!(tx.accept(&[b'S', 0, 0, 0, 11, 1], 0, |_| Ok(()))?, None);
        assert_eq!(
            tx.accept(&make_streamed_insert(11, 6 * 1024), 0, |_| Ok(()))?,
            None
        );
        assert_eq!(tx.accept(b"E", 0, |_| Ok(()))?, None);
        // XID 22 starts and tries to spool ~6 KiB (6 + 6 > 10 KiB aggregate spool limit).
        assert_eq!(tx.accept(&[b'S', 0, 0, 0, 22, 1], 0, |_| Ok(()))?, None);
        let err = tx
            .accept(&make_streamed_insert(22, 6 * 1024), 0, |_| Ok(()))
            .unwrap_err();
        let diag = find_error::<postberg_engine::admission::ExhaustionDiagnostic>(&err)
            .expect("expected ExhaustionDiagnostic for interleaved streamed XID exhaustion");
        assert_eq!(diag.reason, "spool byte limit");
        assert_eq!(diag.blocking_xids, vec![11, 22]);
        assert!(diag.required_bytes > limits.max_bytes);
        assert_eq!(diag.wal_headroom, Some(50 << 20));
        Ok(())
    }

    #[test]
    fn m2c_wal_lag_critical_with_null_safe_wal_size_sheds_compaction_and_drains_immediately()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            flush_interval_ms: Some(60_000),
            compaction_file_threshold: Some(1),
            ..Config::default()
        };
        let mut w = ReplicationLoop::new(vec![open(dir.path(), 1, "items", &cp)?], &config)?;
        // Drive WalMonitor with safe_wal_size = None and rapid WAL growth vs tiny physical disk.
        let mut monitor = WalMonitor::new(Duration::from_secs(900), Duration::from_secs(300))?;
        let t0 = Instant::now();
        let _ = monitor.observe(
            t0,
            postberg_pg::WalSample {
                current_lsn: 1_000,
                slot: postberg_pg::SlotObservation {
                    confirmed: 1_000,
                    restart: Some(1_000),
                    wal_status: Some("reserved".into()),
                    invalidation_reason: None,
                    safe_wal_size: None,
                },
                xmin: None,
                catalog_xmin: None,
                oldest_active_seconds: None,
                oldest_prepared_seconds: None,
                physical_free_bytes: Some(100 << 20),
            },
        )?;
        let snap = monitor.observe(
            t0 + Duration::from_secs(1),
            postberg_pg::WalSample {
                current_lsn: 1_000 + (1 << 20),
                slot: postberg_pg::SlotObservation {
                    confirmed: 1_000,
                    restart: Some(1_000),
                    wal_status: Some("reserved".into()),
                    invalidation_reason: None,
                    safe_wal_size: None,
                },
                xmin: None,
                catalog_xmin: None,
                oldest_active_seconds: None,
                oldest_prepared_seconds: None,
                physical_free_bytes: Some(100 << 20),
            },
        )?;
        assert_eq!(snap.slot_limit_tte, None);
        assert_eq!(snap.level, WalLagLevel::Critical);
        w.wal_lag = snap.level;
        w.first_dirty_at = Some(Instant::now());
        w.pending_events = 1;
        // Under WAL_LAG::Critical, coalescing wait collapses to ZERO (immediate drain).
        assert_eq!(w.remaining(), Some(Duration::ZERO));
        // Automatic compaction is shed under WAL_LAG::Critical even when table is flushed.
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        let mut commit = [0; 26];
        commit[0] = b'C';
        commit[17] = 20;
        let insert = b"I\0\0\0\x01N\0\x01t\0\0\0\x011";
        w.accept(&mut tx, &begin())?;
        w.accept(&mut tx, insert)?;
        w.accept(&mut tx, &commit)?;
        w.flush()?;
        assert!(
            w.tables.iter().all(|t| t.worker.is_none()),
            "background compaction must be shed under WAL_LAG::Critical"
        );
        Ok(())
    }

    #[test]
    fn m2c_blocked_oldest_obligation_drains_via_closure_pool_under_red() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            flush_interval_ms: Some(60_000),
            ..Config::default()
        };
        let mut w = ReplicationLoop::new(
            vec![
                open(dir.path(), 1, "alpha", &cp)?,
                open(dir.path(), 2, "beta", &cp)?,
            ],
            &config,
        )?;
        let mut tx = Transactions::new(w.spool_dir.clone(), w.threshold);
        let mut commit = [0; 26];
        commit[0] = b'C';
        commit[17] = 25;
        let insert_a = b"I\0\0\0\x01N\0\x01t\0\0\0\x011";
        w.accept(&mut tx, &begin())?;
        w.accept(&mut tx, insert_a)?;
        w.accept(&mut tx, &commit)?;
        // Drive controller to RED and verify closure pool permits oldest obligation & blocks
        // non-closure / compaction admissions, then drains cleanly via flush().
        let red_sample = Sample {
            rss: (postberg_engine::memory_budget().ceiling as u64) * 95 / 100,
            cgroup: 0,
            disk: postberg_engine::admission::Space {
                bytes: 100 << 30,
                free_bytes: 50 << 30,
                inodes: 1_000_000,
                free_inodes: 500_000,
            },
        };
        assert_eq!(w.mem_disk.sample(red_sample), MemDiskLevel::Red);
        w.update_closure();
        let (oldest_seq, pending) = w.sequencer.oldest_pending().expect("pending obligation");
        assert!(pending.contains(&1));
        assert!(!w.mem_disk.try_reserve(CreditPool::Compaction, 1, 1024));
        assert!(!w.mem_disk.try_reserve(CreditPool::ClosureDrain, 999, 1024));
        assert!(
            w.mem_disk
                .try_reserve(CreditPool::ClosureDrain, oldest_seq, 1024)
        );
        assert!(w.mem_disk.try_reserve(CreditPool::ClosureDrain, 1, 1024));
        assert!(
            w.mem_disk
                .try_reserve(CreditPool::ClosureDrain, u64::MAX, 1024)
        );
        w.mem_disk.release(CreditPool::ClosureDrain, 3 * 1024);
        w.flush()?;
        assert_eq!(w.acked_lsn(), 25);
        assert!(w.sequencer.oldest_pending().is_none());
        Ok(())
    }

    #[test]
    fn drop_joins_active_compaction_worker_and_leaves_zero_spool_leftovers() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let spool_dir = dir.path().join("spool");
        std::fs::create_dir_all(&spool_dir)?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(spool_dir.clone()),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(1),
            ..Config::default()
        };
        let mut c = open(dir.path(), 1, "alpha", &cp)?;
        c.insert(vec![postberg_pg::PgValue::I32(1)])?;
        c.flush(10, Crash::None)?;
        c.insert(vec![postberg_pg::PgValue::I32(2)])?;
        c.flush(20, Crash::None)?;
        let mut w = ReplicationLoop::new(vec![c], &config)?;
        let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let plan = w.tables[0].coordinator.plan()?.with_cancel(cancel.clone());
        w.tables[0].cancel = Some(cancel);
        w.tables[0].worker = Some(std::thread::spawn(move || plan.execute()));

        // Dropping ReplicationLoop must cancel and join the background compaction worker
        // so its LockedTempDir in spool_dir is deterministically removed.
        drop(w);
        let leftovers: Vec<_> = std::fs::read_dir(&spool_dir)?
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(".postberg-tmp-") || name.starts_with(".tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "dropping ReplicationLoop with active compaction must leave zero staging dirs, found {leftovers:?}"
        );
        Ok(())
    }

    #[test]
    fn shutdown_flush_does_not_dispatch_new_automatic_compaction() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let spool_dir = dir.path().join("spool");
        std::fs::create_dir_all(&spool_dir)?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(spool_dir),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(1),
            ..Config::default()
        };
        let mut c = open(dir.path(), 1, "alpha", &cp)?;
        c.insert(vec![postberg_pg::PgValue::I32(1)])?;
        c.flush(10, Crash::None)?;
        c.insert(vec![postberg_pg::PgValue::I32(2)])?;
        c.flush(20, Crash::None)?;
        let mut w = ReplicationLoop::new(vec![c], &config)?;
        // Stage one more transaction so flush() enters finish() during shutdown.
        let mut tx = Transactions::default();
        let insert_3 = b"I\0\0\0\x01N\0\x01t\0\0\0\x013";
        for frame in [&begin()[..], &insert_3[..], &commit(30)] {
            w.accept(&mut tx, frame)?;
        }
        w.shutdown.store(true, std::sync::atomic::Ordering::Release);
        w.flush()?;
        assert!(
            w.tables[0].worker.is_none(),
            "shutdown flush must not dispatch new background compaction workers"
        );
        Ok(())
    }

    #[test]
    fn metrics_publish_real_gauges_and_live_memory_accounting() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let spool_dir = dir.path().join("spool");
        std::fs::create_dir_all(&spool_dir)?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(spool_dir.clone()),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(0),
            ..Config::default()
        };
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table_m"))?);
        let idx = Arc::new(postberg_index::LsmPkIndex::open(dir.path().join("idx_m"))?);
        let mut c = Coordinator::open(
            cat.clone(),
            idx,
            Some(Relation {
                id: 1,
                namespace: "public".into(),
                name: "alpha".into(),
                identity: b'd',
                columns: vec![Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                }],
                attnum_field_ids: Default::default(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            }),
            "slot",
            3,
        )?;
        c.bind(
            cp.clone(),
            Binding {
                source_relation_incarnation: SourceRelationIncarnation {
                    source_system_id: "pg".into(),
                    database_oid: 1,
                    table_oid: 1,
                    topology_generation: 1,
                },
                membership_epoch: 1,
                destination_catalog_id: "alpha".into(),
                table_uuid: cat.metadata()?["table-uuid"].as_str().unwrap().into(),
                target_ref: "main".into(),
                destination_generation: 1,
                activation_id: "initial".into(),
            },
        )?;
        for id in 0..200i32 {
            c.insert(vec![postberg_pg::PgValue::I32(id)])?;
        }
        c.flush(10, Crash::None)?;
        // Update 10 rows and delete 5 rows so physical DataFile::count (210) differs
        // from live queryable rows (195) via FileStats::deleted (15).
        for id in 0..10i32 {
            c.update(vec![postberg_pg::PgValue::I32(id)], None, false)?;
        }
        for id in 10..15i32 {
            c.delete(&vec![postberg_pg::PgValue::I32(id)])?;
        }
        c.flush(20, Crash::None)?;

        let aimd = Arc::new(postberg_iceberg::S3AimdLimiter::new(
            postberg_iceberg::AimdConfig {
                data_initial_limit: 12,
                control_initial_limit: 6,
                ..Default::default()
            },
        ));
        let _data_permit = aimd.acquire_with_deadline(
            postberg_iceberg::PermitPool::DataPut,
            postberg_iceberg::RequestSemantics::Idempotent,
            aimd.deadline(),
        )?;
        let _ctrl_permit = aimd.acquire_with_deadline(
            postberg_iceberg::PermitPool::Control,
            postberg_iceberg::RequestSemantics::Idempotent,
            aimd.deadline(),
        )?;

        let reg = crate::metrics::MetricsRegistry::default();
        let mut w = ReplicationLoop::new(vec![c], &config)?
            .with_metrics(reg.clone())
            .with_aimd(aimd);
        let sample = Sample {
            rss: 64 << 20,
            cgroup: 72 << 20,
            disk: postberg_engine::admission::Space {
                bytes: 20 << 30,
                free_bytes: 15 << 30,
                inodes: 1_000_000,
                free_inodes: 900_000,
            },
        };
        w.record_sample(sample, 128 << 10);
        w.wal_lag_bytes = 4096;
        w.wal_tte_seconds = Some(600);
        w.publish_metrics("streaming", true);

        let snap = reg.snapshot();
        assert_eq!(snap.memory_used_bytes, 72 << 20);
        assert_eq!(
            snap.disk_limit_bytes,
            w.spool_limits.max_bytes.min(sample.disk.bytes)
        );
        assert!(
            snap.index_sst_bytes > 0,
            "index_sst_bytes must reflect real LSM SST files"
        );
        assert_eq!(snap.disk_used_bytes, (128 << 10) + snap.index_sst_bytes);
        assert_eq!(snap.s3_data_limit, 12);
        assert_eq!(snap.s3_data_in_flight, 1);
        assert_eq!(snap.s3_control_limit, 6);
        assert_eq!(snap.s3_control_in_flight, 1);
        assert_eq!(snap.wal_lag_bytes, 4096);
        assert_eq!(snap.wal_tte_seconds, Some(600));
        assert_eq!(
            snap.tables["alpha"].rows, 195,
            "postberg_table_rows must subtract deleted positions from physical DataFile::count"
        );
        assert!(snap.tables["alpha"].files >= 1);
        Ok(())
    }

    #[test]
    fn reconnect_backoff_exponential_and_aborts_on_shutdown() {
        let mut backoff =
            ReconnectBackoff::new(Duration::from_millis(10), Duration::from_millis(35), 4);
        assert_eq!(backoff.next_delay(), Some(Duration::from_millis(10)));
        assert_eq!(backoff.next_delay(), Some(Duration::from_millis(20)));
        assert_eq!(backoff.next_delay(), Some(Duration::from_millis(35)));
        assert_eq!(backoff.next_delay(), Some(Duration::from_millis(35)));
        assert_eq!(backoff.next_delay(), None);
        backoff.reset();
        assert_eq!(backoff.attempts(), 0);

        let shutdown = std::sync::atomic::AtomicBool::new(true);
        let start = Instant::now();
        assert_eq!(backoff.wait_or_shutdown(&shutdown), Some(false));
        assert!(start.elapsed() < Duration::from_millis(50));

        // Typed UnexpectedEof from PostgreSQL transport is classified as transient.
        let io_eof = exn::Exn::new(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "unexpected end of file",
        ))
        .raise(postberg_pg::PgError::new("replication read failed"));
        assert!(is_transient_pg_disconnect(&classify_pg_transport(io_eof)));

        // Unrelated catalog/storage timeouts MUST NOT be misclassified as PG disconnects.
        assert!(!is_transient_pg_disconnect(&exn::Exn::new(CliError::new(
            "REST catalog POST timed out after 30s"
        ))));
        assert!(!is_transient_pg_disconnect(&exn::Exn::new(CliError::new(
            "unproven DDL or identity change requires resnapshot"
        ))));
        assert!(!is_transient_pg_disconnect(&exn::Exn::new(CliError::new(
            "writer fenced"
        ))));
    }

    #[test]
    fn pg_restart_sql_marker_verify_wal_poll_and_heartbeat_classify_correctly() -> Result<()> {
        // Exact PG16 restart error chain from `cert.marker()` (`postberg.idle` on closed SQL conn).
        let marker_closed = exn::Exn::new(
            postberg_pg::PgError::new("connection closed")
                .with_disconnect(postberg_pg::PgDisconnectKind::ConnectionClosed),
        )
        .raise(postberg_pg::PgError::new(
            "failed to emit postberg.idle logical message",
        ));
        assert!(is_transient_pg_disconnect(&classify_pg_transport(
            marker_closed
        )));

        // Exact PG16 restart error chain from `wal_monitor.poll()` (SQLSTATE 57P01).
        let wal_poll_restart = exn::Exn::new(
            postberg_pg::PgError::new("terminating connection due to administrator command")
                .with_sqlstate("57P01"),
        )
        .raise(postberg_pg::PgError::new(
            "failed to query WAL health for slot 'pb'",
        ));
        assert!(is_transient_pg_disconnect(&classify_pg_transport(
            wal_poll_restart
        )));

        // Exact PG16 restart error chain from `cert.verify()` (SQLSTATE 57P03).
        let verify_shutdown = exn::Exn::new(
            postberg_pg::PgError::new("the database system is shutting down")
                .with_sqlstate("57P03"),
        )
        .raise(postberg_pg::PgError::new("failed to query source contract"));
        assert!(is_transient_pg_disconnect(&classify_pg_transport(
            verify_shutdown
        )));

        // Wire ErrorResponse (`b'E'`) carrying SQLSTATE 57P02 (`crash_shutdown`).
        let wire_crash = exn::Exn::new(postberg_pg::PgError::from_wire_error_response(
            b"SFATAL\0C57P02\0Mterminating connection because of crash of another server process\0\0",
        ));
        assert!(is_transient_pg_disconnect(&classify_pg_transport(
            wire_crash
        )));

        // Heartbeat wake disconnect & write timeout.
        let hb_disc = exn::Exn::new(
            postberg_pg::PgError::new("heartbeat disconnected")
                .with_disconnect(postberg_pg::PgDisconnectKind::HeartbeatDisconnected),
        );
        assert!(is_transient_pg_disconnect(&classify_pg_transport(hb_disc)));

        let hb_timeout = exn::Exn::new(
            postberg_pg::PgError::new("heartbeat write timed out")
                .with_disconnect(postberg_pg::PgDisconnectKind::HeartbeatTimeout),
        );
        assert!(is_transient_pg_disconnect(&classify_pg_transport(
            hb_timeout
        )));

        // Fatal errors on the same call sites MUST NOT classify as transient PG disconnects,
        // even if an untyped message happens to contain transport-like words!
        for fatal_err in [
            exn::Exn::new(
                postberg_pg::PgError::new("permission denied for function pg_logical_emit_message")
                    .with_sqlstate("42501"),
            )
            .raise(postberg_pg::PgError::new(
                "failed to emit postberg.idle logical message",
            )),
            exn::Exn::new(
                postberg_pg::PgError::new("password authentication failed").with_sqlstate("28P01"),
            ),
            exn::Exn::new(postberg_pg::PgError::new(
                "Mode B attribute or publication identity changed, resnapshot required",
            )),
            exn::Exn::new(postberg_pg::PgError::new(
                "missing pgoutput replication slot",
            )),
            exn::Exn::new(postberg_pg::PgError::new(
                "replication heartbeat failed: checkpoint regressed from 20 to 10",
            )),
            exn::Exn::new(postberg_pg::PgError::new(
                "untyped message mentioning connection closed and 57P01 without typed metadata",
            )),
        ] {
            assert!(
                !is_transient_pg_disconnect(&classify_pg_transport(fatal_err)),
                "fatal PG/contract error must never trigger reconnect"
            );
        }

        // End-to-end controller propagation: verify `stream_with_controllers` surfaces
        // `PgTransportDisconnect` when `poll_wal`, `marker`, or `verify` hits a closed PG socket.
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let t = open(dir.path(), 1, "items", &cp)?;
        cp.checkpoint_only(
            10,
            BTreeMap::from([(t.binding_id(), t.published_batch_id())]),
        )?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(0),
            ..Config::default()
        };
        std::fs::create_dir_all(config.spool_dir.as_ref().unwrap())?;
        let rt = crate::runtime()?;
        let healthy = Sample {
            rss: 0,
            cgroup: 0,
            disk: postberg_engine::admission::Space {
                bytes: 100 << 30,
                free_bytes: 50 << 30,
                inodes: 1_000_000,
                free_inodes: 500_000,
            },
        };
        let mut lp = ReplicationLoop::new(vec![t], &config)?;
        let mut wd = ProgressWatchdog::new(10, 3);
        let progress = Arc::new(AtomicU64::new(0));
        let err = lp
            .stream_with_controllers(
                &rt,
                progress,
                async || -> crate::error::Result<Option<Vec<u8>>> {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok(None)
                },
                || {
                    Err(classify_pg_transport(
                        exn::Exn::new(
                            postberg_pg::PgError::new("connection closed")
                                .with_disconnect(postberg_pg::PgDisconnectKind::ConnectionClosed),
                        )
                        .raise(postberg_pg::PgError::new(
                            "failed to emit postberg.idle logical message",
                        )),
                    ))
                },
                |_| Ok(()),
                || Ok(healthy),
                || {
                    Err(classify_pg_transport(
                        exn::Exn::new(
                            postberg_pg::PgError::new("connection closed")
                                .with_disconnect(postberg_pg::PgDisconnectKind::ConnectionClosed),
                        )
                        .raise(postberg_pg::PgError::new(
                            "failed to query WAL health for slot 'slot'",
                        )),
                    ))
                },
                &mut wd,
            )
            .unwrap_err();
        assert!(
            is_transient_pg_disconnect(&err),
            "WAL poll / marker PG restart disconnect must propagate PgTransportDisconnect: {err:?}"
        );
        Ok(())
    }

    #[test]
    fn sighup_live_table_reload_retires_tables_without_relation_or_stale_resurrection() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(0),
            ..Config::default()
        };
        let reg = crate::metrics::MetricsRegistry::default();
        let (tx, rx) = std::sync::mpsc::channel();
        let mut w = ReplicationLoop::new(
            vec![
                open(dir.path(), 1, "alpha", &cp)?,
                open(dir.path(), 2, "beta", &cp)?,
            ],
            &config,
        )?
        .with_metrics(reg.clone())
        .with_reload_rx(rx);
        w.publish_metrics("streaming", true);
        assert!(reg.snapshot().tables.contains_key("alpha"));
        assert!(reg.snapshot().tables.contains_key("beta"));

        // Send a SIGHUP reload removing `beta` and adding `gamma`.
        tx.send(vec!["alpha".into(), "gamma".into()]).unwrap();
        w.poll_reload()?;

        assert!(w.routes.contains_key(&1));
        assert!(
            !w.routes.contains_key(&2),
            "removed table OID must be unrouted"
        );
        assert!(w.removed_tables.contains("beta"));
        assert!(w.pending_added_tables.contains("gamma"));
        assert!(!reg.snapshot().tables.contains_key("beta"));

        // Incoming Event::Relation for retired `beta` MUST NOT resurrect its route.
        let mut rel_frame = vec![b'R'];
        rel_frame.extend_from_slice(&2u32.to_be_bytes());
        rel_frame.extend_from_slice(b"public\0beta\0");
        rel_frame.push(b'd');
        rel_frame.extend_from_slice(&1u16.to_be_bytes());
        rel_frame.push(1);
        rel_frame.extend_from_slice(b"id\0");
        rel_frame.extend_from_slice(&23u32.to_be_bytes());
        rel_frame.extend_from_slice(&(-1i32).to_be_bytes());
        let mut tx_buf = Transactions::default();
        let ins_beta = b"I\0\0\0\x02N\0\x01t\0\0\0\x019";
        for frame in [&begin()[..], &rel_frame[..], &ins_beta[..], &commit(30)] {
            w.accept(&mut tx_buf, frame)?;
        }
        assert!(
            !w.routes.contains_key(&2),
            "Event::Relation must not resurrect a retired table route"
        );
        assert_eq!(
            w.tables[1].coordinator.state().sequence,
            1,
            "retired table must not ingest rows after removal"
        );

        // Re-adding `beta` via SIGHUP MUST NOT silently restore the stale route; it must be
        // held in pending_added_tables until explicit backfill/resnapshot onboarding.
        let plan = w.apply_table_reload(&["alpha".into(), "beta".into()])?;
        assert_eq!(plan.to_add, vec!["beta"]);
        assert!(
            !w.routes.contains_key(&2),
            "retired table must require explicit backfill/resnapshot before re-enabling"
        );
        assert!(w.removed_tables.contains("beta"));
        assert!(w.pending_added_tables.contains("beta"));
        Ok(())
    }

    #[test]
    fn sighup_table_removal_persists_atomically_across_checkpoint_reconnect_and_restart()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(postberg_iceberg::LocalStore::new(&dir.path().join("root"))?);
        let initial_slot = SlotIncarnation {
            slot_name: "slot".into(),
            creation_consistent_point_lsn: 10,
            created_at: 0,
            source_system_id: "pg".into(),
            database_oid: 1,
            plugin: "pgoutput".into(),
            publication_name: "pub".into(),
            publication_epoch: 1,
            timeline_id: 1,
            timeline_divergence_lsn: None,
            tables: BTreeMap::from([("alpha".into(), 1), ("beta".into(), 2)]),
            attributes: BTreeMap::from([
                ("alpha".into(), "attr-alpha".into()),
                ("beta".into(), "attr-beta".into()),
            ]),
        };
        let cp =
            Checkpoint::acquire_after_drain(store.clone(), &initial_slot, 1).map_err(from_exn)?;
        let alpha = open(dir.path(), 1, "alpha", &cp)?;
        let beta = open(dir.path(), 2, "beta", &cp)?;
        cp.checkpoint_only(
            10,
            BTreeMap::from([
                (alpha.binding_id(), alpha.published_batch_id()),
                (beta.binding_id(), beta.published_batch_id()),
            ]),
        )?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(0),
            ..Config::default()
        };
        let retired_cb_seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let cb_clone = retired_cb_seen.clone();
        let mut w = ReplicationLoop::new(vec![alpha, beta], &config)?.with_on_tables_retired(
            move |names| {
                cb_clone.lock().unwrap().extend(names.iter().cloned());
            },
        );

        // SIGHUP removes `beta`, leaving only `alpha`.
        let plan = w.apply_table_reload(&["alpha".into()])?;
        assert_eq!(plan.to_remove, vec!["beta"]);
        assert_eq!(w.active_table_names(), vec!["alpha"]);
        assert_eq!(*retired_cb_seen.lock().unwrap(), vec!["beta"]);

        // Attempting to retire the last remaining table must fail closed.
        assert!(cp.retire_tables(&["alpha".into()]).is_err());

        // Checkpoint's SlotRecord & View.tables MUST already reflect `{alpha: 1}` atomically:
        // stale `{alpha, beta}` fails `verify_slot`, while reduced `{alpha}` passes immediately.
        let obs10 = postberg_pg::SlotObservation {
            confirmed: 10,
            restart: Some(10),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        let mut stale_slot = initial_slot.clone();
        assert!(
            Checkpoint::verify_slot(&*store, Some(&obs10), &mut stale_slot).is_err(),
            "stale 2-table slot must fail closed after SIGHUP retirement"
        );
        let mut reduced_slot = SlotIncarnation {
            tables: BTreeMap::from([("alpha".into(), 1)]),
            attributes: BTreeMap::from([("alpha".into(), "attr-alpha".into())]),
            ..initial_slot.clone()
        };
        assert!(
            Checkpoint::verify_slot(&*store, Some(&obs10), &mut reduced_slot).map_err(from_exn)?,
            "reduced 1-table slot must pass verify_slot immediately after SIGHUP retirement"
        );

        // Subsequent commits to `alpha` advance the global checkpoint past LSN 30 cleanly
        // without waiting on retired `beta`.
        let mut tx_buf = Transactions::default();
        let ins_alpha = b"I\0\0\0\x01N\0\x01t\0\0\0\x017";
        for frame in [&begin()[..], &ins_alpha[..], &commit(30)] {
            w.accept(&mut tx_buf, frame)?;
        }
        w.flush()?;
        assert_eq!(w.acked_lsn(), 30);
        assert_eq!(cp.root().checkpointed_lsn, 30);

        // Simulate crash-restart / reconnect with only `alpha`: verify_slot & new epoch acquire
        // succeed cleanly and `beta` is never resurrected.
        drop(w);
        drop(cp);
        let obs30 = postberg_pg::SlotObservation {
            confirmed: 30,
            restart: Some(30),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        let mut restart_slot = reduced_slot.clone();
        assert!(
            Checkpoint::verify_slot(&*store, Some(&obs30), &mut restart_slot).map_err(from_exn)?
        );
        let cp2 =
            Checkpoint::acquire_after_drain(store.clone(), &restart_slot, 2).map_err(from_exn)?;
        assert_eq!(cp2.root().checkpointed_lsn, 30);
        assert!(
            cp2.table("2:1").is_none(),
            "retired beta must not resurrect"
        );
        let alpha2 = open(dir.path(), 1, "alpha", &cp2)?;
        let mut w2 = ReplicationLoop::new(vec![alpha2], &config)?;
        assert_eq!(w2.active_table_names(), vec!["alpha"]);
        let ins_alpha2 = b"I\0\0\0\x01N\0\x01t\0\0\0\x018";
        let mut tx_buf2 = Transactions::default();
        for frame in [&begin()[..], &ins_alpha2[..], &commit(40)] {
            w2.accept(&mut tx_buf2, frame)?;
        }
        w2.flush()?;
        assert_eq!(w2.acked_lsn(), 40);
        assert_eq!(cp2.root().checkpointed_lsn, 40);
        Ok(())
    }

    #[test]
    fn online_ddl_flushes_prior_epoch_and_rejects_destructive_ddl() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            allow_tmp_spool: Some(true),
            compaction_file_threshold: Some(0),
            flush_interval_ms: Some(60_000),
            ..Config::default()
        };
        std::fs::create_dir_all(config.spool_dir.as_ref().unwrap())?;
        let cat = Arc::new(postberg_iceberg::LocalFsCatalog::new(
            dir.path().join("table"),
        )?);
        let idx = Arc::new(postberg_index::InMemoryPkIndex::default());
        let init = postberg_pg::Relation {
            id: 1,
            namespace: "public".into(),
            name: "alpha".into(),
            identity: b'd',
            columns: vec![
                postberg_pg::Column {
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    id: 1,
                    attnum: 1,
                    initial_default: None,
                },
                postberg_pg::Column {
                    name: "name".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                    id: 2,
                    attnum: 2,
                    initial_default: None,
                },
            ],
            attnum_field_ids: BTreeMap::new(),
            relfilenode: Some(500),
            pk_attnums: Vec::new(),
        };
        let binding = postberg_engine::checkpoint::Binding {
            source_relation_incarnation: postberg_engine::checkpoint::SourceRelationIncarnation {
                source_system_id: "sys".into(),
                database_oid: 2,
                table_oid: 1,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "local".into(),
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "act".into(),
        };
        let mut coord = postberg_engine::Coordinator::open_managed(
            cat.clone(),
            idx,
            Some(init),
            "slot",
            3,
            cp.clone(),
            binding,
        )?;
        coord.insert(vec![
            postberg_pg::PgValue::I32(1),
            postberg_pg::PgValue::Text("boot".into()),
        ])?;
        coord.flush(10, Crash::None)?;
        cp.checkpoint_only(
            10,
            BTreeMap::from([(coord.binding_id(), coord.published_batch_id())]),
        )?;

        let mut w = ReplicationLoop::new(vec![coord], &config)?.with_relation_resolver(
            |wire, current, _tx_xid| {
                // Simulate authoritative pg_attribute resolution:
                // - id -> attnum 1 (PK)
                // - title -> attnum 2 (RENAME name -> title, preserves field_id 2!)
                // - status -> attnum 3 (ADD COLUMN DEFAULT 'active')
                let mut resolved = wire.clone();
                for col in &mut resolved.columns {
                    match col.name.as_str() {
                        "id" => {
                            col.attnum = 1;
                            col.key = true;
                        }
                        "title" => {
                            col.attnum = 2;
                            col.key = false;
                        }
                        "status" => {
                            col.attnum = 3;
                            col.key = false;
                            col.initial_default = Some(postberg_pg::ColumnDefault(
                                postberg_pg::PgValue::Text("active".into()),
                            ));
                        }
                        _ => {
                            col.attnum = 4;
                        }
                    }
                }
                resolved.attnum_field_ids = current.attnum_field_ids.clone();
                resolved.relfilenode = current.relfilenode;
                Ok(resolved)
            },
        );
        let mut tx = Transactions::default();

        // Tx1 (LSN 20): buffer an Epoch-0 insert (NOT flushed yet due to 60s flush_interval_ms).
        let ins_epoch0 = b"I\0\0\0\x01N\0\x02t\0\0\0\x012t\0\0\0\x04old2";
        for frame in [&begin()[..], &ins_epoch0[..], &commit(20)] {
            w.accept(&mut tx, frame)?;
        }
        assert_eq!(w.acked_lsn(), 10);

        // Tx2 (LSN 30): online DDL Relation (RENAME name->title + ADD status DEFAULT 'active') +
        // Insert. ReplicationLoop::begin MUST automatically flush Tx1 under Epoch 0 first!
        let mut rel_frame = vec![b'R'];
        rel_frame.extend_from_slice(&1u32.to_be_bytes());
        rel_frame.extend_from_slice(b"public\0alpha\0");
        rel_frame.push(b'd');
        rel_frame.extend_from_slice(&3u16.to_be_bytes());
        for (k, name, oid) in [
            (1u8, b"id\0".as_slice(), 23u32),
            (0, b"title\0", 25),
            (0, b"status\0", 25),
        ] {
            rel_frame.push(k);
            rel_frame.extend_from_slice(name);
            rel_frame.extend_from_slice(&oid.to_be_bytes());
            rel_frame.extend_from_slice(&(-1i32).to_be_bytes());
        }
        let ins_epoch1 = b"I\0\0\0\x01N\0\x03t\0\0\0\x013t\0\0\0\x04new3t\0\0\0\x03vip";
        for frame in [&begin()[..], &rel_frame[..], &ins_epoch1[..], &commit(30)] {
            w.accept(&mut tx, frame)?;
        }
        // Tx1 was auto-flushed at boundary; schema_dirty forces immediate remaining()==0.
        assert_eq!(w.acked_lsn(), 20);
        assert_eq!(w.remaining(), Some(Duration::ZERO));
        w.flush()?;
        assert_eq!(w.acked_lsn(), 30);

        let coord = &w.tables[0].coordinator;
        assert_eq!(coord.state().epoch, 1);
        assert_eq!(coord.relation().columns[1].name, "title");
        assert_eq!(coord.relation().columns[1].id, 2);
        assert_eq!(coord.relation().columns[2].name, "status");
        assert_eq!(coord.relation().columns[2].id, 3);
        let live = coord.live()?;
        assert_eq!(
            live[&postberg_index::EncodedPk::default().i32(1)],
            vec![
                postberg_pg::PgValue::I32(1),
                postberg_pg::PgValue::Text("boot".into()),
                postberg_pg::PgValue::Text("active".into()),
            ]
        );
        assert_eq!(
            live[&postberg_index::EncodedPk::default().i32(2)],
            vec![
                postberg_pg::PgValue::I32(2),
                postberg_pg::PgValue::Text("old2".into()),
                postberg_pg::PgValue::Text("active".into()),
            ]
        );
        assert_eq!(
            live[&postberg_index::EncodedPk::default().i32(3)],
            vec![
                postberg_pg::PgValue::I32(3),
                postberg_pg::PgValue::Text("new3".into()),
                postberg_pg::PgValue::Text("vip".into()),
            ]
        );

        // Tx3 (LSN 40): destructive PK type change (id int4 -> int8) MUST fail closed!
        let mut bad_rel = vec![b'R'];
        bad_rel.extend_from_slice(&1u32.to_be_bytes());
        bad_rel.extend_from_slice(b"public\0alpha\0");
        bad_rel.push(b'd');
        bad_rel.extend_from_slice(&1u16.to_be_bytes());
        bad_rel.push(1);
        bad_rel.extend_from_slice(b"id\0");
        bad_rel.extend_from_slice(&20u32.to_be_bytes());
        bad_rel.extend_from_slice(&(-1i32).to_be_bytes());
        w.accept(&mut tx, &begin())?;
        w.accept(&mut tx, &bad_rel)?;
        let err = w.accept(&mut tx, &commit(40)).unwrap_err();
        assert!(
            !is_transient_pg_disconnect(&err),
            "destructive DDL must never trigger transient reconnect: {err}"
        );
        assert_eq!(w.acked_lsn(), 30);
        Ok(())
    }

    #[test]
    fn online_gc_worker_expires_sweeps_and_updates_metrics_without_blocking() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cp = checkpoint(dir.path())?;
        let policy = postberg_iceberg::Retention::Postberg {
            exclusion: postberg_iceberg::Exclusion::InceptionExclusion,
            list_delete_granted: true,
            min_snapshots_to_keep: Some(2),
            max_snapshot_age_ms: None,
            max_snapshot_age_hours: None,
        };
        let table_dir = dir.path().join("items");
        let cat = Arc::new(LocalFsCatalog::new(&table_dir)?.governed(Some(policy)));
        let mut c = Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(Relation {
                id: 1,
                name: "items".into(),
                namespace: "public".into(),
                identity: b'd',
                columns: vec![Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                }],
                attnum_field_ids: Default::default(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            }),
            "slot",
            3,
        )?;
        c.bind(
            cp.clone(),
            Binding {
                source_relation_incarnation: SourceRelationIncarnation {
                    source_system_id: "pg".into(),
                    database_oid: 1,
                    table_oid: 1,
                    topology_generation: 1,
                },
                membership_epoch: 1,
                destination_catalog_id: "items".into(),
                table_uuid: cat.metadata()?["table-uuid"].as_str().unwrap().into(),
                target_ref: "main".into(),
                destination_generation: 1,
                activation_id: "initial".into(),
            },
        )?;
        for i in 1..=5i32 {
            c.insert(vec![PgValue::I32(i)])?;
            c.flush(i as u64 * 10, Crash::None)?;
        }
        cp.checkpoint_only(50, [(c.binding_id(), c.published_batch_id())].into())?;

        let metrics = crate::metrics::MetricsRegistry::default();
        let config = Config {
            spool_dir: Some(dir.path().join("spool")),
            retention: Some(policy),
            gc_interval_ms: Some(1_000),
            ..Default::default()
        };
        let mut writer = ReplicationLoop::new(vec![c], &config)?.with_metrics(metrics.clone());
        assert!(writer.gc_policy.is_some());

        // Trigger the periodic online GC worker deterministically without sleeping.
        writer.last_gc_at = Instant::now() - Duration::from_secs(5);
        writer.maybe_spawn_gc();
        assert!(writer.gc_worker.is_running());
        while writer.poll_gc() {
            std::thread::yield_now();
        }
        assert_eq!(writer.gc_runs, 1);
        assert_eq!(writer.gc_errors, 0);
        assert!(writer.gc_expired_snapshots >= 2);
        assert!(writer.gc_deleted_metadata_files >= 1);
        let snap = metrics.snapshot();
        assert_eq!(snap.gc_runs, 1);
        assert_eq!(snap.gc_expired_snapshots, writer.gc_expired_snapshots);
        assert_eq!(
            snap.gc_deleted_metadata_files,
            writer.gc_deleted_metadata_files
        );
        assert!(cp.root().sweeping.is_none());

        // Negative guard: online_gc = false disables background GC even when list_delete_granted.
        let disabled_cfg = Config {
            spool_dir: Some(dir.path().join("spool")),
            retention: Some(policy),
            online_gc: Some(false),
            ..Default::default()
        };
        assert!(disabled_cfg.online_gc_settings()?.is_none());
        Ok(())
    }
}
