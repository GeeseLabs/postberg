# RFC-0002: Postberg Runtime Architecture — Sequenced Publication, Tiered Compaction, Resource Admission, and Fenced Online Backfill

- **Status**: Implemented
- **Authors**: Postberg Developers
- **Date**: 2026-12-15
- **Builds on**: [RFC-0001: Architecture & Protocol Design](./rfc-0001-architecture.md)

> **Implementation Alignment Note:** The shipped `postberg-index` crate replaces the original draft's `Fjall` (`FjallPkIndex`) backend with a native, WAL-less SST primary-key index (`LsmPkIndex`) and `SpillStore`. In addition, the CLI ships a declarative 3-section `postberg.toml` format (`[source]`, `[destination]`, `[sync]`, plus optional `[advanced]`, backwards-compatible with legacy flat configs), operational subcommands (`init`, `doctor`, `apply`, `run`, `preflight`, `backfill`, `status --json`, `compact`, `gc`, `demo`), and read-only HTTP observability (`/healthz`, `/readyz`, `/metrics`).

---

## 1. Problem Statement, Consistency Contracts, and Ownership Model

The initial `v0.1` prototype proved end-to-end CDC correctness across 12-table TPC-CH workloads on PostgreSQL 16 + Iceberg REST + DuckDB / GooseDB, and surfaced four coupled runtime limits for production RDS workloads (100 GB–10 TB tables, 10k–100k ops/s, 30–100 ms S3 RTT):

1. **Change Merging & Recovery (`buffer.rs` + `replication.rs`)**: Single synchronous `WriteBuffer` stalls WAL reads during S3/Catalog commits; serial multi-table commits amplify RTT (`0.62s` → `10.24s` under `s3-standard`); `Transactions::regular` buffers unbounded non-streamed transactions in RAM; and recovery relies on private `*.state.json` files.
2. **Compaction Scheduling (`compact.rs`)**: Full-table in-memory `BTreeMap` compaction OOMs past ~1 GB with $O(N)$ write amplification, lacks a standard Iceberg manifest reader, and cannot reconcile external compactors safely.
3. **Resource Admission & Backpressure**: No unified peak-memory credit reservation, pre-allocation frame limit, aggregate index/NVMe quota, deadlock-free S3 congestion control, or physical PostgreSQL storage / `restart_lsn` monitoring.
4. **Online Backfill (`client.rs::snapshot_tables`)**: Holds one `EXPORT_SNAPSHOT` across all tables in RAM, pins PostgreSQL `xmin`/`VACUUM`, cannot crash-resume, and cannot onboard tables onto an active slot.

### 1.1 Explicit Consistency, Fencing, and Recovery Contracts

- **Per-Table Transaction Atomicity**: For any table in `Streaming` state, all effects of one PostgreSQL transaction on that table publish in **one atomic Iceberg snapshot** (never a half-published transaction). *Qualification for progressive backfill visibility (§5.5)*: while a table is partially materialized on `main`, a transaction mutating one already-covered key and one uncovered future key cannot expose both endpoints in one ordinary snapshot until backfill completes.
- **Cross-Table Visibility (Explicitly Unbounded Eventual Convergence in v0.2)**: Each table commits independently to its Iceberg catalog. If table A commits while table B encounters sustained catalog outage (including across restarts or multi-table `TRUNCATE`), cross-table read skew is **unbounded** even though PostgreSQL `StandbyStatusUpdate` remains pinned behind the transaction. Postberg exposes per-table `(covered_through_lsn, skew_ms)` metrics and alerting SLOs. Hard cross-table bounds or atomic multi-table joins require reader-gated synchronized snapshot vectors or verified multi-table catalog transactions (future work; cannot be retrofitted onto batches straddling a cut).
- **Conclusive Single-Writer Fencing**: By default Postberg is the single writer and compactor per table (`writer_instance_id`, monotonic `writer_epoch`). Because standard Iceberg REST lacks a generic `assert-postberg-writer-epoch` requirement, neither S3 checkpoint CAS alone nor a stateless admission-only proxy (which cannot stop an already-forwarded downstream request!) suffices. Production deployments MUST enforce one of:
  1. **Catalog-Native Atomic Epoch Fence**: Atomic `writer_epoch` validation at the catalog commit linearization point; OR
  2. **Stateful Serializing Fencing Gateway**: A gateway that persists durable operation records and **serializes epoch transfer with every already-admitted downstream request** (including requests with unknown outcomes), withholding the new `writer_epoch` until every admitted old-epoch downstream operation has conclusively completed or been prevented from committing; OR
  3. **Managed Exclusive Lifecycle**: Orchestrator definitively terminates the previous writer, drains/revokes its short-lived catalog credentials **and waits for conclusive resolution or prevention of all already-accepted downstream catalog operations**, before issuing credentials to the new writer, which then reconciles all prior-epoch `PREPARED` intents before admitting new work.
- **Authoritative Recovery State**: Local NVMe (`LsmPkIndex`, spools, caches) is disposable acceleration state. Authoritative recovery lives in a **Write-Ahead Intent + Fixed-Size CAS Checkpoint Root** referencing immutable sharded manifests in a separately authorized protected object-store prefix (outside Iceberg table orphan GC) paired with standard Iceberg table metadata, surviving total local disk loss.
- **Single Retention Owner**: Every table/bucket has exactly one retention/GC owner (`postberg` or `catalog`), backed by an enforceable exclusion or verified retention boundary (§3.5).

```mermaid
flowchart LR
    PG["PostgreSQL 14–17 Primary"]
    PG -->|"pgoutput WAL (1 slot)"| RX["Bounded Frame Receiver & Typed Spool"]
    PG -->|"Fenced PK-chunk SELECT + LOW/HIGH markers"| BF["Online Backfill Scheduler"]
    HB["Independent Timed StandbyStatusUpdate Writer"] -->|"checkpointed_lsn ONLY"| PG

    RX -->|"Commit / StreamCommit / M"| SEQ["Single Ordered Commit Sequencer + Compactable ObligationLog"]
    BF -->|"Attempt Token + Staged Chunk"| SEQ

    SEQ -->|"Active -> Frozen Batches"| FLUSH["Parallel S3 Uploaders"]
    FLUSH --> COORD["Per-Table Publication Coordinator (Ordered Batch + Intent WAL)"]
    COMP["Streaming K-Way Compactor"] --> COORD

    COORD -->|"1. Lease + PREPARED Intent"| INTENT["Protected Fixed-Size CAS Root & Sharded Manifests (S3)"]
    COORD -->|"2. Atomic Commit"| CAT["Iceberg Catalog & Table Store"]
    COORD -->|"3. Index Gen"| IDX["Generation-Scoped LsmPkIndex"]
    COORD -->|"4. CAS Root -> Publish checkpointed_lsn"| INTENT
    INTENT -->|"checkpointed_lsn"| HB

    MEM["Local Resource Controller (MEM/NVMe/Frames)"] -.->|"Pre-Alloc Credits & 15% Closure Drain Pool"| FLUSH
    LAG["WAL-Lag & Physical-Disk Controller"] -.->|"Schedule Dependency Closure"| COORD
```

---

## 2. Sequenced Publication, Write-Ahead Checkpoint, and Change Merging

### 2.1 Single Ordered Commit Sequencer, Compactable Obligation Log, and Cancellation Certificates

A single **Commit Sequencer** owns the exact commit-order linearization point:

1. **Atomic Commit Sealing (Canonical Transaction-End LSN)**: At `Commit.end`, `StreamCommit.end`, or a decoded control/backfill barrier, the Sequencer assigns monotonic `commit_seq: u64` alongside canonical **`end_lsn: Lsn`** (PostgreSQL transaction-end LSN, used consistently across all coverage, replay, and marker comparisons—matching `crates/postberg-cli/src/transactions.rs`) and registers **every** affected obligation atomically in `ObligationLog`:
   - Per-table data, schema-evolution, or `TRUNCATE` work keyed by `(table_binding_id, generation, batch_id)`,
   - **Cancellation Certificates** (never bare per-key LSN advancement!),
   - Backfill window / cutover obligations (`attempt_token`),
   - Publication/topology generation barriers.
2. **In-Place Handoff & Compaction of Completed Intervals**: State transitions (`Active → Frozen → Uploading → Prepared → Committing → IndexApplying → Done`) mutate in place on the obligation handle—never transiently unregistering it. Completed contiguous obligation spans behind a blocked frontier compact into bounded summary interval descriptors (`{ start_seq..=end_seq, per_table_max_lsn }`) subject to explicit queue byte/count caps.
3. **Per-Table Contiguous Coverage & Cancellation Certificates**:
   - Cancelling a key (`Insert(100) + Update_u(125) + Delete(150)`) emits a **Cancellation Certificate** `{ table_binding_id, generation, key_ops_digest, contributing_commit_seqs: [100, 125, 150], min_lsn: 100, max_lsn: 150 }`, leaving any unrelated in-flight key (e.g., `A.q` at `110`) untouched.
   - Each table's contiguous `covered_through_lsn` advances strictly to the greatest `commit_seq` where **every** obligation on that table up to `commit_seq` (including all contributing commits of any cancellation group spanning that point) is durably discharged.
   - Complete cancellation groups, idle progress barriers, and no-op barriers retire atomically via explicit **checkpoint-only transitions** (no Iceberg snapshot!) in the **same Checkpoint Root CAS** that advances `table.covered_through_lsn` and `checkpointed_lsn`, covering the full multi-table participant set. Never expose `checkpointed_lsn` inside an incomplete cancellation group.
4. **Three Strictly Ordered Monotonic Frontiers**:
   $$\text{feedback\_lsn} \;\le\; \text{checkpointed\_lsn} \;\le\; \text{candidate\_lsn}$$
   - `candidate_lsn`: greatest `end_lsn` of a contiguous sealed prefix `[1..k]` in `ObligationLog` with zero unresolved obligations.
   - `checkpointed_lsn`: greatest `candidate_lsn` durably committed to `CheckpointRoot` (§2.2).
   - `feedback_lsn`: last `checkpointed_lsn` transmitted to PostgreSQL.
   - **Publication Rule**: The independent Timed Heartbeat Writer (§4.2) reads **ONLY** `checkpointed_lsn`, updated **exclusively** inside the successful `CheckpointRoot` CAS completion path, fenced by `(checkpoint_version, writer_epoch)`. Any detected backward hole below `checkpointed_lsn` is a fatal halt—never clamped.
   - **Scheduling & Idle Barriers**: Flush urgency uses `oldest_uncovered_end_lsn(table)` (not last snapshot LSN), reevaluated on no-op commits and periodic idle verified progress barriers (`pg_logical_emit_message`).

### 2.2 Write-Ahead Publication Protocol & Fixed-Size Sharded CAS Checkpoint

To eliminate Catalog-vs-Checkpoint crash windows, $O(\text{table\_files})$ dictionary rewrites, AND unbounded root growth as table/intent counts scale, recovery storage uses a **fixed-size (< 4 KiB) CAS-protected `CheckpointRoot`** referencing **immutable, content-addressed, sharded manifests** in a separately authorized protected object-store prefix (outside Iceberg table GC), using conditional S3 `PutObject` (`If-Match: <etag>` / `If-None-Match: *`) added to `postberg-iceberg/src/store.rs` with explicit ETag tracking and `409`/`412` handling:

```text
CheckpointRoot (fixed-size < 4 KiB JSON, conditional PutObject If-Match=<etag>) {
  checkpoint_version: u64,
  transition_id: Uuid,
  transition_digest: [u8; 32],
  writer_instance_id: Uuid,
  writer_epoch: u64,
  gc_epoch: u64,                        // monotonic GC acquisition barrier (§3.5)
  slot_incarnation_sha256: [u8; 32],    // deterministic key: <prefix>/slot/<hex>.json
  checkpointed_lsn: Lsn,
  table_manifest_sha256: [u8; 32],      // deterministic key: <prefix>/tables/<hex>.bin
  intent_manifest_sha256: [u8; 32],     // deterministic key: <prefix>/intents/<hex>.bin
  lease_manifest_sha256: [u8; 32],      // deterministic key: <prefix>/leases/<hex>.bin
}
```
*(All manifest references are fixed-length 32-byte `sha256` content hashes mapped deterministically under the validated bounded store prefix, mathematically guaranteeing `CheckpointRoot < 4 KiB` regardless of table or intent count!)*

**Complete Durable Replication Binding (Per Table Generation)**: Every entry in `table_manifest` is keyed by `(table_binding_id, destination_generation)` and persists the full contract:
- `source_relation_incarnation` (`source_system_id`, `database_oid`, `table_oid`, partition-topology generation), `membership_epoch`,
- `destination_catalog_id`, `table_uuid`, **`target_ref`** (e.g., `main` — NEVER keyed by `table_uuid` alone, so silently switching config to another branch pointing at the same snapshot fails closed unless transitioned durably!), `destination_generation`, `activation_id`,
- `last_snapshot_id`, `last_published_batch_id`, `covered_through_lsn`, `last_data_lsn`, `schema_generation`, `reset_generation`, `dict_generation`, `dict_manifest_uri` + `sha256` (periodically compacted immutable base+delta segments, bounding metadata history and full recovery time), and `partial_coverage_descriptor` (§5.5).
During dual-generation resynchronization (§5.5), **both** live `G1` and replacement `G2` have independent generation records inside `table_manifest` (even when sharing one `table_uuid`!).

**7-Step Write-Ahead Publication Protocol (Recoverable & Progress-Safe Across Local Disk Loss)**:
1. **Acquire Staging Lease (`gc_epoch`)**: Register staging lease in `lease_manifest` via `CheckpointRoot` CAS **before uploading the first staged object** (§3.5).
2. **Persist Immutable Replayable `PREPARED` Intent**: After staging uploads finish and before any Iceberg Catalog POST, write checksummed `intents/<intent_id>.json` and add it to `intent_manifest` via `CheckpointRoot` CAS, binding: `intent_id`, `writer_instance_id`, `writer_epoch`, `source_lineage`, full replication binding (`destination_catalog_id`, `table_uuid`, `target_ref`, `destination_generation`), `expected_parent_snapshot_id`, `proposed_snapshot_id`, `predecessor_batch_id`, **`successor_batch_id`**, **`exact_replayable_commit_request`**, `successor_transition_digest`, `covered_commit_seqs`, `table_coverage_interval`, `cancellation_certs`, `schema_gen`, `reset_gen`, `dict_gen`, `backfill_transition`, and `staged_object_uris`.
3. **Iceberg Catalog POST**: Commit snapshot embedding `postberg.intent_id` and `postberg.intent_digest`, asserting full REST requirements (`assert-table-uuid`, `assert-ref-snapshot-id`, `assert-current-schema-id`, `assert-default-spec-id`, `assert-default-sort-order-id`, `assert-last-assigned-field-id`, `assert-last-assigned-partition-id`) plus client-side format/lineage/DV-reference validation.
4. **Conclusive Outcome Resolution (`COMMITTED` / `REJECTED` / `UNKNOWN`)**:
   - `200 OK` → `COMMITTED`.
   - Definitive `4xx` rejection → `REJECTED`.
   - Ambiguous outcome (timeout / `5xx`) or crash after `PREPARED`:
     - **Never infer `REJECTED` from a single negative read or solely from a later ref transition!**
     - Resolve **`COMMITTED`** iff `(intent_id, intent_digest)` appears in current ancestry.
     - Resolve **`REJECTED`** **only** when BOTH hold: (a) **no outstanding execution can subsequently succeed** AND (b) **the operation did not previously succeed** (proven by catalog idempotency rejection, complete retained ancestry back to `expected_parent_snapshot_id` without `intent_id` plus a competing direct CAS from `expected_parent_snapshot_id` under a no-rollback contract, or conclusive fencing drain).
     - **Crash-Before-POST Liveness (Healthy Single-Writer Catalog)**: If a new fenced writer finds `expected_parent_snapshot_id` is STILL current after all prior-epoch downstream operations are fenced/drained, recovery **reissues the exact identical immutable conditional proposal** (`exact_replayable_commit_request`, idempotent on `(expected_parent_snapshot_id, proposed_snapshot_id, intent_id)`) — OR executes a dedicated fenced parent transition — guaranteeing liveness without risking duplicate commits!
     - If intermediate history between `expected_parent_snapshot_id` and current head has expired (`S10 → S11 → S12` with `S11` expired), classify as **`UNKNOWN`**, triggering reconciliation or resnapshot (never `REJECTED`!). Until proven `REJECTED`, staged objects stay pinned in the active intent lease.
5. **Write Dictionary Delta Segment & Install Index Generation**: Persist immutable dictionary delta segment and install atomic `LsmPkIndex` batch bound to `(table_uuid, dict_gen, proposed_snapshot_id)`.
6. **CAS `CheckpointRoot` Forward (With Idempotent Supersession & Rebase)**: Atomically update `table_manifest` (recording `successor_batch_id`, coverage, dictionary, backfill state), retire `intent_id` from `intent_manifest`, release staging lease, and advance `checkpointed_lsn`. On ambiguous S3 CAS (`timeout` / `412` after lost `200 OK`): read back current `CheckpointRoot` and its `table_manifest`—if `(transition_id, transition_digest)` OR our table's `(successor_batch_id, successor_transition_digest)` is already installed (even if an unrelated table's CAS superseded the root in the meantime!), treat as already succeeded; otherwise, **only** if `writer_epoch` and our table's `predecessor_batch_id` still match, **rebase** our table transition cleanly onto the new root ETag without losing unrelated intents or coverage (prohibiting rebase on writer-epoch or predecessor mismatch!).
7. **Publish `checkpointed_lsn`** to the Timed Heartbeat Writer exclusively on successful `CheckpointRoot` CAS.

**Owned Slot Incarnation & Bidirectional Reconciliation**:
- Postberg owns slot creation inside `SlotIncarnationRecord` (`slot_name`, `creation_consistent_point_lsn`, `created_at`, `source_system_id`, `database_oid`, `plugin`, `publication_name`, `publication_epoch`, `timeline_id`, `timeline_divergence_lsn`) and prohibits unmanaged slot drop/recreate or manual advancement.
- On startup, validate complete source & destination bindings (`target_ref` included!) and compare `pg_replication_slots.confirmed_flush_lsn` against both `checkpointed_lsn` and per-table coverage: `confirmed_flush_lsn <= checkpointed_lsn` permits verified replay & deduplication (refreshing decoder `Relation` cache without rolling back durable schema); unexplained `confirmed_flush_lsn > checkpointed_lsn`, unknown slot incarnation, or divergent timeline fails closed and requires rebootstrap. *(Document reduced lineage guarantees if a managed PG environment prevents Postberg-owned slot lifecycle auditing.)*

### 2.3 Double-Buffered MemTables, Spilled Huge-Tx Consolidation, and Ordered Batch Publication

- **Triggers** (evaluated strictly on complete commit boundaries): size (`16 MiB`), freshness (`2000 ms`), WAL-retention (`256 MiB`), or memory-pressure freeze of largest `active` MemTables.
- **Spilled Huge-Transaction Consolidation**: Maintain a spillable transaction-local overlay in `spool_dir` recording operation order, old/new identity, per-column TOAST provenance, tombstones, and reset barriers. Before Iceberg attachment, execute a bounded external **consolidation pass** producing net sorted Parquet runs (zero duplicate/resurrected keys, or validated masks for every superseded staged position) and reserve atomic commit credits for metadata + index transition. All effects of one commit on one table publish in **one atomic Iceberg snapshot**; no trigger—including `RED`—may cut a visible transaction.
- **Strict Predecessor Ordering**: Parallel uploads may complete out of order, **but** inside the Publication Coordinator a batch may enter commit **only** when `batch.predecessor_batch_id == current_published_batch_id`.

### 2.4 Cross-Buffer TOAST (`V::Unchanged`) Resolution Before Folding

Resolve every `V::Unchanged` column **per field, keyed by exact old canonical PK (`old_pk`), BEFORE computing `key(new)`, destructive folding, or rekey splitting** (supporting externally stored unchanged `text` PKs):
1. Valid `REPLICA IDENTITY FULL` old tuple (never key-only `K` null placeholders),
2. Spillable transaction-local overlay,
3. Current `active` MemTable and staged-but-uncommitted backfill prefix accumulator (§5.5),
4. `frozen` batches newest-to-oldest,
5. Coherent committed index + S3 Parquet view pinned to current committed snapshot generation (verifying PK equality and live unmasked physical position).
Tombstones and `TRUNCATE` barriers halt fallback immediately; ops behind a spilled committing predecessor queue with `old_pk` for serial resolution upon predecessor publication.

### 2.5 Immutable Generation Barriers & Honest PostgreSQL DDL Contract

- **Generation Barriers**: Each `FrozenBatch` carries immutable `(schema_generation, reset_generation, field_id_map, ordered_effects, affected_oids)`. `TRUNCATE` and schema evolution drain prior complete commits, invalidate older-generation compactions/caches, emit explicit `DELETED` manifest entries (§3.3) clearing pre-truncate files atomically per table while preserving post-truncate inserts under `reset_generation + 1`, and atomically switch `LsmPkIndex` generation.
- **Honest DDL Contract**: Live `pg_attribute` queries cannot reconstruct historical column incarnations or `atthasmissing`/`attmissingval` after `DROP DEFAULT`. Therefore:
  - **Mode A (Coordinated Schema Journal)**: DDL executes through a commit-ordered schema journal recording `(attnum, attname, atttypid, atttypmod, atthasmissing, attmissingval)` bound to a proven `schema_epoch`.
  - **Mode B (Default Uncoordinated RDS — Strict Freeze / Fail-Closed)**: Freeze non-trivial DDL during replication; allow only verified trailing nullable `ADD COLUMN` without default/missing values when catalog matches wire signature; **fail closed and require resnapshot** on any unproven evolution (drop+re-add, rename, `atthasmissing` default, type/PK change, or disappeared/renamed OID). Mixed-schema transactions either project into one proven final schema or halt before publication.

### 2.6 Typed Disk Spool for Regular & Streamed Transactions

Below `tx_spool_threshold_bytes` (`8 MiB`), keep in RAM; at `8 MiB` (or on `StreamStart`/pressure), write a self-describing typed frame log in `spool_dir` (flushing buffered RAM events first in order):
`{ frame_kind: Regular | Streamed, stream_generation, xid, subxid, rel_epoch, payload_len, raw_bytes }`.
Track interleaved `StreamStart`/`StreamStop`/`StreamCommit`/`StreamAbort` (discarding only `subxid` frames on subtransaction abort, full spool on top-level abort). Only `Commit`/`StreamCommit` replays surviving frames (with the matching decoder!) into the Sequencer. Poison and discard all partial in-memory state on any replay error. Spools are non-durable scratch (never advance `checkpointed_lsn`; abandoned on disconnect/crash).

---

## 3. Publication Coordination, Streaming Compaction, External Reconciliation, and Reachability GC

### 3.1 Per-Table Publication Coordinator, Cursor Separation, and Job Isolation

Every table has a single **Table Publication Coordinator** serializing:
$$\text{Predecessor & Head Validation} \;\longrightarrow\; \text{PREPARED Intent} \;\longrightarrow\; \text{Catalog Commit & Conclusive Resolution} \;\longrightarrow\; \text{Index Gen & Root CAS} \;\longrightarrow\; \text{Active Job Delta Fan-Out}$$
Heavy work runs concurrently off the Coordinator lock across tables.

- The runtime allows **at most 1 active compaction job per table** (cross-table parallel), keyed by unpredictable `job_token: Uuid` leasing disjoint input `file_id`s.
- **Full Input Descriptor + Delete Fingerprint Capture**: At job planning (`planning_cursor`), record each input's `(file_id, path, data_seq, file_seq, effective_delete_fingerprint)`. Any external reconciliation (§3.4) immediately **invalidates** active compaction jobs (or incorporates every proven physical delete transition, aborting on changed `data_seq`, target identity, unexplained unmasking, or unproven equivalence). Apply the same parent-dependent validation to CDC DVs targeting surviving files.
- **Separate `planning_cursor` vs `installation_cursor`**: Under the Coordinator, prove the transition from `planning_cursor` to `current_head`, freeze the delta-log high-water mark, translate **every** intervening delta delete through `RowRemapTable`, union masks on untouched files, retain concurrent files (`D`), build fresh parent-dependent DV + manifests, and **CAS the index generation against `current_head` (`installation_cursor`)**. Audit individual row-location CAS misses strictly against proven frozen delta-log entries; any unexplained miss halts publication and triggers reconciliation. Stale CDC flush DVs targeting retired files are never reused.

### 3.2 Feasible Tiered Whole-File Compaction, Oversized-File Rewrites, and Computable Debt

Track per-file metadata (`file_bytes`, `total_rows`, exact per-target `deleted_rows`, `dead_ratio`, `min_pk`, `max_pk`, `tier ∈ {L0, L1, L2}`, `overlap_group`). Let $d(k) = |\{i \in L_2 : k \in [\text{min\_pk}_i, \text{max\_pk}_i]\}|$ be the L2 overlap depth at key $k$ under `pk_codec_version = 1` (closed intervals), and define the exact excess overlapping file-pair count:
$$P_{\text{overlap}} = \sum_{i < j \in L_2} \mathbb{1}\!\left([\text{min\_pk}_i, \text{max\_pk}_i] \cap [\text{min\_pk}_j, \text{max\_pk}_j] \neq \emptyset \;\land\; \max_{k \in I_i \cap I_j} d(k) > G_{\max}\right)$$
Define the explicit **computable lexicographic debt tuple**:
$$\text{Debt}(T) = \big(\text{oversized\_files},\; \text{dead\_bytes}_{\ge 25\%},\; |L_0|,\; P_{\text{overlap}},\; |L_1|\big)$$

| Class | Trigger | Feasible Input Selection (**Whole-File Only**) | Output | Debt Measure Strictly Decreased |
|---|---|---|---|---|
| **Class O (Oversized Split/Rewrite — Every Tier)** | Any single file `> 256 MiB` (e.g., externally imported `512 MiB` L2 file with 30% deletes, or oversized L0) | Single file (`K = 1`, `<= 8 MiB` RAM streaming!) | `0..M` clean PK-sorted files (`<= 256 MiB` each) | Strictly decreases `oversized_files` (and `dead_bytes`) |
| **Class A (L0 Minor)** | `count(L0) >= 8` OR `sum(L0_bytes) >= 64 MiB` | (1) Single L0 file in `[32, 256] MiB` → **metadata-only promotion** to L1; (2) Otherwise greedy oldest `2..K` L0 files (`<= 128 MiB`, `K >= 2`) | `0..M` PK-sorted L1 files (`<= 128 MiB`) | Strictly decreases `|L_0|` |
| **Class B (Delete Pressure)** | Any `<= 256 MiB` L1/L2 file with `dead_ratio >= 0.25` OR `dv_count >= 64` | `1..K` dirty whole file(s) within `256 MiB` cap (+ small overlapping L0s if within cap) | `0..M` clean files (`dead_ratio = 0`) | Strictly decreases `dead_bytes` / DV count |
| **Class C (Overlap & L1→L2 Reduction)** | `count(L1) >= 8` OR `>= 4` overlapping L1 files OR $P_{\text{overlap}} > 0$ (`> G_max = 4` overlapping L2 files at a key) | (a) If overlapping cluster `<= 512 MiB`: single streaming K-way whole-file merge into non-overlapping `<= 256 MiB` L2 files; (b) If overlapping cluster `> 512 MiB` (e.g., 6×100 MiB L2 files on the same hot range): **Atomic Composite Job** — keep preparatory range-partitioned splits **private** in `spool_dir` / staged prefix under the job's staging lease (never publishing intermediate Iceberg snapshots!), merge each disjoint sub-range with bounded `K`-way RAM into non-overlapping `<= 256 MiB` L2 outputs, and commit **one atomic Iceberg `replace` snapshot** only after verifying `Debt(T)` strictly decreases! | `0..M` non-overlapping PK-sorted L2 files (`<= 256 MiB`) | Strictly decreases $P_{\text{overlap}}$ (to `0` on the rewritten cluster!) or `|L_1|` in the published lexicographic `Debt(T)` |

All manual and scheduled rewrites must strictly decrease the primary debt
tuple. Only sparse Class B consolidation triggered by at least 64 delete
descriptors may tie on primary debt, and only if the total number of
distinct live delete descriptors strictly decreases. Count a shared position
object once and each Puffin blob once by exact path and offset, including
newly remapped delta masks. Discard a private output if intervening CDC
invalidates this test.

**Schedulability & Bounded-Memory Streaming Remap**: Every triggered state has a legal feasible job (including `K=1` Class O for oversized files on any tier, `0`-output deletion for 100% dead files, metadata-only promotion for `[32, 256] MiB` L0s, and deterministic capacity stop if memory credits cannot admit even `K=2` streams or an unshrinkable hot overlap exceeds configured limits). Priority scoring adds `+0.1/min` fairness aging plus a periodic reserved slot for Class O/B/C and cold tables.
- Cap `K <= floor(compaction_credit_bytes / per_stream_buffer_bytes)` (e.g., `K <= 16 × 2 MiB = 32 MiB <= 64 MiB`).
- Verify PK monotonicity under `pk_codec_version = 1`; externally sort unsorted foreign inputs (binpack/Z-order) in `spool_dir` carrying immutable `(source_gen, file_id, physical_pos)` per row; reject duplicate live PKs.
- Externally sort remap entries `(source_gen, file_id, physical_pos) → (output_token, new_physical_pos)` by `(source_gen, file_id, physical_pos)` before RLE compression (merging only consecutive source & destination positions with identical file IDs), spillable to `spool_dir`, validating a 1:1 bijection over all base-live rows.

### 3.3 Iceberg Manifests, Executable Delete Applicability, and 3-Level v3 Row Lineage

1. **Manifests & Independent Sequences**: Emit `status = DELETED (2)` entries carrying removing `snapshot_id`, original `data_sequence_number`, original `file_sequence_number`, original `first_row_id`, and exact `deleted_files_count` / `deleted_rows_count`. Preserve independent data/file sequences on imported files. Shard manifests incrementally while accounting for per-snapshot manifest-list rewrite cost.
2. **Executable Iceberg Delete Scan-Planning Rules**:
   - **v2 Position Delete**: Matching target path (when specified), matching partition/spec, **`data_seq <= delete_seq`**, subject to v3 DV precedence. Read shared v2 delete file once per batch/job; retain until zero targets reference it; track exact per-target cardinality.
   - **v3 Puffin DV**: Exact referenced data path, matching partition/spec, **`data_seq <= dv_seq`**. Consolidate prior positional masks into one DV per target; validate Puffin footer offset, length, referenced path, cardinality, checksum, and position bounds; forbid emitting new v2 position deletes on v3 tables; remove obsolete DV manifest entries when target disappears.
   - **Equality Delete**: Matching partition/spec (or unpartitioned global), **`data_seq < delete_seq`** (strict `<`). Fail closed until full evaluation (including fields dropped from current schema) is implemented.
3. **3-Level Iceberg v3 Row Lineage Allocation**:
   - **Level 1 (Snapshot)**: Assign snapshot `first-row-id` from table `next-row-id` on every commit attempt (recomputed on retry, serialized table-wide across all refs).
   - **Level 2 (Manifest List)**: Preserve existing manifest assignments and allocate missing ranges across unassigned manifests in actual manifest-list order (covering v2→v3 upgrades).
   - **Level 3 (Manifest Entries)**: Allocate across every unassigned `EXISTING` and `ADDED` data file in actual manifest emission order (`added-rows` set as safe upper bound; lineage columns resolved by Iceberg field ID).
   - Pure `replace` rewrites preserve both `_row_id` and `_last_updated_sequence_number`; default v0.2 CDC updates use physical delete+insert semantics (explicitly documented; optional update-preserving mode retains `_row_id` on genuine updates while allocating fresh IDs on delete+reinsert).

### 3.4 External Compactor Ownership, Raw Iceberg Reader, and Symmetric Layer 3 Reconciliation

- **Standard Iceberg Reader & Lossless File Identity**: Parse standard Iceberg metadata, `refs`, parent chains, manifest lists, and data/delete manifests without private `*.state.json`. Maintain lossless, scheme-aware exact manifest paths (NEVER lossy URI normalization—on S3 `data/a//b.parquet != data/a/b.parquet`!), bound to `(table_uuid, dict_generation)` with monotonic `u32` high-water allocator (checking `u32::MAX` bounds on `file_id` and `row_pos`, fencing all active jobs before switching `dict_generation`, persisting immutable dictionary segments atomically). Import foreign metadata verbatim.
- **Layer 1 — Postberg-Owned Compaction & Honest AWS S3 Tables Governance (Default)**:
  - **Honest AWS Quiescence Contract**: AWS `GetTableMaintenanceJobStatus` reports only `{ Not_Yet_Run, Successful, Failed, Disabled }` — it exposes **NO `Running` state** and no cancellation acknowledgment, and AWS documents disabling unreferenced-file removal leaves in-progress jobs unaffected! Therefore polling job status **cannot** prove quiescence after disabling managed maintenance on an already-active table!
  - Postberg therefore requires one of: (a) **Table/bucket created under enforced maintenance exclusion from inception** (locked by IAM policy against drift), OR (b) **Verified administrative cutover / documented service-side drain window** before assuming exclusive retention ownership, OR (c) **Fail closed** whenever retention quiescence cannot be established! Explicitly state that Layer 3 reconciliation never substitutes for retention ownership.
  - **AWS S3 Tables Compatibility Matrix**: Supports Iceberg v3 DVs & Row Lineage; **excludes `Fixed` types from managed compaction** (Postberg maps PG `UUID` to `fixed[16]`, so reject AWS managed compaction on `fixed` schemas under both v2 and v3!); user-defined branches/tags break managed snapshot management; `RenameTable` does not support atomic overwrite; generic S3 `list`/`delete` requires separate explicit grants.
- **Layer 2 — Enforced Hot/Cold Partition Isolation (Optional)**: Only on truly partitioned/separate tables with enforced immutability of cold partitions.
- **Layer 3 — Segmented Symmetric Live-Row Reconciliation (Trusted External `replace` Only)**:
  1. Walk actual `parent-snapshot-id` chain from proven anchor `S_anchor` to `S_head`.
  2. **Advance Logical Anchor Through Own Commits First** (via durable intents!) before validating external equivalence.
  3. **Validate Each Maximal Contiguous Segment of Trusted External `replace` Commits Independently**: Fail closed & quarantine on unauthorized `append`/`overwrite`/`delete`, rollback, divergence, dropped concurrent file (`D`), or lost mask.
  4. **Symmetric Affected Scopes**:
     - `old_scope = removed_files ∪ surviving_files_with_changed_delete_applicability`
     - `new_scope = added_files   ∪ surviving_files_with_changed_delete_applicability`
     Compute logical live sets at original physical positions (covering delete-only rewrites, shared deletes, partition specs, Puffin blobs). Verify PK uniqueness, exact bijection, zero unaffected collisions, and bidirectional `LsmPkIndex` parity. *(Requires trusted compactor contract; untrusted writers require optional full-row hash / lineage mode or halt.)*
  5. **Expired History / Lost NVMe Fallback**: Rebuild `LsmPkIndex` from `S_head` **only if** `CheckpointRoot` + immutable manifests/intents independently prove `(table_uuid, target_ref, S_head)` ancestry and coverage; otherwise fence and resnapshot from PG.

### 3.5 Single-Owner Reachability GC, Catalog Snapshot Retention, and Race-Free `gc_epoch` Leases

- **Catalog-Owned Retention (`retention_owner = "catalog"`)**:
  - **Snapshot Expiration & Remaining-Headroom Boundary**: Catalog snapshot expiration can mark objects noncurrent **immediately** once their last snapshot reference disappears—independently of unreferenced-file removal age! Therefore evaluate the **guaranteed remaining retention headroom at reader/job acquisition** (accounting for current snapshot age, commit rate, `max_snapshot_age_hours`, `min_snapshots_to_keep`, and expected consumer lifetime) so it strictly exceeds ALL active readers, uncertain commits, reconciliation anchors, resynchronization generations, and compaction jobs—plus bounding complete stage-to-definitive-outcome lifetime strictly below unreferenced-file removal! If either boundary cannot be proven at acquisition, fail closed (disable conflicting catalog maintenance or prohibit the affected operation).
- **Postberg-Owned GC (`retention_owner = "postberg"`) — Consistent Sweep Protection Invariant**:
  - Requires verified object `list`/`delete` permissions (`iceberg/store.rs`) and proven retention exclusivity (§3.4).
  - Staging leases MUST be registered in `lease_manifest` **before the first object upload**; reader leases MUST be acquired **before relying on snapshot contents**; every lease binds to immutable `(object_id / snapshot_id, table_uuid, generation, gc_epoch)`.
  - To prevent a sweep from missing an object whose protection transfers from `lease_manifest`/`intent_manifest` into an Iceberg snapshot mid-sweep (`S10 → S11` followed by lease retirement), enforce the **Conservative Sweep Protection Invariant**:
    $$\text{ProtectedAtSweepStart} \;\cup\; \text{ReachableCatalogObjects} \;\cup\; \text{NewlyProtectedObjects} \;\subseteq\; \text{SweepMarkSet}$$
  - **7-Step Linearized Sweep Protocol**:
    1. CAS `CheckpointRoot` into sweeping `gc_epoch += 1` and **retain the exact immutable root returned by that transition**.
    2. Trace EVERY object protected by that initial root's `lease_manifest`, `intent_manifest`, and recovery anchors (`ProtectedAtSweepStart`) and **preserve this entire initial protection set throughout the sweep even if any lease or intent is retired mid-sweep**!
    3. Capture Iceberg catalog reachability (all retained snapshots across all refs + shared delete / multi-blob Puffin objects) **after** establishing `ProtectedAtSweepStart` (`ReachableCatalogObjects`).
    4. Capture/exclude all subsequent registrations and publication transitions (`NewlyProtectedObjects`).
    5. Revalidate any additional roots and exclude unsafe concurrent changes before deletion.
    6. Delete ONLY objects strictly outside `SweepMarkSet` (never reusing swept object identities!).
    7. Release the sweeping epoch only after physical deletes complete or are conclusively abandoned.
- **Destination Ownership Rule**: Replacement/backfill files published into a table MUST reside inside that destination table's own storage prefix before publication.

---

## 4. Resource Admission, Dependency-Aware Liveness, and Physical Quotas

### 4.1 Orthogonal Controllers, Transitive Closure, and Aggregate Open-XID Exhaustion

1. **Local Resource Controller (`MEM_DISK`: `GREEN`/`YELLOW`/`ORANGE`/`RED`)**: Driven by credited + RSS/cgroup memory and local mount free bytes/inodes with `10%` hysteresis (`60%/50%`, `78%/68%`, `>= 90%` or free `< 10%` → exit `< 80%` and free `>= 15%`).
2. **WAL-Lag & Physical-Storage Controller (`WAL_LAG`: `NORMAL`/`ELEVATED`/`CRITICAL`)**: NEVER pauses WAL reads! Under `ELEVATED`/`CRITICAL`, sheds non-essential background work and schedules the **transitive dependency closure** of the oldest blocking obligation (prior frozen batches, pending unknown-outcome intent resolution, required index rebuilds, active backfill window closure, and control/checkpoint CAS), reserving dedicated control & intent-resolution permits.
3. **Aggregate Streamed-XID & Progress Watchdogs**: Watch sealed obligations, **aggregate open streamed XIDs** (e.g., XID A `6 GiB` + XID B `6 GiB` > `10 GiB` spool, even with zero sealed obligations!), pending backfill markers, and **repeated replay without frontier progress**. Reserve capacity for transaction completion and control frames where feasible; when either a single transaction OR the aggregate interleaved working set is deterministically unserviceable, **stop deterministically** with a diagnostic reporting required spool footprint, blocking XIDs, and WAL headroom instead of looping disconnect/replay!

### 4.2 Independent Timed PG Heartbeat Writer & Bounded Frame Receiver

- Dedicated **Timed Heartbeat Writer** sends `StandbyStatusUpdate(checkpointed_lsn)` every `2s` with bounded write deadlines and reconnect, decoupled from CPU, index, and HTTP I/O, reading **only** `checkpointed_lsn` (§2.1).
- On receive, **reserve memory credits BEFORE allocating or decompressing each PG backend frame** (`crates/postberg-pg/src/client.rs` enforces `max_wire_frame_bytes` before allocation, taking a bounded streaming path or deterministic stop for oversize frames). Keep a pinned frame parser and bounded reserved drain/spool budget; never skip payload bytes to reach keepalives; if `MEM_DISK == RED` fills the drain budget, deliberately disconnect, drain to S3/index, and reconnect cleanly (subject to the repeated-replay no-progress detector above!).

### 4.3 True PostgreSQL WAL & Physical Storage Headroom Monitoring

Poll every `5s` (`2s` under load), version-gated PG 14–17: `restart_lsn` distance (true retained WAL), `confirmed_flush_lsn` distance, `wal_status`, `safe_wal_size` (treating `NULL` as unlimited slot limit OR lost slot—never infinite disk!), `xmin`, `catalog_xmin`, `invalidation_reason`, **actual DB physical free storage** (OS stats / RDS `FreeStorageSpace` alarms), peak observed WAL rate (including non-publication DBs), and oldest active/prepared xacts → $\min(\text{slot\_limit\_TTE}, \text{physical\_disk\_TTE})$. Detect slot invalidation before resuming; never skip a WAL gap to rescue a slot.

### 4.4 Full-Lifecycle Peak Memory Credits & 15% Closure Drain Pool

Reserve peak credits **before admission**:
- Active + frozen MemTables (real Rust heap overhead) + retry HTTP/TLS bodies + Arrow/Parquet builders & compression (`30%`),
- **Reserved Closure Drain Pool** (`15%`, explicitly available to service the **entire transitive dependency closure** of the oldest blocking obligation under `RED`, including intent resolution, reconciliation, index install, and checkpoint CAS!),
- Compaction merge & spillable remap pool (`20%`, dynamically capping `K`),
- Backfill staging & spillable override pool (`10%`),
- `LsmPkIndex` block cache & write buffers (`20%`),
- Control structures (`5%`: compactable `ObligationLog`, tx overlays, delta logs, marker queues, manifest serialization—all capped & spillable).
Bound batches by rows AND bytes; support streaming jumbo rows up to `max_row_bytes` (`64 MiB`) and fail closed above it; reconcile against RSS / cgroup `memory.current` every `1s`.

### 4.5 Aggregate Index Budgets, Explicit `spool_dir`, and Deadlock-Free S3 AIMD

- Aggregate `LsmPkIndex` limits (shared cache, write-buffer ceiling, staging slots, L0 stall/halt caps) on a **dedicated blocking thread pool** off the socket/heartbeat loop.
- Explicit `spool_dir` on a known mount (never implicit `/tmp` tmpfs) with free-byte/inode reserves and open XID/FD/byte quotas. Run large resets/truncates/repairs in bounded streaming batches under an inactive index generation + atomic cursor switch.
- **Deadlock-Free S3 AIMD**: Halve concurrency (floor `2`) on `503`/`429` for **future admissions only**, release permits **before** backoff sleep, separate permit pools for data PUTs vs nested PUTs / credential refresh / catalog control calls, enforce per-request deadlines, separate idempotent PUT retries from unknown-outcome resolution, recover `+1` per `30s` throttle-free sustained rate.

---

## 5. Formally Fenced Online Resumable Backfill & Dual-Generation Activation

### 5.1 Strict Source Equivalence, Replica Identity, Relation Scope, and Permanent SyncRep Exclusion

Before activating any table generation (and enforced continuously across schema/partition epochs), verify on the exact primary (rejecting hot standbys!):
1. **Immediate Non-Deferrable PK & Valid Replica Identity**:
   - Verify `pg_index.indisprimary AND indisvalid AND indisunique AND indimmediate` (rejecting deferrable PK swaps!). Extract strictly the **first `indnkeyatts`** columns from `pg_index.indkey` (excluding `INCLUDE` columns), never letting `REPLICA IDENTITY FULL`'s wire bitmap override the PK.
   - Admit **only** `REPLICA IDENTITY FULL` OR a verified replica identity (`DEFAULT` on PK, or `USING INDEX` on the exact canonical PK index) guaranteeing the complete old canonical PK is emitted whenever any PK column changes. **Reject `REPLICA IDENTITY NOTHING` and any alternate `USING INDEX <other_unique_index>`!** Require `REPLICA IDENTITY FULL` for tables with TOAST-eligible columns where PK updates can occur during online backfill.
2. **Relation Scope, Inheritance, Partitioning, and Generated Columns**:
   - **Traditional Inheritance**: Reject traditional non-partitioned inheritance (`pg_inherits` children/parents) so SQL scans and `ONLY` publication streams never diverge!
   - **Declarative Partitioning**: Support single-level partitioning with `publish_via_partition_root = true` targeting the root ONLY under an **enforceable contract requiring that EVERY permitted truncation affecting ANY replicated partition includes the replicated root relation itself in PostgreSQL's effective truncation relation set** and produces its corresponding published root reset—prohibiting **all** direct partition truncations regardless of how many leaves the statement covers (including truncating all leaves together without naming the root, truncating the sole leaf of a single-leaf root, any intermediate sub-partition if multilevel partitioning is ever enabled, and cascading `TRUNCATE` paths; enforced via revoked `TRUNCATE` privileges on partitions, controlled execution paths, or relation-level `BEFORE TRUNCATE` triggers, since PostgreSQL event triggers do NOT intercept `TRUNCATE`!) plus blocking populated `ATTACH PARTITION` (or gating via rescan barriers), persisting partition-topology generation. **Reject multilevel (sub-partitioned) hierarchies outright in v0.2**, and **reject root materialization over `publish_via_partition_root = false` leaf publications** until full leaf-to-destination mapping, leaf-scoped reset/routing, global PK uniqueness, and per-leaf replica-identity validation exist!
   - **Generated Columns**: Reject `GENERATED ALWAYS AS (...) STORED` primary keys and unsupported generated-column projections (omitted from PG 14–17 `pgoutput`!).
3. **Continuous Publication & RLS Parity**: Version-gate PG 14 (`pg_publication`/`pg_publication_rel`) vs PG 15–17 (`pg_publication_tables`) for all-column, unfiltered `INSERT/UPDATE/DELETE/TRUNCATE` coverage and zero RLS divergence (`relrowsecurity = false` or `BYPASSRLS` without `FORCE RLS`). Enforce publication/topology governance (dedicated locked publication; changes gated via generation barrier + rescan). Register routing BEFORE backfill and wait for a clean fence past all pre-registration open streamed XIDs.
4. **Permanent SyncRep Exclusion**: Require enforced exclusion of Postberg's `application_name` from **all** `synchronous_standby_names` candidate sets (including wildcard `*` rules!), validate the live walsender by `(pid, slot_name)`, reject `sync`, `quorum`, AND **`potential`** states in `pg_stat_replication`, and continuously monitor config reloads / `pg_stat_replication` throughout backfill (aborting active fences immediately if Postberg enters any synchronous candidate set!). Verify `pg_logical_emit_message` privilege and real delivery.

### 5.2 Explicit Codec-v1 Allowlist (`pk_codec_version = 1`) & Consistent-Snapshot Handoff

- **Strict Type & Operator-Class Allowlist**: Enforce identically across online backfill, consistent-snapshot ingestion, and recovery:
  - Require `pg_database.encoding == UTF8`.
  - Allowlist for `pk_codec_version = 1`: `int2`, `int4`, `int8`, `uuid`, `bytea`, `date`, `timestamp`, `timestamptz`, and `text`/`varchar` with explicit `COLLATE "C"` and default B-Tree `ASC` operator class.
  - **Explicitly reject** `character(n)` / `bpchar` (OID 1042, whose blank-padded comparison `'a ' < E'a\n'` disagrees with binary UTF-8 order!), custom/non-default operator classes, mismatched sort directions, and nondeterministic equality semantics!
- **RDS Index Prerequisite & Active-Slot Consistent-Snapshot Handoff**:
  - For online watermark backfill on `text`/`varchar` PKs, require a compatible `COLLATE "C"` index (verified via `EXPLAIN` index scan; operator `CREATE INDEX CONCURRENTLY` runbook; never silent full-table sorts!).
  - When a `COLLATE "C"` index cannot be added (or online windows exhaust retries) on an **already-active slot** streaming other tables `A, B`, support three explicit fallbacks:
    1. **Temporary Bootstrap Slot + Ordered Handoff**: Enforce the mandatory applied-state handoff invariant:
       $$\text{State}_C(L_{\text{sync}}) = \text{Snap}_{\text{boot}} \oplus \text{Apply}_C(L_{\text{boot}}, L_{\text{sync}}]$$
       - Register `C` in main slot `S_main`'s routing first; create temporary logical slot `S_boot` exporting `Snap_boot` at `L_boot` and stream `Snap_boot` into `C`'s staging generation `G_boot`.
       - Assign **every** complete transaction affecting `C` in `(L_boot, L_sync]` to **exactly one** responsible catch-up stream (either `S_boot` OR retained `S_main` — never discarding from both!), applying all inserts, updates, deletes, truncates, and schema barriers in exact `end_lsn` order into `G_boot` while `S_main`'s Sequencer pins the obligations / replay source until durable!
       - Atomically CAS `CheckpointRoot` installing `G_boot` with durable **applied** coverage through `L_sync` and transferring ownership of `(L_sync, +∞)` to `S_main`.
       - Drop `S_boot` **only after** that `CheckpointRoot` CAS succeeds! (If `S_boot` disappears prematurely, restart `G_boot` or recover the complete missing interval from the protected `S_main` stream.)
    2. **Explicitly Coordinated Full-Slot Rebootstrap**; OR
    3. **Diagnosed Stop** if RDS slot quotas/permissions prevent both.

### 5.3 MVCC `xid8` Visibility-Fenced Watermark Chunk Protocol

For each chunk `k` starting after **`working_cursor.pk`** (§5.5):
1. **Register Attempt Before Emission**: Generate unpredictable `attempt_token: Uuid` bound to `(table_binding_id, backfill_gen, chunk_k, working_cursor.pk)` in the Sequencer before SQL.
2. **Emit `LOW`**: Non-transactional `pg_logical_emit_message(false, 'postberg.wm', ...)` capturing `low_lsn` (never discard nontransactional `M` frames).
3. **MVCC `xid8` Visibility Fence (Verified Sound for PG 14–17)**:
   - Execute `BEGIN; SELECT pg_current_xact_id(); COMMIT;` on the primary, recording 64-bit `fence_xid: xid8` (never compare raw 32-bit `xid`!).
   - Poll (bounded allocation/tx/poll deadlines up to `fence_timeout_ms = 5s`) until fresh `READ COMMITTED` snapshot satisfies `pg_snapshot_xmin(pg_current_snapshot()) > fence_xid`.
   - Every writer `W` with `WAL-commit(W) < LOW` has `xid8(W) < fence_xid`; once `xmin > fence_xid`, every `xid <= fence_xid` has exited `ProcArray` (committed or aborted, including `SyncRep` writers with empty `xip_list`), so every **pre-`LOW` committed effect** is included. Full equivalence at `HIGH` follows from the `[LOW, HIGH]` override protocol. Under `synchronous_commit = off`, publication requires actual ordered decoding of `HIGH`. Failover/reconnect/timeout/SyncRep-entry aborts the attempt and escalates after bounded retries to §5.2 fallback or diagnosed stop.
4. **Fenced Bounded Chunk `SELECT`**: Enforce `lock_timeout` (`1s`), `statement_timeout` (`5s`), `chunk_max_rows`, and `chunk_max_bytes` while **always admitting at least 1 full row** (streaming jumbo rows so `last_sql_pk` is never undefined). `is_eof = (returned_rows < chunk_max_rows) && !byte_cap_truncated`; `window_high = Finite(last_sql_pk)` if `!is_eof`, else **`PlusInfinity`** (`(working_cursor.pk, +∞)` covering short OR empty final pages). *(Optional fixed `initial_max_pk` mode is excluded from v0.2.)*
5. **Emit `HIGH`** and join decoded `LOW`/`HIGH` markers with SQL results at the single Commit Sequencer regardless of arrival order (holding/spooling post-`LOW` commits until routing installs, dropping stale/duplicate/mismatched tokens).

### 5.4 Permanent Per-Table Routing, Replay-Safe Partial Coverage, and Tombstone Override Algebra

1. **Pre-Split TOAST Resolution & Two-Sided Rekey Routing**: Resolve `V::Unchanged` (including unchanged `text` PKs!) against `old_pk` BEFORE computing `new_pk` or splitting! Fail closed on unresolvable cross-range TOAST without `REPLICA IDENTITY FULL` (never substitute `NULL` or run post-`HIGH` `SELECT`). Split into ordered `(Delete(old_pk), Insert(new_pk, row))` under the same single transaction obligation and route every endpoint permanently (including between windows and post-`HIGH`!):
   - `pk <= working_cursor.pk` → ordered prefix overlay (queued strictly behind any installing cut),
   - `pk ∈ (working_cursor.pk, window_high]` (open window) → `window_override`,
   - `pk > window_high` (or `> working_cursor.pk` between windows when `!complete`) → defer under a durable mandatory future-scan obligation.
2. **Replay-Safe Partial Coverage Descriptor**: Persist inside the table's durable generation record:
   `PartialCoverageDescriptor { materialized_interval: (-∞, committed_pk], materialized_cut_lsn, unmaterialized_interval: (committed_pk, +∞), mandatory_future_scan_obligation: true, reset_generation, membership_epoch }`.
   **Replay Rule (Evaluated BEFORE TOAST Resolution!)**: When replaying a partially materialized transaction after crash/disk-loss (e.g., LSN `100` updates covered key `50` with `V::Unchanged` + inserts future key `500`, `110` deletes `50`, prefix persisted at `120`), suppress every endpoint in `materialized_interval` with `end_lsn <= materialized_cut_lsn` **before** TOAST resolution while preserving `mandatory_future_scan_obligation` for `(committed_pk, +∞)`!
3. **Tombstone-Preserving Spillable `window_override`**: Track `Present(FullRow)` (per-column provenance, reset on `Delete+Insert`) vs explicit **`Absent` tombstone** (never reusing `WriteBuffer`'s `Insert+Delete → cancel`!). `TRUNCATE` in `[LOW, HIGH]` clears pre-truncate `chunk_rows` & overrides; incompatible DDL aborts attempt; merge, re-sort, and verify PK uniqueness at `HIGH`.

### 5.5 Typed Frontiers, Anti-Livelock Bounds, and Dual-Generation Cutover Protocol

Track three dimensionally typed cursors (never comparing `Lsn` with `EncodedPk`):
- `durable_cursor = (committed_pk, committed_cut_lsn)` (persisted atomically with `PartialCoverageDescriptor` & carried forward by every CDC/compaction commit until `complete = true`),
- `working_cursor = (staged_pk, staged_cut_lsn)` (reconciled L2 accumulator participating in live lookups & starting the next chunk scan!),
- `published_cut = (published_pk, published_cut_lsn)`.
Feedback depends strictly on WAL obligations discharged by `durable_cursor.committed_cut_lsn`; crash recovery discards unpublished `working_cursor` and resumes from `durable_cursor`. Support override spill to `spool_dir`, minimum 1-row streaming, end-to-end window deadlines, capped retries / max stall without advancing `durable_cursor`, escalating cleanly to §5.2 fallback or diagnosed stop (releasing only attempt-specific state on cancel).

#### Catalog-Verified Activation & Complete Dual-Generation Cutover Protocol
*(Sequential `renameTable` overwrite is excluded; hidden Iceberg branches remain OFF by default and forbidden when AWS S3 Tables managed snapshot management is enabled.)*
1. **New Empty Table**: Progressive `main` checkpoints (explicit partial-visibility disclosure) OR reader-enforced atomic external pointer / catalog view.
2. **Live Table Resync** (reader-enforced atomic pointer/view CAS, single-table atomic snapshot replacement inside the live table's own `table_uuid` & storage prefix, OR explicit maintenance-window cutover):
   1. **Separate Durable Generation Records**: Before staging `G2`, persist independent generation records `(G1, G2)` in `table_manifest` (each with its own coverage, dictionary, snapshot, and `lease_manifest` GC roots—even when sharing one `table_uuid`!) and pin global feedback to protect BOTH generations' replay requirements!
   2. **Coordinator-Serialized Cutover LSN `K`**: Select `K` inside the Publication Coordinator as a **complete transaction boundary `>=` every irrevocably admitted/frozen `G1` batch** (zero batches straddling `K`!).
   3. **Drain & Catch Up**: Fence new `G1` admissions after `K`, drain all outstanding `G1` intents to completion, catch `G2` up through `K` verifying both coverage records, and freeze post-`K` work.
   4. **Register `PROMOTION_PREPARED` in `intent_manifest`** via `CheckpointRoot` CAS (binding `G1`/`G2` bindings, UUIDs, refs, expected snapshots, `K`, index generations, and exact replayable activation request).
   5. **Execute Activation With Conclusive Unknown-Outcome Rules**: CAS pointer/view/catalog target. On timeout/ambiguity, apply §2.2 step 4 (**NEVER** resume `G1` after a single negative read of an uncertain activation—resolve conclusively via replayable conditional CAS or authoritative target proof!).
   6. **Commit Winning Generation**: CAS `CheckpointRoot` promoting `G2` as active at `K`, install matching index generation, resume strictly after `K`, and retain `G1` until reader & recovery leases drain!

---

## 6. Mandatory Release Gates & Independent Oracles

Every runtime subsystem must pass its independent oracle gate (separate from Postberg's internal `crates/postberg-engine/tests/pipeline.rs` helper) before enabling in production:

| Gate | Mandatory Faults & Counterexamples | Required Result |
|---|---|---|
| **Checkpoint & Intent Recovery** | Crash after staging lease, `PREPARED` **before POST**, Catalog `200 OK`, index install, **lost successful `CheckpointRoot` CAS**, concurrent root updates, and PG feedback — repeated with **local NVMe deleted** | Identical logical state, eventual progress after crash-before-POST, zero duplicate/lost commits |
| **Stale Writer Fence** | Pause old-epoch publisher **after gateway acceptance & downstream forwarding**, then transfer epoch | No old-epoch operation can commit **after** the new epoch becomes effective (accepting either definitive prevention or conclusive completion before transfer) |
| **Unknown Catalog Outcome** | Timeout → negative metadata read → delayed successful POST **followed by external `replace` & expiration of intent snapshot** | Zero duplicate publication; missing-history classifies `UNKNOWN` (never `REJECTED`); zero premature GC |
| **Mixed-Key Cancellation** | Multi-table `A.p` insert+`u`+delete interleaved with in-flight `A.q` + checkpoint-only transition | Zero coverage gap; `A.q` never skipped; zero missing TOAST base |
| **Spilled Huge Transaction** | 2 GB tx touching same PK across multiple runs (insert→update→delete) + out-of-order batch uploads | One consolidated final state per PK in strict predecessor order |
| **PG 14–17 & DDL Matrix** | PG 14, 15, 16, 17; `SyncRep` race; **`potential` → `sync` candidate promotion mid-fence**; 2PC; `xid8` wrap; `synchronous_commit=off`; `ADD COLUMN DEFAULT` + `DROP DEFAULT`; drop+re-add | Proven visibility or bounded fail-closed stop |
| **Publication & Relation Scope** | Transient omission; direct partition `TRUNCATE` (**all leaves together without naming root**, **sole leaf of a single-leaf root**, **3-level intermediate partition**, and **cascading `TRUNCATE` affecting replicated leaves**); populated `ATTACH PARTITION`; legacy inheritance; root-over-leaf publication; pre-registration open streamed XIDs | Source-side rejection or exact destination parity; unrelated advancement never certifies stale destination |
| **Identity & Key Codec** | Deferrable PK `1↔2` swap; **alternate `USING INDEX` hiding PK update**; `INCLUDE` PK columns; **`bpchar` (`'a ' < E'a\n'`)**; **generated-column PK**; externally stored `text` PK | Exact result or fail-closed preflight rejection |
| **Backfill & Staged Prefix** | Commits around `LOW`/`HIGH`; adjacent marker/commit-record `end_lsn`; EOF gaps; `en_US.utf8` vs `COLLATE "C"` composite PKs; cross-range TOAST rekeys; two unpublished chunks + between-window `50→500` rekey + post-`HIGH` update + restart after partial-prefix publication; **bootstrap-slot handoff with insert/update/delete/truncate in `(L_boot, L_sync]` + disk loss after copy, catch-up, and before/after handoff CAS** | Exact state parity at every claimed durable cut; replay suppresses covered endpoints before TOAST; uninterrupted A/B coverage |
| **Dual-Generation Activation** | Crash before/during/after `K`; **delayed successful activation after negative read**; **same-UUID dual-generation NVMe loss**; **batch straddling `K`** | Target never disappears or regresses; both generations recoverable |
| **External Reconciliation** | Delete-only rewrite; surviving-file mask change; own `overwrite` between `replace` segments; `A+B→C→E`; missing ancestor; foreign head without `state.json`; `data/a//b.parquet`; **`target_ref` mismatch** | Symmetric live-set parity & bidirectional `LsmPkIndex` parity via independent reader |
| **Remap & Tier Schedulability** | Unsorted binpack `[30,10,20]`; rollover; alternating keys; 100% dead input (`0` outputs); 8×20 MiB L0s; 512 MiB Class B L2 file (Class O); **6×100 MiB overlapping L2 files (`> 512 MiB`) via Atomic Composite Job**; delta deletes | Exact physical-position bijection; strictly decreasing lexicographic `Debt(T)` |
| **Iceberg v3 Lineage & Deletes** | v2→v3 upgrade with unassigned existing manifests; multi-manifest commit; concurrent ref `next-row-id` allocation & retries; shared legacy v2 deletes + v3 DV (`<=` vs `<`) | Unique `_row_id` per distinct live row, accurate `_last_updated_sequence_number` inheritance, and preservation of both across pure replacements |
| **GC & Retention** | Delayed POST exceeding orphan window; managed snapshot expiration during active read/compaction (testing remaining headroom); **pause GC after catalog capture → commit `S11` (data, DV, compaction output) → retire staging lease & intent → resume GC**; reader lease racing sweep; uploads before intent registration; shared delete objects | Zero reachable object deleted (`ProtectedAtSweepStart ∪ ReachableCatalogObjects ∪ NewlyProtectedObjects ⊆ SweepMarkSet`); independent reader verifies `S11` readable |
| **Resource Exhaustion** | Blocked oldest obligation with dependencies; 1 GiB backend frame; unshrinkable override window; `NULL` `safe_wal_size`; `RED` with empty queue; aggregate interleaved streamed-XID exhaustion (`6+6 > 10 GiB`); **200+ tables with max-length permitted store prefix** | Bounded memory/disk & `< 4 KiB` fixed-size root with progress or diagnosed safe stop |

---

## 7. Dependency-Ordered Delivery Stages

No capability ships on throughput benchmarks alone; every production subsystem stays gated behind its independent oracle gate above:

| Stage | Scope | Mandatory Release Gate |
|---|---|---|
| **Core Safe Publication Foundation** | Ordered Commit Sequencer + compactable `ObligationLog` + Cancellation Certificates; Publication Coordinator (predecessor ordering + conclusive writer fencing); `gc_epoch` staging leases + replayable `PREPARED` intents + fixed-size sharded S3 CAS `CheckpointRoot` (with complete `target_ref` bindings, ambiguous-CAS rebase, checkpoint-only transitions, `feedback <= checkpointed <= candidate`); raw Iceberg reader & `DELETED` manifests; cross-buffer TOAST & immutable schema/truncate barriers; consolidated huge-tx & typed disk spool; pre-allocation frame & memory caps *(external writers disabled)* | Checkpoint/Intent Recovery (incl. crash-before-POST), Stale Writer Fence, Unknown Outcome, Cancellation & Huge-Tx Gates + TPC-CH `s3-standard` lag `< 2.0s` (132/132) |
| **Streaming Compaction, v3 Lineage, Layer 3 Reconciliation & Reachability GC** | Feasible tiered compaction with Class O & computable `Debt(T)` (`<= 64 MiB`), externally sorted spillable `RowRemapTable`, planning vs installation cursors, executable delete applicability & 3-level v3 lineage, lossless dictionary segments, segmented symmetric Layer 3 reconciliation, `gc_epoch` Postberg GC & honest AWS S3 Tables inception-exclusion / retention-boundary governance | Physical Oracle, External Reconciliation, Remap, v3 Lineage & GC/Retention Gates (including deleted NVMe) |
| **Orthogonal Watermark Controllers, Timed Heartbeat & S3 AIMD** | Orthogonal `MEM_DISK` & `WAL_LAG` controllers with transitive dependency closure scheduling, 15% Closure Drain Pool, aggregate interleaved streamed-XID watchdog, independent timed PG heartbeat writer, `restart_lsn` + physical storage TTE monitoring (`NULL` `safe_wal_size`), aggregate `LsmPkIndex` + `spool_dir` quotas, deadlock-free S3 AIMD | Liveness & Resource Exhaustion Chaos Gate (incl. `6+6 > 10 GiB` interleaved XIDs & `RED` with empty queue) |
| **MVCC-Fenced Online Backfill & Dual-Generation Cutover** | Strict source equivalence preflight (immediate PK, reject alternate `USING INDEX`/`bpchar`/inheritance/generated PKs, permanent SyncRep exclusion), `pk_codec_version = 1` + active-slot temp-slot consistent-snapshot handoff, `xid8` visibility fence, attempt-bound `LOW`/`HIGH` join, permanent routing + `PartialCoverageDescriptor` replay rule + spillable tombstone override, typed cursors & complete dual-generation cutover `K` | Full Backfill, Staged Prefix, Dual-Generation Activation, Identity/Publication & PG 14–17 Matrix Gates |
