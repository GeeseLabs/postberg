# RFC-0001: Postberg — Zero-Extension PostgreSQL to Apache Iceberg v3 Real-Time CDC Engine

- **Status**: Implemented (with runtime extensions in [RFC-0002](./rfc-0002-runtime-scheduling.md))
- **Date**: 2026-12-14
- **Target**: Standalone source-available Rust engine (`postberg`, Goose Community License 1.0)

> **Implementation Alignment Note:** This RFC documents the foundational CDC architecture. Subsequent implementation on `main` evolved three areas:
> 1. **Primary-Key Index**: `postberg-index` replaces the original `Fjall` (`FjallPkIndex`) proposal with a native, WAL-less SST index (`LsmPkIndex`) and `SpillStore`.
> 2. **Durable Checkpoints & Fencing**: Authoritative recovery uses the fixed-size sharded CAS `CheckpointRoot` and write-ahead `PREPARED` intents specified in [RFC-0002](./rfc-0002-runtime-scheduling.md), rather than Iceberg snapshot summary properties alone.
> 3. **Configuration & CLI**: Postberg ships a declarative 3-section `postberg.toml` (`[source]`, `[destination]`, `[sync]`, plus optional `[advanced]`) alongside legacy flat compatibility, and operational commands (`init`, `doctor`, `apply`, `run`, `preflight`, `backfill`, `status`, `compact`, `gc`, `demo`).

---

## 1. Motivation & Competitive Gap

Analytical engines like DuckDB and GooseDB can now scan hundreds of gigabytes of Parquet/Iceberg from S3 in seconds. Yet getting live transactional tables out of PostgreSQL into Apache Iceberg with **low latency** and **fast analytical reads** under heavy `UPDATE` / `DELETE` workloads remains broken across the open-source ecosystem:

| Approach | Examples | PG Intrusiveness | Update/Delete Mechanism | Read Amplification | S3 PUT / Cost | Open Source? |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Lakehouse-native PG / Extension** | Databricks Lakebase (LTAP), `pg_mooncake` + Moonlink | High (custom PG fork or C/Rust PG extension; blocked on RDS/Aurora/Cloud SQL) | Native columnar + internal DV/merge | Low | Low | Moonlink is **BUSL-1.1** (acquired by Databricks); LTAP proprietary |
| **Streaming CDC + Equality Deletes** | Debezium + Flink/Kafka, RisingWave, OLake | Low (`wal_level = logical`) | Iceberg v2 **Equality Deletes** | **Severe** (every scan anti-joins PK columns across delete files; deprecated in Iceberg v3) | Medium–High | Apache-2.0 |
| **Micro-batch Copy-on-Write (CoW)** | Spark Structured Streaming, Airbyte, Meltano | Low | Rewrites full Parquet files on every update | Low | **Catastrophic** write amp & lag | Mixed |
| **Postberg (This RFC)** | `postberg` | **Zero extension** (`wal_level = logical`, works on RDS / Aurora / Cloud SQL / Neon / self-hosted PG 14+) | **Disk-first `PK -> (file_id, row_pos)` LSM index + Iceberg v3 Puffin Multi-DV blobs** (v2 Position Delete fallback) + lock-free compaction | **Near-zero** (bitmap skip during Parquet/Goose scan, **zero Equality Deletes**) | **1–2 S3 PUTs per commit** regardless of touched file count | Source-available (**Goose Community 1.0**) |

### Core Design Thesis

The entire difficulty of real-time OLTP-to-Iceberg replication reduces to **one single problem**:

> Given an incoming `UPDATE` or `DELETE` keyed only by primary key `PK`, how do we emit an **O(1) positional delete** (an Iceberg v3 Roaring64 Deletion Vector bit) instead of an expensive **Equality Delete**, without exhausting RAM, without pausing ingestion during compaction, without exploding S3 `PUT` calls, and without installing a single extension into PostgreSQL?

`postberg` solves this with four tightly integrated primitives in a single static Rust binary:
1. **Zero-extension PostgreSQL ingestion**: `pgoutput` binary logical replication + lock-free DBLog-watermarked `COPY BINARY` initial snapshot + zero-PG-overhead TOAST unchanged-column reconstruction.
2. **Disk-first, S3-checkpointed `PK -> (file_id, row_pos, commit_lsn)` LSM index**: 16-byte fixed values, order-preserving PK encoding, ~1.4 GiB NVMe / ~256 MiB RAM per 100M rows, supporting 100M–1B+ row tables on a single modest node.
3. **Iceberg v3 Multi-DV Puffin Packing**: packs Roaring64 deletion vectors for *all* touched data files in a commit window into **one single Puffin blob file** (1 S3 `PUT` per commit, even when updates touch 500 historical Parquet files), with a 1-file sorted Position Delete Parquet fallback for v2-only readers.
4. **Lock-free Epoch + RowRemap Compaction & LSN-in-Snapshot Exactly-Once Recovery**: background compaction rewrites fragmented/deleted files with zero ingestion pause, remapping concurrent deletes atomically at commit time; the Iceberg snapshot summary itself is the sole durable commit log (`postberg.lsn`), requiring zero external coordinator database.

---

## 2. System Architecture

```text
                    PostgreSQL 14+ (RDS / Aurora / Cloud SQL / Self-Hosted)
                    [wal_level=logical, PUBLICATION, zero extensions]
                                           │
                    ┌──────────────────────┴──────────────────────┐
                    │ 1. Initial Snapshot (COPY BINARY / DBLog)   │ 2. Streaming WAL
                    │    watermarked chunks, no long xmin hold    │    pgoutput (proto v2, binary=true)
                    └──────────────────────┬──────────────────────┘
                                           ▼
  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │                             postberg (Single Rust Binary)                         │
  │                                                                                   │
  │  ┌──────────────────────┐    ┌────────────────────────┐    ┌───────────────────┐  │
  │  │ Coalescing Write Buf │───▶│  PK -> (file, pos, lsn)│───▶│  DV / Parquet     │  │
  │  │ (per-commit window   │    │  Disk-First LSM Index  │    │  Flush Pipeline   │  │
  │  │  I+U+D collapse)     │    │  (LsmPkIndex + ckpt)   │    │  (1 Parquet +     │  │
  │  └──────────────────────┘    └───────────▲────────────┘    │   1 Multi-DV      │  │
  │                                          │                 │   Puffin blob)    │  │
  │                                          │ CAS-by-LSN      └─────────┬─────────┘  │
  │  ┌──────────────────────┐                │ remap                     │            │
  │  │ Lock-Free Background │────────────────┴───────────────────────────┤            │
  │  │ Compactor            │  (reads immutable files, builds            ▼            │
  │  │ (builds B + RowRemap)│   RowRemapTable, zero ingest lock)  ┌────────────────┐  │
  │  └──────────────────────┘                                     │ Commit Coord   │  │
  │                                                               │ (Single-Writer │  │
  │                                                               │  Actor)        │  │
  └───────────────────────────────────────────────────────────────┴────────┬───────┘  │
                                                                           │          │
                                          ┌────────────────────────────────┴───────┐  │
                                          │ 1. PUT Parquet + Puffin DV to S3       │  │
                                          │ 2. Iceberg Catalog CAS Commit          │  │
                                          │    (summary["postberg.lsn"] = lsn)     │  │
                                          │ 3. StandbyStatusUpdate(lsn) -> PG      │  │
                                          └────────────────────────────────────────┘  │
                                                                           ▼
                                                  Apache Iceberg v3 (S3 + REST / Glue / Nessie)
                                                       ▲           ▲           ▲
                                                    GooseDB      DuckDB   Spark / Trino
```

---

## 3. Zero-Extension PostgreSQL Ingestion

### 3.1 Prerequisites on PostgreSQL
Only standard managed-PG settings (already supported out-of-the-box on AWS RDS, Aurora, GCP Cloud SQL, Neon, Supabase):
- `wal_level = logical`
- A replication user with `REPLICATION` (or `rds_replication`) and `SELECT` on replicated tables
- `CREATE PUBLICATION postberg_pub FOR TABLE ...`
- Every replicated table MUST have a Primary Key (or non-null `UNIQUE` index designated as key; tables without a key run in append-only mode or are rejected at startup with a clear diagnostic).

### 3.2 Lock-Free Initial Snapshot (Two Modes)
1. **Fast Export-Snapshot Mode (default for tables < 50 GiB)**:
   - `CREATE_REPLICATION_SLOT postberg_slot LOGICAL pgoutput EXPORT_SNAPSHOT`
   - Opens parallel worker connections with `SET TRANSACTION SNAPSHOT '<id>'` and streams `COPY (SELECT ...) TO STDOUT (FORMAT binary)`.
   - Fastest possible bulk copy; snapshot transaction closes immediately after copy finishes.
2. **DBLog Watermarked Chunked Snapshot (large tables / strict VACUUM SLOs)**:
   - Avoids holding a single long-running `REPEATABLE READ` snapshot (which would pin PG's `xmin` horizon and cause table bloat).
   - Iterates PK ranges in bounded chunks (e.g., 100k rows per query) bracketed by lightweight low/high watermark signals (`pg_logical_emit_message(true, 'postberg', ...)` — **zero watermark table DDL required!**).
   - Between low and high watermark LSNs in the WAL stream, WAL events win over chunk rows for any overlapping PK; outside the window, chunk rows are applied directly into the Parquet writer and `PkIndex`.
   - Fully resumable across restarts via the last committed PK cursor stored in Iceberg snapshot summary properties.

### 3.3 Streaming CDC (`pgoutput` Binary Mode)
- Connects with `replication=database` and starts replication with:
  ```sql
  START_REPLICATION SLOT postberg_slot LOGICAL <start_lsn>
    (proto_version '2', publication_names 'postberg_pub', binary 'true', streaming 'parallel')
  ```
- Binary mode decodes `int2/4/8`, `float4/8`, `numeric`, `date`, `timestamp/timestamptz`, `uuid`, `bool`, and `bytea` directly into Arrow builders with zero UTF-8 text parsing.
- Supports PG 14+ streaming of large in-progress transactions (`StreamStart`/`StreamStop`/`StreamCommit`/`StreamAbort`) by spilling oversized transactions to local scratch disk so a single 50M-row `UPDATE` transaction never OOMs `postberg`.

### 3.4 Solving PostgreSQL Unchanged TOAST Columns (`'u'`)
A notorious pitfall in PG CDC: on `UPDATE`, PostgreSQL's `pgoutput` emits tag `'u'` (*unchanged TOASTed datum*) for any large text/JSONB/bytea column not modified by the `UPDATE`. Because an Iceberg `UPDATE` appends a **new full row** while marking the old row deleted, naively treating `'u'` as `NULL` silently corrupts data!

`postberg` resolves `'u'` **without adding OLTP query load to PostgreSQL**:
1. **In-window hot buffer hit**: If the same PK was inserted/updated in the current un-flushed commit batch, copy the column directly from the buffered row.
2. **Old tuple in WAL** (when table uses `REPLICA IDENTITY FULL` and PG includes the datum): read directly from the old tuple payload.
3. **Indexed Parquet Point-Read (Zero PG Load)**: Look up `PK -> (file_id, row_pos)` in `postberg`'s own `PkIndex` (which we *already* perform for every `UPDATE`!) and read only that single TOAST column's row group/page from local cache or S3 range-GET!
4. **Optional PG fallback**: Only if a row was created before `postberg` existed and somehow misses (should never happen post-snapshot), fail closed (configurable strict error vs targeted `SELECT` by PK).

---

## 4. Disk-First S3-Checkpointed `PK -> (file_id, row_pos)` LSM Index

### 4.1 Key/Value Encoding
- **Key**: `[table_id: u32 (BE)][encoded_pk_bytes]`
  - Signed integers (`i16/i32/i64`): XOR sign bit (`v ^ (1 << (bits - 1))`) in big-endian for monotonic ordering and high LSM prefix compression.
  - `UUID`: raw 16 bytes.
  - `Utf8` / composite keys: length-delimited or null-escaped order-preserving encoding.
- **Value**: Fixed **16 bytes** (zero heap allocation, zero varint decode):
  ```rust
  #[repr(C)]
  pub struct RowLocation {
      pub file_id: u32,    // Dense monotonic ID mapped to Iceberg data_file_path in catalog state
      pub row_pos: u32,    // 0-based row offset within that Parquet file (up to 4.29B rows/file)
      pub commit_lsn: u64, // PG WAL LSN that wrote this version (CAS fence for compaction!)
  }
  ```
- **Dense `file_id` dictionary**: A tiny `BTreeMap<u32, FileEntry>` (`file_id <-> relative_path + row_count + dv_path`) persisted in local metadata and reconstructed from Iceberg manifests on cold boot. Avoids storing ~100-byte S3 URIs per row (a **6× space reduction** over storing file paths).

### 4.2 Backing Store & Pluggable `PkIndex` Trait
```rust
pub trait PkIndex: Send + Sync {
    fn get_batch(&self, table_id: u32, keys: &[EncodedPk]) -> Result<Vec<Option<RowLocation>>>;
    fn apply_batch(&self, ops: &[IndexOp]) -> Result<()>; // Put / Delete / CasUpdateByLsn
    fn flush_checkpoint(&self, lsn: u64) -> Result<CheckpointId>;
}
```
- **Default Engine (Shipped)**: **`LsmPkIndex`** in `postberg-index` (pure-Rust, WAL-less SST primary-key index with bounded LRU block/filter cache, Zstd/prefix encoding, and `export`/`restore` checkpointing) on local NVMe, paired with `SpillStore` for bounded-memory overlays. *(Originally prototyped with Fjall; see the Implementation Alignment Note above.)*
- **Stateless Cloud Engine (Future option)**: **SlateDB** (S3-native Rust LSM with local NVMe disk cache) for instant pod failover without waiting for SSTable download.
- **Cold Rebuild Fallback**: Even if S3 index checkpoints are deleted, `postberg` can deterministically rebuild the entire `PkIndex` solely by scanning the live PK columns of the current Iceberg snapshot's Parquet files (applying existing DVs)! **Iceberg remains the sole source of truth.**

### 4.3 Resource Budget (Empirical Design Targets)
Assuming 8-byte `BIGINT` PK + 16-byte `RowLocation` (24B raw, ~14B compressed with Zstd + key prefix compression, 10-bit/key Bloom filter):

| Table Scale (Live Rows) | NVMe Disk Footprint | RAM (Bloom + Block Cache) | Single-Node Target Throughput |
| :--- | ---: | ---: | ---: |
| **10M rows** | ~140 MiB | ~32 MiB | 100k+ ops/s |
| **100M rows** | ~1.4 GiB | ~256 MiB | 80k–100k ops/s |
| **1B rows** | ~14 GiB | ~1.5 GiB | 40k–80k ops/s |

### 4.4 Intra-Window Write Coalescing
Before any commit window flushes (default: `max(1s, 64 MiB)` or configurable `flush_interval_ms`):
- Buffer incoming mutations per table in an in-memory `HashMap<EncodedPk, BufferedOp>`.
- Collapse sequences on the same PK within the window:
  - `INSERT(v1) + UPDATE(v2)` -> `INSERT(v2)` (0 old-row lookups, 0 DVs!)
  - `INSERT(v1) + DELETE` -> **no-op** (0 Parquet rows written, 0 index touches, 0 DVs!)
  - `UPDATE(v1) + UPDATE(v2)` -> single `UPDATE(v2)` (1 old-row lookup, 1 DV bit, 1 new row!)
  - `UPDATE(v1) + DELETE` -> single `DELETE` (1 old-row lookup, 1 DV bit, 0 new rows!)
- On hot OLTP workloads (e.g., job queues, session tables, order status transitions), intra-window coalescing eliminates 30–70% of S3 write and DV churn for free.

---

## 5. Iceberg v3 Multi-DV Puffin Packing (and v2 Fallback)

### 5.1 Avoiding the S3 PUT Explosion
When a 2-second commit updates 10,000 rows scattered across 400 historical Parquet files:
- Naive per-file Position Delete writers issue **400 S3 `PUT`s per commit** (200 PUTs/sec = $3.60/hr in S3 PUT requests alone + 400 manifest entries per commit!).
- **Iceberg v3 Deletion Vectors** allow multiple independent deletion vector blobs inside **one single Puffin file**!

### 5.2 Commit Flush Protocol
For each commit window with coalesced `inserts`, `updates`, and `deletes`:
1. **Batch PK Lookup**: Query `PkIndex::get_batch` for all PKs in `updates ∪ deletes` (plus `inserts` when handling idempotent replay/upsert) -> obtain old `(file_id, row_pos)` pairs.
2. **Merge DVs per Touched `file_id`**:
   - Group old `row_pos` by `file_id`.
   - For each touched `file_id`, load its current `Roaring64Bitmap` (kept in an LRU DV cache in RAM, faulted from S3 Puffin byte-range GET on cache miss), union the new deleted `row_pos` bits, and serialize using the Iceberg v3 `deletion-vector-v1` portable Roaring64 binary format (4-byte big-endian length + magic `0xD1D33964` + portable 64-bit Roaring bitmap + CRC32).
3. **Write 1 Data Parquet + 1 Multi-DV Puffin File**:
   - All surviving `inserts ∪ updates` -> **1 Parquet file** (`data/{table}/{commit_seq}-{uuid}.parquet`, Zstd level 1, sorted by PK for fast min/max pruning & range queries!).
   - Record each written row's `(new_file_id, row_pos)` sequentially (`0..N-1`).
   - All updated `Roaring64Bitmap`s across all touched `file_id`s -> packed sequentially into **1 single Puffin file** (`data/{table}/dv-{commit_seq}-{uuid}.puffin`), with Puffin footer metadata recording `(referenced-data-file, offset, length, cardinality)` per blob.
   - **Total S3 writes per commit: at most 2 `PUT`s** (1 Parquet + 1 Puffin), completely independent of how many historical files were touched!
4. **Iceberg v2 Compatibility Mode** (`--iceberg-version 2`):
   - Instead of Puffin DVs, emit **1 single Position Delete Parquet file** containing `(file_path: Utf8, pos: Int64)` sorted by `(file_path, pos)` covering all touched `file_id`s — still only 1 S3 `PUT` per commit, compatible with every Iceberg v2 reader on earth.

---

## 6. Lock-Free Streaming DV vs. Background Compaction Coordination

Compaction is mandatory in any Merge-on-Read / DV system to reclaim deleted rows and merge small streaming Parquet files (1–16 MiB) into analytical-grade files (128–256 MiB).

### 6.1 The Concurrency Hazard
Suppose Compactor begins compacting immutable files `{A_1, A_2}` at snapshot `S_10` (`lsn = 1000`):
- At `lsn = 1050`, while Compactor is still writing `B`, the streaming ingester receives `DELETE pk=42` where `pk=42` lives at `(A_1, pos=7)`.
- Ingester emits a DV bit for `(A_1, pos=7)` in snapshot `S_11`.
- At `lsn = 1080`, Compactor finishes writing `B` (which STILL contains `pk=42` at `(B, pos=3)` because Compactor read `S_10`!).
- If Compactor naively commits `remove(A_1, A_2) + add(B)`, **`pk=42` resurrects as a zombie row!**

### 6.2 `postberg`'s Lock-Free Epoch + RowRemap Protocol
All commits flow through a single lightweight **Commit Coordinator** actor (which does **no heavy I/O**; data/compaction I/O happens fully in parallel outside the actor):

1. **Plan & Execute (Fully Lock-Free)**:
   - Compactor picks candidate files `F = {A_1..A_n}` from the current committed snapshot `S_base` (`base_lsn`), reading `F` + their current DVs (`DV_base(F)`).
   - Compactor writes a new sorted Parquet file `B` (dropping rows in `DV_base(F)`) AND records a compact **`RowRemapTable`**: for each surviving row `(old_file_id, old_pos)` -> `new_pos` (stored as a compressed monotonic run-length/prefix-sum array: `< 8 bytes` per gap, tiny in memory!).
   - Ingester runs at full speed during the entire compaction; the Commit Coordinator simply records any newly deleted `(file_id, pos)` for `file_id ∈ F` into a tiny in-memory `delta_deletes[compaction_id]` map.
2. **Atomic Handoff at Commit Coordinator (< 5 ms)**:
   - Compactor delivers `CompactionReady { F, B, new_file_id, RowRemapTable, base_lsn }` to the Commit Coordinator.
   - Coordinator drains `delta_deletes[compaction_id]`:
     - For every `(old_file_id, old_pos)` deleted after `base_lsn`, look up `new_pos = remap.map(old_file_id, old_pos)` and insert `new_pos` into `DV(B)`!
     - If `DV(B)` is non-empty, write one tiny Puffin blob for `B`.
   - **CAS-by-LSN Update on `PkIndex`**:
     - For every surviving `(pk, old_file_id, old_pos) -> new_pos` NOT in `delta_deletes`:
       - Update `PkIndex[pk] = (new_file_id, new_pos, base_lsn)` **ONLY IF** the current value in `PkIndex[pk]` still has `file_id == old_file_id && commit_lsn <= base_lsn`!
       - Any PK that was concurrently `UPDATE`d after `base_lsn` already points to a newer streaming file `C` with `commit_lsn > base_lsn` and is **untouched**!
   - **Iceberg Catalog Atomic CAS Commit**:
     - Commit `ReplaceDataFiles(remove: F + old DVs of F, add: B + optional DV(B))` against current snapshot `S_head`.
3. **Correctness Invariant**:
   - Every row deleted before `base_lsn` was dropped during compaction.
   - Every row deleted/updated in `(base_lsn, commit_lsn]` is masked by `DV(B)` AND its `PkIndex` entry either no longer exists (for `DELETE`) or points to newer file `C` (for `UPDATE`).
   - **Zero ingestion pauses, zero zombie rows, zero lost updates.**

### 6.3 Compaction Triggers (Tiered)
- **Tier 1 (Small-file merge)**: Merge >= 16 small streaming files (< 64 MiB each) into 128–256 MiB sorted Parquet files.
- **Tier 2 (Delete-ratio reclaim)**: Rewrite any file whose `deleted_rows / total_rows >= 0.20` (configurable).
- **Tier 3 (Puffin DV GC)**: Re-pack stale Puffin files whose live blob ratio drops below 50% (reclaiming orphaned DV blobs from compacted data files) + expire old Iceberg snapshots per retention policy.

---

## 7. Exactly-Once Semantics & Crash Recovery

`postberg` needs **no external state database**. The Iceberg table's own snapshot summary is the single atomic commit point:

```json
{
  "operation": "overwrite",
  "postberg.slot": "postberg_slot",
  "postberg.lsn": "0/1A4F8C20",
  "postberg.schema_epoch": "3",
  "postberg.index_checkpoint": "ckpt-000042"
}
```

### Commit Sequence (Strict Ordering)
1. Upload new Parquet file(s) and Puffin DV file to S3.
2. Execute Iceberg Catalog atomic CAS commit with `summary["postberg.lsn"] = batch_end_lsn`.
3. Commit corresponding `PkIndex` write batch (tagged with `batch_end_lsn`) to the local `LsmPkIndex` generation.
4. Send `StandbyStatusUpdate(confirmed_flush_lsn = batch_end_lsn)` to PostgreSQL.

### Failure Analysis
- **Crash before Step 2**: Iceberg snapshot unchanged; PG replays from previous `confirmed_flush_lsn`; local `PkIndex` was not updated; orphan S3 files swept by GC. **Exact.**
- **Crash between Step 2 and Step 3**: On restart, `postberg` sees `iceberg_lsn > local_index_lsn`. It reads only the Iceberg snapshots in `(local_index_lsn, iceberg_lsn]` (typically 1 commit!), applies their added data files' `(PK -> (file_id, row_pos, lsn))` and DVs to `PkIndex`, and resumes PG replication from `iceberg_lsn` (skipping WAL `<= iceberg_lsn`). **Exact.**
- **Crash between Step 3 and Step 4**: On restart, PG starts streaming from previous `confirmed_flush_lsn`; `postberg` ignores all transactions with `commit_lsn <= iceberg_lsn` and immediately advances `StandbyStatusUpdate(iceberg_lsn)`. **Exact.**
- **Total local disk loss (fresh container boot)**: Download latest S3 `PkIndex` checkpoint `ckpt_lsn`, replay the delta Iceberg snapshots `(ckpt_lsn, iceberg_lsn]` into `PkIndex`, resume from `iceberg_lsn`. Zero full PG re-snapshot!

---

## 8. Schema Evolution & DDL Handling

`pgoutput` delivers a `Relation` message whenever a table's column list or types change before emitting rows under the new schema:

| PG DDL | `postberg` Behavior | Data Rewrite? |
| :--- | :--- | :--- |
| `ADD COLUMN` (nullable or with default) | Evolve Iceberg schema assigning a fresh monotonically increasing Iceberg `field-id`; old files implicitly read `NULL`/initial-default | **None** |
| `DROP COLUMN` | Remove field from current Iceberg schema (retaining historical `field-id`s in old Parquet files) | **None** |
| `RENAME COLUMN` | Match by PG `attnum` -> Iceberg `field-id` mapping table stored in table properties; rename in Iceberg schema | **None** |
| Safe type widening (`int2->int4->int8`, `float4->float8`, `decimal(p1,s)->decimal(p2,s)`) | Native Iceberg type promotion | **None** |
| `TRUNCATE` | Emit Iceberg `Replace/Overwrite` removing all data/DV files + clear table's `PkIndex` range | **None** |
| Incompatible DDL (`ALTER TYPE text->int`, `PK change`) | Pause affected table with structured diagnostic + metric; optional `--on-breaking-ddl=resnapshot` to trigger clean DBLog re-snapshot | Only if opted in |

---

## 9. Crate Layout & Roadmap

```text
postberg/
├── Cargo.toml                  # Rust 2024 workspace (MSRV 1.98)
├── docs/
│   ├── rfc-0001-architecture.md
│   └── rfc-0002-runtime-scheduling.md
├── crates/
│   ├── postberg-pg/            # PG replication protocol, pgoutput v2 binary decoder, COPY BINARY & fenced backfill queries
│   ├── postberg-index/         # PkIndex trait, InMemoryPkIndex, native WAL-less LsmPkIndex & SpillStore
│   ├── postberg-iceberg/       # Arrow->Parquet writer, Iceberg v3 Puffin Multi-DV & v2 PosDel writer, Local/REST/S3 Tables catalogs & S3 AIMD
│   ├── postberg-engine/        # Coalescing write buffer, TOAST resolver, Lock-free Compactor + RowRemap, CheckpointRoot, Backfill & Cutover
│   └── postberg-cli/           # CLI (`init`, `doctor`, `apply`, `run`, `preflight`, `backfill`, `status`, `compact`, `gc`, `demo`), TOML config, HTTP `/healthz`/`/readyz`/`/metrics`
└── tests/
    └── e2e/                    # Docker Compose: PG 14–17 + Iceberg REST Catalog + MinIO + DuckDB/GooseDB verification, TLS & 2 GiB RSS gates
```

### Delivery Progression
- **Core End-to-End Engine**:
  - `postberg-pg` (PG 14–17 logical replication + `pgoutput` binary + `COPY BINARY` snapshot)
  - `postberg-index` (`LsmPkIndex` WAL-less SST index `PK -> (file_id, row_pos, lsn)` and `SpillStore`)
  - `postberg-iceberg` (Parquet + Iceberg v3 Puffin Multi-DV + v2 PosDel fallback + Local / REST / S3 Tables catalogs)
  - `postberg-engine` (coalescing buffer + TOAST `'u'` resolution + Exactly-Once `CheckpointRoot` recovery + lock-free compaction)
  - Full E2E integration suite verifying `INSERT` / `UPDATE` / `DELETE` / TOAST / crash-restart / concurrent compaction against live PostgreSQL + Iceberg REST Catalog + MinIO, queried by **DuckDB** and **GooseDB** for exact equivalence with PostgreSQL.
- **Scale & Production Runtime (see [RFC-0002](./rfc-0002-runtime-scheduling.md))**:
  - MVCC `xid8`-fenced online chunked backfill, tiered compaction with `RowRemapTable`, sharded CAS checkpoints, resource admission controllers, and TPC-CH freshness/throughput verification comparing:
    1. End-to-end p50/p99 freshness lag,
    2. S3 `PUT` calls & write amplification,
    3. Analytical query latency in DuckDB & GooseDB (zero Equality-Delete penalty),
    4. Bounded memory & disk footprint.
