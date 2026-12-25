<!-- Copyright 2026 Yu Lei <leiysky@outlook.com>

Licensed under the Goose Community License 1.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License in the LICENSE file at the
root of this repository.

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License. -->

# Postberg

Postberg is a single-binary, zero-extension PostgreSQL-to-Apache-Iceberg logical
replication engine written in Rust. It replicates one or more PostgreSQL 14–17
tables through a single logical replication slot into unpartitioned Apache
Iceberg v3 or v2 tables without Kafka, Flink, or an external coordinator
database. Updates append new rows and mask old physical positions via Iceberg v3
Puffin deletion vectors (or v2 sorted position deletes), avoiding equality
deletes so analytical readers such as DuckDB and [GooseDB by GeeseLabs](https://goosedb.org) scan directly without
requiring access to Postberg's local index.

Key capabilities:

- **Zero-extension PostgreSQL ingestion**: Uses standard `pgoutput` v2 binary
  logical replication, consistent `COPY BINARY` initial snapshots, MVCC
  `xid8`-fenced online chunked backfill, and zero-database-load unchanged TOAST
  (`'u'`) resolution.
- **Iceberg v3 Multi-DV Puffin packing & v2 fallback**: Packs all touched
  deletion vectors for a commit window into one Puffin file (or one sorted
  position-delete Parquet file in v2 mode), keeping object writes constant per
  commit regardless of how many historical data files are touched.
- **Native WAL-less SST primary-key index (`postberg-index`)**: Maps
  order-preserving encoded primary keys to fixed 16-byte `(file_id, row_pos,
  commit_lsn)` locations with bounded LRU caching and disk-backed spill
  (`SpillStore`). Local disk holds only rebuildable state.
- **Lock-free background tiered compaction**: Rewrites small, fragmented, or
  overlapping Parquet files off the ingestion path and remaps concurrent deletes
  atomically at commit time with LSN-fenced index updates.
- **Crash-consistent exactly-once recovery**: Persists durable state in standard
  Iceberg metadata paired with a fixed-size CAS `CheckpointRoot` and write-ahead
  `PREPARED` intents, advancing PostgreSQL feedback strictly from committed
  checkpoints.
- **Bounded resources & built-in observability**: Enforces a hardware-sized process
  admission budget, disk spool quotas, S3 AIMD concurrency limiting, read-only
  `/healthz`, `/readyz`, and Prometheus `/metrics` endpoints, and graceful
  `SIGTERM`/`SIGINT` draining.

## Architecture

```text
PostgreSQL 14–17 (wal_level=logical, 1 slot, zero extensions)
   │  exported snapshot + COPY BINARY       pgoutput v2 + streamed transactions
   └────────────────────────────────┬──────────────────────────────────┘
                                    ▼
                 typed disk spool → sequencer → active / frozen batches
                     │                          │
                     │            unresolved TOAST → old WAL image
                     │                          └→ LsmPkIndex → Parquet point read
                     ▼
             sorted Arrow → Parquet         existing positions → merged DVs / pos-deletes
                     └──────────────────────────┬──────────────────────────┘
                                                ▼
immutable base → background compactor → per-table commit coordinator ← concurrent deletes
                  + RowRemapTable         │
                        1. staging lease → object uploads → PREPARED intent
                        2. Iceberg snapshot CAS → atomic LsmPkIndex batch
                        3. CheckpointRoot CAS → timed StandbyStatusUpdate feedback
```

| Crate | Responsibility |
| --- | --- |
| `postberg-pg` | PostgreSQL TLS/replication client, `pgoutput` v2 binary decoder, `COPY BINARY` snapshotter, typed Arrow conversion, timed heartbeat writer, WAL lag monitor, and fenced backfill SQL queries. |
| `postberg-index` | Order-preserving `EncodedPk` codec, 16-byte `RowLocation`, `PkIndex` trait, `InMemoryPkIndex`, native WAL-less SST `LsmPkIndex` (with `export`/`restore`), and `SpillStore`. |
| `postberg-iceberg` | Zstd-1 Parquet writer, Avro manifests & manifest lists, Iceberg v3 Puffin Multi-DV & v2 position-delete writers, Local / REST / AWS S3 Tables / serverless S3-CAS (`iceberg-s3`) catalogs, retention enforcement, and S3 AIMD limiter. |
| `postberg-engine` | Coalescing write buffer, cross-buffer TOAST resolver, tiered compaction & `RowRemapTable`, sharded CAS `CheckpointRoot`, external replacement reconciliation, admission controllers, and online backfill/cutover state machines. |
| `postberg-cli` | Single `postberg` binary (`init`, `doctor`, `apply`, `run`, `preflight`, `backfill`, `status`, `compact`, `gc`, `demo`), declarative TOML config, signal handling, and HTTP observability server. |

For the full design and publication/recovery protocols, see
[RFC-0001](docs/rfc-0001-architecture.md) and
[RFC-0002](docs/rfc-0002-runtime-scheduling.md).

## Quickstart

Requires Rust `1.98+` (Edition 2024).

### 1. Run the offline local demo

Build the binary and run a self-contained local simulation exercising
`LsmPkIndex`, Parquet, Iceberg v3 Puffin DVs (or v2 position deletes),
concurrent compaction, TOAST unchanged resolution, and crash recovery after
catalog publication:

```sh
cargo build --bin postberg
export PATH="$PWD/target/debug:$PATH"

# Iceberg v3 (Puffin deletion vectors) in a temporary directory
postberg demo

# Iceberg v2 (sorted position deletes)
postberg demo --iceberg-version 2
```

To persist the demo output locally and inspect it with `status`, `compact`, and
DuckDB:

```sh
cat > demo.toml <<'EOF'
[destination]
kind = "local"
iceberg_version = 3

[sync]
directory = "./postberg-data/demo"
EOF

postberg demo --config demo.toml
postberg status --config demo.toml --json
postberg compact --config demo.toml

# Query the committed local Iceberg snapshot with DuckDB
n=$(cat postberg-data/demo/table/metadata/version-hint.text)
duckdb -c "INSTALL iceberg; LOAD iceberg; SELECT count(*) FROM iceberg_scan('postberg-data/demo/table/metadata/v${n}.metadata.json')"
```

### 2. Replicate from PostgreSQL

Generate a declarative 3-section `postberg.toml` and matching PostgreSQL setup
SQL (`local`, `rest`, `s3-tables`, or serverless `iceberg-s3`):

```sh
postberg init --target iceberg-s3 --output postberg.toml
# or: postberg init --target local --output postberg.toml
# or: postberg init --target rest --output postberg.toml
# or: postberg init --target s3-tables --output postberg.toml
```

Apply the PostgreSQL prerequisites printed by `postberg init` (`wal_level =
logical`, replication and `SELECT` privileges, `pg_logical_emit_message`
execute grants, a primary-key table, and a publication with all columns and no
row filters):

```sql
SHOW wal_level;  -- logical

CREATE TABLE public.items (id bigint PRIMARY KEY, name text, payload text);
INSERT INTO public.items VALUES (1, 'first', repeat('x', 5000));

CREATE ROLE postberg WITH LOGIN REPLICATION PASSWORD '<strong-password>';
GRANT CONNECT ON DATABASE postgres TO postberg;
GRANT USAGE ON SCHEMA public TO postberg;
GRANT SELECT ON TABLE public.items TO postberg;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, text) TO postberg;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, bytea) TO postberg;

CREATE PUBLICATION postberg_pub FOR TABLE public.items;
```

Edit `postberg.toml`, export `PGPASSWORD`, run read-only preflight diagnostics,
and start replication:

```sh
export PGPASSWORD='<strong-password>'

# Create the default sync directory and its spool subdirectory before the first check.
# If you changed sync.directory or sync.spool_dir, create those paths instead.
mkdir -p ./postberg-data/spool

# Verify config, directories, cgroup memory, PostgreSQL privileges, and schemas
postberg doctor --config postberg.toml

# Start streaming replication (serves /healthz, /readyz, /metrics on 127.0.0.1:9108)
postberg run --config postberg.toml
```

In another terminal, inspect committed snapshots or query the table:

```sh
postberg status --config postberg.toml --json
curl -s http://127.0.0.1:9108/readyz
```

To build a minimal non-root container image (exposing port `9108`):

```sh
docker build -t postberg .
```

## Configuration (`postberg.toml`)

Postberg uses a declarative 3-section configuration (`[source]`, `[destination]`,
`[sync]`) with optional `[advanced]` overrides. The default config path is
`postberg.toml`.

```toml
[source]
host = "127.0.0.1"
port = 5432
database = "postgres"
user = "postberg"
slot = "postberg_slot"
publication = "postberg_pub"
namespace = "public"
tables = ["orders", "items", "region"]
# sslmode = "prefer"  # disable | prefer | require | verify-ca | verify-full
# sslrootcert = "./ca.pem"

[destination]
kind = "iceberg-s3"  # local | rest | s3-tables | iceberg-s3
iceberg_version = 3  # default: 3 for local/rest/iceberg-s3, 2 for s3-tables
warehouse = "s3://warehouse/postberg"
namespace = "public"  # defaults to source.namespace
endpoint = "http://127.0.0.1:9000"  # omit for AWS S3
region = "us-east-1"
# checkpoint_location = "s3://warehouse/checkpoints/postberg"  # defaults to <warehouse>/_postberg_checkpoints/<slot>

[sync]
directory = "./postberg-data"
spool_dir = "./postberg-data/spool"
metrics_addr = "127.0.0.1:9108"  # set "off" or "" to disable
flush_interval_ms = 1000
flush_max_events = 10000

[advanced]
# Optional overrides. Memory examples assume a 2 GiB credit ceiling.
# process_credit_bytes = 2147483648    # automatic when omitted
# writer_epoch = 1
# max_wire_frame_bytes = 67108864      # 64 MiB (min 64 KiB)
# tx_spool_threshold_bytes = 8388608   # 8 MiB
# compaction_file_threshold = 8        # 0 disables background compaction; 1..=8 L0 trigger
# compaction_memory_bytes = 67108864   # 64 MiB (allowed: 4 MiB..=512 MiB)
# index_cache_bytes = 134217728        # 128 MiB process-wide
# index_write_buffer_bytes = 134217728 # 128 MiB process-wide
# spool_max_bytes = 10737418240        # 10 GiB
# spool_max_xids = 256
# spool_max_fds = 512
# spool_reserve_bytes = 268435456      # 256 MiB
# spool_reserve_inodes = 1024
# allow_tmp_spool = false
# heartbeat_interval_ms = 2000
# heartbeat_write_timeout_ms = 2000
# wal_elevated_tte_secs = 900
# wal_critical_tte_secs = 300
# max_no_progress_replays = 3
```

### Destination Backends

- **`kind = "iceberg-s3"`** (aliases `iceberg_s3`, `s3-cas`): Serverless
  S3-CAS Iceberg catalog requiring no external REST or Glue server—only an S3
  (or S3-compatible) bucket supporting conditional writes (`If-None-Match` /
  `If-Match`). Only `warehouse = "s3://bucket/prefix"` is required; `namespace`
  defaults to `source.namespace`, `endpoint` defaults to AWS S3, `region`
  resolves from the AWS credential chain, and `checkpoint_location` defaults to
  `<warehouse>/_postberg_checkpoints/<slot>`. Tables are stored under
  `<warehouse>/_catalog/` and `<warehouse>/<namespace>/<table>/` and can be
  queried directly with GooseDB's `type = "iceberg-s3"` catalog mount.
- **`kind = "local"`**: Writes local Iceberg catalogs and `LsmPkIndex` files
  under `sync.directory` (or `destination.directory` for local-only configs).
  With `source.tables`, each table lives under `<directory>/<name>/`.
- **`kind = "rest"`**: Publishes to an Iceberg REST catalog + S3-compatible
  store using `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional
  `ICEBERG_TOKEN`. Requires a separate `checkpoint_location` outside every
  table `location`. With `source.tables`, `location` is a common prefix and
  Postberg appends `/<name>` using each source table name (omit
  `destination.table`).
- **`kind = "s3-tables"`** (alias `s3_tables`): Publishes to AWS S3 Tables
  (or integrated Glue catalog via `signing_service = "glue"`). Defaults to
  Iceberg v2, derives `region` from `table_bucket_arn` unless overridden, and
  requires both a separate S3 `checkpoint_location` and an explicit
  `[destination.retention]` block.

Legacy flat TOML files (`directory`, `[remote]`, `[s3_tables]`, `[retention]`,
and top-level tuning keys) remain supported for backwards compatibility; mixing
legacy and declarative equivalents for the same setting is rejected at parse
time. See [postberg.example.toml](postberg.example.toml),
[postberg.iceberg-s3.example.toml](postberg.iceberg-s3.example.toml), and
[postberg.rds-s3tables.example.toml](postberg.rds-s3tables.example.toml).

### Serverless S3-CAS (`iceberg-s3`) → GooseDB

Start from `postberg init --target iceberg-s3` (or
[postberg.iceberg-s3.example.toml](postberg.iceberg-s3.example.toml)): only a
PostgreSQL connection and an S3 bucket (`destination.warehouse`) are required—no
Iceberg REST or Glue catalog service. Once `postberg run` has committed
snapshots, mount the warehouse in a `Goosefile` and query the live tables
directly with GooseDB:

```toml
# Goosefile
[auth.s3_lake]
type = "s3"
region = "us-east-1"
endpoint = "http://127.0.0.1:9000"  # omit for AWS S3
url_style = "path"
access_key_id.env = "AWS_ACCESS_KEY_ID"
secret_access_key.env = "AWS_SECRET_ACCESS_KEY"

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://warehouse/postberg"
auth = "s3_lake"
read_only = true
```

```sh
goose sql -w Goosefile "SELECT count(*) FROM lake.public.items;"
```

## CLI & Operations

### Subcommands

| Command | Description | Key Flags |
| --- | --- | --- |
| `postberg init` | Generate a 3-section `postberg.toml` template and PostgreSQL setup SQL. | `--target local\|rest\|s3-tables\|iceberg-s3`, `--output FILE` (`-o`, default `postberg.toml`), `--force` (`-f`) |
| `postberg doctor` | Run read-only preflight diagnostics (config, persistent dirs, spool reserves, cgroup memory, PG TLS/privileges/slot/schemas). Never acquires writer lock or writes files. | `--config FILE`, `--offline`, `--json` |
| `postberg apply` | Reconcile declared tables in `postberg.toml` against checkpoint state (prints `add`, `resume_backfill`, `cutover`, `unchanged`, `remove`; removing stops tracking without deleting Iceberg data) and runs preflight + backfill for pending tables. | `--config FILE`, `--dry-run`, `--json`, `--chunk-max-rows N` (default `1000`), `--chunk-max-bytes N` (default `16 MiB`) |
| `postberg run` | Run consistent initial `COPY BINARY` snapshot (if needed) and continuous logical replication with background compaction and HTTP observability. | `--config FILE`, `--iceberg-version 2\|3`, `--metrics-addr ADDR\|off` |
| `postberg preflight` | Validate live PostgreSQL source equivalence, `pk_codec_version = 1`, `EXPLAIN` index scan plan, `xid8` visibility fence, and watermark marker emission. | `--config FILE` |
| `postberg backfill` | Run live MVCC `xid8`-fenced chunked scans with `postberg.wm` LOW/HIGH markers. Requires explicit `spool_dir`. | `--config FILE`, `--chunk-max-rows N` (default `1000`), `--chunk-max-bytes N` (default `16 MiB`) |
| `postberg status` | Report committed Iceberg version, snapshot ID, sequence, slot, `postberg.lsn`, file count, and schema epoch per destination. | `--config FILE`, `--json` |
| `postberg compact` | Run manual compaction across configured destinations. Stop the active writer first (exclusive writer lock & index ownership). | `--config FILE` |
| `postberg gc` | Sweep unreferenced objects under `data/postberg/` and `metadata/postberg/` when `retention_owner = "postberg"` and `list_delete_granted = true`. Stop the active writer first. | `--config FILE` |
| `postberg demo` | Run an offline local simulation with `LsmPkIndex`, Parquet/Puffin or v2 position deletes, concurrent compaction, and crash recovery. | `--config FILE`, `--iceberg-version 2\|3` |

### Observability & Signals

When `postberg run` is active, it starts a read-only (`GET`-only) HTTP server
bound to `sync.metrics_addr` (default `127.0.0.1:9108`; disable with
`--metrics-addr off` or `sync.metrics_addr = "off"`):

- **`GET /healthz`**: Returns JSON `{"healthy", "ready", "phase",
  "shutting_down"}` with HTTP `200` when healthy (`503` otherwise).
- **`GET /readyz`**: Returns the same JSON with HTTP `200` only when healthy,
  ready, and not shutting down (`503` during startup or graceful shutdown).
- **`GET /metrics`**: Exports Prometheus text gauges (`text/plain;
  version=0.0.4`) for process health/phase, memory & disk budgets, index cache &
  SST footprint, S3 data/control AIMD permits, WAL lag & TTE, and per-table
  `committed_lsn`, `snapshot_id`, `rows`, `files`, `lag_bytes`,
  `compaction_debt_bytes`, and backfill progress.

`postberg status` shows `estimated_rows` for a committed snapshot. In
`status --json`, the numeric `tables.<name>.rows` field uses the same estimate
and the top-level `rows_note` explains it. With no snapshot, `snapshot_id` is
null and `rows` defaults to zero. The estimate sums data file record counts
minus known deletions. Missing deletion statistics can make it too high.
Run `SELECT COUNT(*) FROM lake.public.orders` against the destination for
the current row count, adjusting the table name as needed.

Unix signal behavior during `postberg run`:

- **`SIGTERM` / `SIGINT`**: Immediately marks `shutting_down = true` (`/readyz`
  returns `503`), drains in-flight checkpoint work, shuts down the HTTP listener,
  and exits cleanly.
- **`SIGHUP`**: Re-reads `postberg.toml`, computes the declarative table
  reconciliation plan (`add`, `resume`, `cutover`, `remove`, `unchanged`), and
  logs it to stderr (invalid config files are logged and ignored).

### Multi-Table Batching, Compaction & Resource Bounds

- **Flushing**: When `sync.flush_interval_ms` and `sync.flush_max_events` are
  both omitted or `0`, each PostgreSQL transaction flushes immediately.
  Otherwise, the first enabled threshold closes the window on a commit boundary
  (transactions are never split). With only `flush_max_events` set, a partial
  batch has a 2-second deadline. A spill, a 16 MiB active buffer, or 256 MiB of
  pending WAL also triggers publication. Idle progress advances via verified
  `pg_logical_emit_message` markers (a keepalive alone never advances feedback).
  `TRUNCATE` drains prior windows and starts a new reset generation.
- **Compaction**: Background compaction schedules a merge at 8 L0 files or
  64 MiB by default (configure `advanced.compaction_file_threshold = 0` to
  disable, or `1..=8` for earlier merging; `advanced.compaction_memory_bytes`
  accepts `4 MiB..=512 MiB`, default 1/32 of process credits, within those bounds). Oversized files (`> 256 MiB`),
  delete pressure, and L1/L2 overlap have independent triggers. Iceberg v3 pure
  replacements preserve `_row_id` and `_last_updated_sequence_number`; CDC
  updates delete the old physical position and insert a fresh row ID.
- **Memory & Spool Admission**: Regular transactions spill to `spool_dir` at
  `tx_spool_threshold_bytes` (default 1/256 of process credits); streamed transactions
  spill from their first frame (up to 256 concurrent streams). Backend frames
  exceeding `max_wire_frame_bytes` (default `64 MiB`, min `64 KiB`) are rejected
  before allocation. At startup the process credit ceiling defaults to 70% of
  the smaller of physical RAM and the tightest finite cgroup memory limit.
  If neither is available the fallback is 2 GiB. Set `advanced.process_credit_bytes`
  to override the ceiling at startup. Credits track estimated allocations.
  All tables share a mutable overlay target of 1/8 of the ceiling, a
  32 MiB shared `SpillStore` reservation, 32 MiB caps on descriptors and delete
  masks, 16 MiB catalog load limits (expiring older Postberg snapshots above
  4 MiB via `remove-snapshots`), and an aggregate index budget capped at 20% of
  the process pool. Index cache and write buffers each default to 1/16 of
  that pool. Catalog and recovery allowances are 3/64 and 3/16.
- **Spool defaults**: Reserve 2% of volume capacity. Limit spooled bytes to
  half of available space, reduced further to preserve the reserve. Allow
  half of the soft open-file limit. If probes fail, use 10 GiB, a 256 MiB
  reserve and 512 file descriptors. Each explicit setting takes precedence.
- **Concurrency**: CPU affinity and cgroup hierarchy quotas bound the available
  CPUs. The CLI uses at most 16 runtime threads and 64 upload workers. S3
  control permits start at one per CPU (up to 64), with twice as many data
  permits. Throttling can reduce both pools independently.

### AWS RDS PostgreSQL → S3 Tables → DuckDB or GooseDB

**1. Prepare RDS.** In a custom
[RDS parameter group](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.LogicalReplication.html),
set `rds.logical_replication = 1`, ensure spare `max_replication_slots` and
`max_wal_senders`, attach the group, and reboot. On database `app`:

```sql
SHOW wal_level;  -- logical
GRANT rds_replication TO postberg;
GRANT CONNECT ON DATABASE app TO postberg;
GRANT USAGE ON SCHEMA public TO postberg;
GRANT SELECT ON public.items TO postberg;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, text) TO postberg;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, bytea) TO postberg;
CREATE PUBLICATION postberg_pub FOR TABLE public.items;
```

**2. Prepare AWS.** Create a dedicated table bucket and grant the required
[direct REST permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html)
(omit create actions for resources that already exist; add KMS grants if using
customer-managed keys):

| Resource | IAM actions |
| --- | --- |
| Table bucket ARN | `s3tables:GetTableBucket`, `s3tables:GetNamespace`, `s3tables:CreateNamespace`, `s3tables:CreateTable` |
| Table bucket ARN followed by `/table/*` | `s3tables:GetTableMetadataLocation`, `s3tables:UpdateTableMetadataLocation`, `s3tables:GetTableData`, `s3tables:PutTableData` |

Configure `checkpoint_location` in a separate ordinary S3 bucket in the same
region as the table bucket (with conditional PUT, GET, and DELETE on the slot
creation claim). Supply AWS credentials via ECS/EC2 IMDSv2 role (recommended),
environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional
`AWS_SESSION_TOKEN`), or a static AWS profile (`destination.aws_profile`,
`AWS_PROFILE`, or `default`).

**3. Start Postberg.** Download the
[RDS CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html),
configure `postberg.toml` (starting from
[postberg.rds-s3tables.example.toml](postberg.rds-s3tables.example.toml) or
`postberg init --target s3-tables`), and run:

```sh
curl -fSLo global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
cp postberg.rds-s3tables.example.toml postberg.toml
# Edit RDS host, database, user, table_bucket_arn, checkpoint_location, and [destination.retention].
# Create the sync directory and spool directory from postberg.toml before the first check.
mkdir -p ./postberg-data/items ./postberg-data/spool
postberg doctor --config postberg.toml
postberg run --config postberg.toml
```

For an
[integrated Glue catalog](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-glue-endpoint.html),
set `signing_service = "glue"`, leave `endpoint` unset, and configure Glue /
Lake Formation grants.

**4. Query the table.**

In [DuckDB](https://duckdb.org/docs/current/core_extensions/iceberg/amazon_s3_tables):

```sql
INSTALL aws;
LOAD aws;
INSTALL iceberg;
LOAD iceberg;
CREATE SECRET (TYPE s3, PROVIDER credential_chain, REGION 'us-east-1');
ATTACH 'arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket'
    AS lake (TYPE iceberg, ENDPOINT_TYPE s3_tables);
SELECT * FROM lake.analytics.items ORDER BY id;
```

In GooseDB (`iceberg_scan`), resolve the current
[metadata location](https://docs.aws.amazon.com/cli/latest/reference/s3tables/get-table-metadata-location.html):

```sh
arn=arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket
metadata=$(aws s3tables get-table-metadata-location --region us-east-1 \
  --table-bucket-arn "$arn" --namespace analytics --name items \
  --query metadataLocation --output text)
psql "$POSTBERG_GOOSE_DSN" -X -v ON_ERROR_STOP=1 -v metadata="$metadata" <<'SQL'
SELECT * FROM iceberg_scan(:'metadata') ORDER BY id;
SQL
```

### Retention, External Replacements & Crash Recovery

- **Single-writer fencing & handoff**: Dedicate one replication slot and one
  protected checkpoint prefix per deployment. Local runs hold an exclusive
  `.writer.lock` and advance `writer_epoch` automatically. Before restarting a
  remote writer or running manual `compact`/`gc`, terminate the prior writer,
  revoke its credentials, ensure all in-flight catalog requests have resolved or
  cannot commit, and increment `advanced.writer_epoch` (initial value `1`).
- **Retention ownership**: S3 Tables requires an explicit
  `[destination.retention]` block (`[retention]` in legacy syntax):
  - `retention_owner = "postberg"`: Requires IAM-enforced maintenance exclusion
    from inception (`exclusion = "inception_exclusion"`) or a documented
    administrative drain (`exclusion = "verified_cutover"`). After verifying
    separate list/delete permissions, set `list_delete_granted = true` and run
    `postberg gc` under standard writer handoff. Reserve `data/postberg/` and
    `metadata/postberg/` exclusively for this writer. If a remote GC sweep is
    interrupted, drain all outstanding `DELETE` requests and set
    `advanced.drained_sweep` to the exact handoff token once, then remove it
    after recovery.
  - `retention_owner = "catalog"`: Provide enforced bounds for
    `max_snapshot_age_hours`, `min_snapshots_to_keep`,
    `min_commit_interval_ms`, `consumer_lifetime_ms`, `post_to_outcome_ms`,
    `stage_to_outcome_ms`, and `orphan_window_ms` (with
    `0 < post_to_outcome_ms < stage_to_outcome_ms < orphan_window_ms`).
- **Trusted external replacements**: By default Postberg halts on an unexpected
  catalog head. Set `destination.trust_external_replacements = true` only for a
  trusted compactor publishing Iceberg `replace` snapshots that preserve live
  rows, immutable object identities, v3 lineage, and the checkpoint anchor. For
  S3 Tables, set `managed_compaction = true` only with trusted replacements and
  schemas without `fixed` types (including PostgreSQL `UUID`).

| Interruption | Restart behavior |
| --- | --- |
| Before `PREPARED` intent | Abandon staging lease after drain and replay WAL. |
| `PREPARED` before catalog POST | Reissue the identical conditional commit request if the expected parent is still current. |
| Catalog accepted, index or root pending | Verify the intent in snapshot ancestry, repair `LsmPkIndex`, and install the successor root. |
| Ambiguous catalog outcome with expired history | Keep intent and lease pinned and halt for reconciliation. |
| Checkpoint root installed before PG feedback | Replay from checkpoint and skip already-covered table effects. |
| Local index or scratch disk loss | Rebuild `LsmPkIndex` in bounded batches from protected dictionaries, standard Iceberg manifests, and live Parquet rows. |

Visibility is atomic per table; cross-table read skew can persist during a
single-table catalog outage while global feedback stays pinned.

## Supported Types & Operational Scope

- **Deployment**: One source schema (`namespace`), publication, logical
  replication slot, and writer process per deployment, targeting unpartitioned
  Iceberg tables on `main`.
- **PostgreSQL TLS**: Both replication and SQL/COPY connections share
  `source.sslmode` (`disable`, `prefer` [default], `require`, `verify-ca`,
  `verify-full`) and optional `source.sslrootcert` PEM bundle.
- **Primary keys & replica identity**: Signed integers (`int2`, `int4`, `int8`),
  `date`, `timestamp`, `timestamptz`, `uuid`, `bytea`, `text`, and `varchar`,
  including composite keys (such as `(id, day)` on range-partitioned tables). Both
  `REPLICA IDENTITY DEFAULT` and `REPLICA IDENTITY FULL` are supported on tables
  that have an immediate, non-deferrable primary key. Tables **without** a
  primary key (including `REPLICA IDENTITY FULL` tables without a PK) are
  rejected with actionable remediation (`ALTER TABLE ... ADD PRIMARY KEY ...`)
  because Postberg indexes rows by primary key to avoid Iceberg equality
  deletes. Online backfill (`pk_codec_version = 1`) additionally requires `UTF8`
  database encoding, immediate non-deferrable primary keys, `COLLATE "C"` with
  default B-Tree `ASC` operator class for text keys, and rejects
  `bpchar`/`character(n)` and generated-column primary keys.
- **Partitioned tables & `TRUNCATE`**: Single-level PostgreSQL declaratively
  partitioned tables (`relkind = 'p'`) with a primary key are supported when
  their publication sets `WITH (publish_via_partition_root = true)` (for example
  `CREATE PUBLICATION postberg_pub FOR TABLE public.events WITH (publish_via_partition_root = true);`).
  Table-level `TRUNCATE` events reset the Iceberg snapshot and local primary-key
  index atomically and remain idempotent across restarts. Direct child-partition
  `TRUNCATE` without the root, multilevel sub-partitioning, and `DETACH PARTITION`
  (which PostgreSQL logical replication does not emit as row deletes) are not
  supported.
- **Column types**: `bool`, `int2`, `int4`, `int8`, `float4`, `float8`,
  `numeric` (up to precision 38; unconstrained maps to `decimal(38, 10)`,
  rejecting values that require rounding), `bytea`, `date`, `timestamp`,
  `timestamptz`, `uuid` (`fixed[16]`), `text`, `varchar`, `bpchar`, `json`, and
  `jsonb` (UTF-8 string).
- **Online incremental DDL & publication contract**: Postberg verifies all four
  publication actions (`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE`), unfiltered whole
  rows, table OIDs, primary key stability, and full visibility under RLS. Safe
  non-PK online schema evolution (`ADD COLUMN` with nullable or non-volatile
  default on Iceberg v3, `DROP COLUMN`, `RENAME COLUMN`, and lossless type
  widening such as `int2 -> int4 -> int8`, `float4 -> float8`, and
  `numeric(p,s)` precision widening) is applied seamlessly using stable
  `pg_attnum` field IDs. Destructive or unproven DDL changes (PK changes,
  type narrowing, volatile/table-rewriting defaults, publication tampering) fail
  closed and require a resnapshot.
- **Out of scope**: Iceberg equality deletes, partitioned Iceberg destinations,
  and untrusted concurrent external writers.

## Repository Layout & Documentation

```text
postberg/
├── Cargo.toml                           # Rust 2024 workspace (MSRV 1.98)
├── Dockerfile                           # Minimal non-root runtime image (port 9108)
├── postberg.example.toml                # Declarative local / REST config example
├── postberg.iceberg-s3.example.toml     # Declarative serverless iceberg-s3 config example
├── postberg.rds-s3tables.example.toml   # Declarative AWS RDS -> S3 Tables example
├── crates/
│   ├── postberg-pg/                     # PG logical replication, pgoutput v2, COPY, TLS, backfill SQL
│   ├── postberg-index/                  # EncodedPk, LsmPkIndex (WAL-less SST), SpillStore
│   ├── postberg-iceberg/                # Parquet, v3 Puffin Multi-DV, v2 pos-deletes, catalogs, AIMD
│   ├── postberg-engine/                 # Buffer, TOAST, compaction, CheckpointRoot, admission, backfill
│   └── postberg-cli/                    # CLI binary, config parser, doctor, apply, HTTP metrics
├── docs/
│   ├── rfc-0001-architecture.md         # Core CDC, index, Puffin DV & compaction architecture
│   └── rfc-0002-runtime-scheduling.md   # Sharded CAS checkpoint, tiered compaction, admission & backfill
└── tests/
    └── e2e/                             # Docker Compose E2E, live PG TLS suite, 2 GiB RSS & TPC-CH gates
```

- [Architecture RFC (RFC-0001)](docs/rfc-0001-architecture.md)
- [Runtime Scheduling & Recovery RFC (RFC-0002)](docs/rfc-0002-runtime-scheduling.md)
- [Contributing Guide](CONTRIBUTING.md)
- [Engineering Guide (AGENTS.md)](AGENTS.md)
- [Security Policy](SECURITY.md)

## Development & Verification

Run the same quality gates enforced in [CI](.github/workflows/ci.yml):

```sh
hawkeye check
taplo format --check
typos
cargo +nightly fmt --all -- --check
cargo deny --all-features check advisories licenses bans sources
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --no-deps
cargo +1.98.0 check --locked --workspace --all-targets
cargo +stable test --locked --workspace --all-targets
cargo +stable test --locked --workspace --doc
```

### Live Integration & Memory Gates

- **Live PostgreSQL TLS suite** (requires non-root user with OpenSSL,
  `pg_config`, and PostgreSQL server binaries):
  ```sh
  cargo build --bin postberg
  python3 tests/e2e/tls.py
  ```
- **Docker Compose E2E suite** (PostgreSQL + Iceberg REST + MinIO + DuckDB
  verification on localhost ports `55485`, `58185`, `59085`; set optional
  `POSTBERG_GOOSE_DSN` to also verify via GooseDB):
  ```sh
  python3 -m pip install duckdb
  python3 tests/e2e/run.py
  # Optional PostgreSQL image override:
  POSTBERG_PG_IMAGE=postgres:17-alpine python3 tests/e2e/run.py
  ```
- **Linux 2 GiB transaction RSS gates**:
  ```sh
  bash tests/e2e/release.sh target/release-receipts --huge-only
  ```

## Contributing & License

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for local
prerequisites, quality gates, and Conventional Commit PR conventions. Report
security issues privately per [SECURITY.md](SECURITY.md).

Source-available under the [Goose Community License 1.0](LICENSE).
