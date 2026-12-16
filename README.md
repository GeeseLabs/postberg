<!-- Copyright 2026 Postberg Developers

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License. -->

# Postberg

Postberg replicates one or more PostgreSQL tables to unpartitioned Apache Iceberg
through one logical replication slot. It takes a consistent binary snapshot and
publishes committed changes per transaction or in batches. Updates append new
rows and mask old positions. Analytical readers can query each table without
the local index.

## Try it

Use a Rust toolchain with edition 2024 support. All examples use the debug
profile.

```sh
cargo build --bin postberg
export PATH="$PWD/target/debug:$PATH"
postberg demo
postberg demo --iceberg-version 2
```

The demo runs in a temporary directory with the native WAL-less SST primary-key
index, Parquet, manifests, deletes, a compaction thread and an injected crash
after catalog publication. To keep its files, use an empty local directory.

```sh
echo 'directory = "./postberg-data/demo"' > demo.toml
postberg demo --config demo.toml
postberg status --config demo.toml --json
postberg compact --config demo.toml
```

### Quickstart & Operational CLI

Generate a minimal 3-section declarative configuration (`[source]`, `[destination]`, `[sync]`, with optional `[advanced]` overrides) and required PostgreSQL setup SQL:

```sh
postberg init --target local --output postberg.toml
# or: --target rest | --target s3-tables
```

Run read-only preflight diagnostics before starting replication:

```sh
postberg doctor --config postberg.toml            # full online + local check
postberg doctor --config postberg.toml --offline  # config, directory, spool & cgroup check
```

Declaratively reconcile the table list in `postberg.toml` (preflight, resumable MVCC backfill, and dual-generation cutover for new tables; removing a table stops tracking without deleting Iceberg data):

```sh
postberg apply --config postberg.toml --dry-run --json
postberg apply --config postberg.toml
```

Start the replication daemon with built-in read-only observability (`/healthz`, `/readyz`, Prometheus `/metrics`, default `127.0.0.1:9108`; pass `--metrics-addr off` to disable) and `SIGTERM`/`SIGINT` graceful drain + `SIGHUP` config reload:

```sh
postberg run --config postberg.toml
```

### Benchmark preview

One local debug run of the demo produced the following results. The timer covers
10,000 inserts, 1,001 updates, 500 deletes, background compaction and index
repair. It excludes the final scan. The two runs use local storage and simulated
changes, so these numbers do not estimate PostgreSQL or S3 throughput.

| Format | Live rows | Elapsed | Mutations/s |
| --- | ---: | ---: | ---: |
| v3 Puffin | 9,500 | 0.357 s | 32,220 |
| v2 position deletes | 9,500 | 0.279 s | 41,274 |

## Architecture

```text
PostgreSQL 14–17
   │  exported snapshot + COPY BINARY     pgoutput v2 + streamed transactions
   └─────────────────────────────┬───────────────────────────────┘
                                 ▼
                  typed spool → sequencer → active / frozen batches
                      │                     │
                      │        unresolved TOAST → old WAL image
                      │                     └→ SST PK index → Parquet range read
                      ▼
              sorted Arrow → Parquet       existing positions → merged deletes
                      └───────────────────┬───────────────────────┘
                                          ▼
 immutable base → background rewrite → commit coordinator ← concurrent deletes
                    + position remap      │
                          1. staging lease → uploads → durable intent
                          2. Iceberg snapshot CAS → atomic SST index batch
                          3. slot checkpoint CAS → PostgreSQL feedback
```

- **postberg-pg** implements the replication connection, binary COPY, protocol
  v2 decoder and typed Arrow conversion. The CLI spools regular and
  streamed transactions by XID and filters aborted subtransactions at commit.
- **postberg-index** encodes composite keys in sort order. Each 16-byte value
  stores a file ID, row offset and LSN. The native WAL-less SST backend
  (`LsmPkIndex`) and `SpillStore` support consistent logical checkpoints via
  `export` and `restore`. The in-memory backend uses the same mutation and
  compare-and-swap rules.
- **postberg-iceberg** writes Zstd level 1 Parquet, Avro manifests and manifest
  lists. A v3 flush packs all touched deletion vectors into one Puffin file.
  The v2 fallback writes one sorted position-delete Parquet. Catalog metadata
  and manifests incur additional writes. Local publication uses a file lock
  and atomic version hint. REST publication checks the UUID,
  main head, current schema, default spec, sort order and assigned IDs.
- **postberg-engine** resolves unchanged values by old key from a full WAL image,
  transaction overlay, active and frozen batches or indexed Parquet row. Compaction scans immutable inputs on
  a worker. The coordinator remaps newer deletes and fences index moves by
  source file and LSN. The snapshot ID distinguishes rewrites at the same LSN.
- **postberg-cli** runs the single writer. It schedules a background merge at
  eight L0 files or 64 MiB by default. Manual compaction uses the same coordinator.
  Stop the writer first because the SST index is opened exclusively by the writer.

See [RFC-0002](docs/rfc-0002-runtime-scheduling.md) for the publication protocol.

## Replicate a table

Both replication and SQL/COPY use the same PostgreSQL TLS settings. The default
`sslmode = "prefer"` requests TLS and allows plaintext if the server declines.
`disable` uses plaintext. `require` encrypts without authenticating the server.
`verify-ca` checks the chain against system and WebPKI roots plus any
`sslrootcert` PEM bundle. `verify-full` also checks the hostname.

Configure
`wal_level=logical`, available replication slots and senders, and a user with
replication and SELECT privileges. Create a primary-key table and a dedicated
publication with all columns, no row filters and the default operations.

```sql
CREATE TABLE public.items (id bigint PRIMARY KEY, name text, payload text);
INSERT INTO public.items VALUES (1, 'first', repeat('x', 5000));
CREATE PUBLICATION postberg_pub FOR TABLE public.items;
```

```sh
cp postberg.example.toml postberg.toml
# Edit the source settings. Supply PGPASSWORD in the environment if required.
postberg run --config postberg.toml
```

In another terminal, change the table and check the committed snapshot.

```sql
BEGIN;
UPDATE public.items SET name = 'changed' WHERE id = 1;
INSERT INTO public.items VALUES (2, 'second', NULL);
COMMIT;
```

```sh
postberg status
# With the writer stopped
postberg compact
```

The default config path is `postberg.toml`. Dedicate a data directory and slot
to each writer, and an Iceberg destination to each table. Use simple lowercase
SQL identifiers. Select `iceberg_version = 2` or `--iceberg-version 2` when
creating a v2 destination. Keep the selected format fixed across restarts.

Set `spool_dir` explicitly on a scratch volume. Regular transactions use
`tx_spool_threshold_bytes` (default and maximum 8 MiB). Streamed transactions
use disk from their first frame, with a limit of 256 open streams. The replication connection
rejects backend frames over `max_wire_frame_bytes` (minimum 64 KiB, default
64 MiB) before allocating the body. All tables share one temporary `SpillStore`
index with a 32 MiB reservation. Each overlay has an isolated key prefix
and a private payload file. During replay the writer spills the largest
mutable overlays to keep all tables within 256 MiB, including room for
the next decoded mutation. Spilled rows consolidate by primary key before
publication. Before replay, the writer estimates the index cost of each
affected table, counting both keys of a possible key change. It publishes
the prior committed prefix first if combining the transactions could exceed
the index limit. Repeated keys can cause an earlier flush.
Publication and compaction workers share a queue based on available memory.
Spill pointers record decoded row sizes so publication can reserve its peak
before staging. Spill reads use that reservation through upload and commit.
One table's complete transaction fits in a single snapshot or fails closed if
its estimated index working set exceeds 256 MiB. The process shares a 2 GiB
admission budget across source contract verification, replay, overlays,
publication and compaction. This
bounds estimated allocations and does not impose an operating-system RSS limit.
Under the locked snapshot, COPY checks the largest binary row including
framing against the wire limit. A separate 128 MiB budget covers the
decoded rows and tuple overhead across all tables.
A separate read-only session holds ACCESS SHARE on the source tables from
before slot export through COPY, including temporary replacement exports.
Publication and recovery both cap descriptors and delete masks at 32 MiB each.
Before a catalog commit, the writer checks that all tables can reopen together
with room for the largest dictionary page and recovery scratch space.
Catalog loads are limited to 16 MiB and commits reserve half for catalog overhead.
Above 4 MiB the same parent-conditional commit expires older Postberg snapshots,
retaining the head, its predecessor and named refs. This bounds the active
snapshot history. It does not delete physical objects or local metadata versions.
Remote catalogs must support Iceberg's `remove-snapshots` update.
Cold SST index rebuilds
write bounded batches to an inactive generation and switch the cursor atomically.

For REST, uncomment `checkpoint_location` and `[remote]` in the example. Set `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and optionally `ICEBERG_TOKEN`. The tables URL includes
the namespace and any REST prefix. Use an existing bucket and namespace, a
dedicated table location, and a catalog that accepts that location. Postberg
creates the table and uses path-style S3 requests. The local directory still
holds the index.

### Multiple tables and batched commits

To replicate several tables, include them in one publication and replace
`table` in `[source]` with a nonempty list of unique names in the same schema.
The publication may contain other tables. For example, a local configuration
for three tables could use the following settings.

```toml
directory = "./shop-data"
spool_dir = "./shop-spool"
flush_interval_ms = 1000
flush_max_events = 10000
compaction_file_threshold = 8

[source]
host = "127.0.0.1"
port = 5432
user = "postgres"
database = "postgres"
namespace = "public"
publication = "shop_pub"
slot = "shop_slot"
tables = ["orders", "items", "region"]
```

Postberg copies all tables under one exported PostgreSQL snapshot. Each table
gets its own index and local catalog under `directory/<name>/`. With `[remote]`,
set `location` to a common prefix such as `s3://warehouse/shop`. Postberg appends
`/<name>` and uses the source name as the Iceberg table name. With `[s3_tables]`,
it uses the source name in the configured destination namespace. Omit the
destination `table` in either case. These rules also apply to a one-element
`tables` list. The original `source.table` syntax keeps its existing paths and
explicit remote table name. Both `status` and `compact` visit every destination.

The top-level flush settings work with either syntax. When both are omitted
or zero, each transaction flushes immediately. Otherwise the first enabled
limit reached closes the window, even on an idle stream. The interval starts
at the first pending commit. The event limit counts changes across configured
tables before coalescing by primary key. A transaction is never split to meet
the limit. With only an event limit, a partial batch has a two-second deadline.
Idle progress uses a verified `pg_logical_emit_message` marker and requires
permission to call that function. A keepalive alone cannot advance feedback.
Flush triggers are evaluated at commit boundaries. During a pending publication,
soft limits can coalesce up to twice the event threshold. A spill, a 16 MiB
active buffer or 256 MiB of pending WAL also triggers publication.
TRUNCATE drains prior windows and starts a new reset generation.
Set `compaction_file_threshold = 0` to disable background compaction.
Values from 1 through 7 request earlier merging. The maximum L0 trigger
is eight files. Oversized files, delete pressure and overlapping ranges
have separate triggers. Set `compaction_memory_bytes` to a value from
4194304 through 67108864. The default worker budget is 64 MiB and the
oversized-file path uses at most 8 MiB of worker credits. Allow disk
space under `spool_dir` for range partitions, merge passes and both
orders of the position map. An indivisible row exceeding the per-row
allowance stops the job. Automatic jobs retry on the next snapshot.

Postberg v3 CDC updates delete the old physical position and insert
a fresh row ID. A pure replacement preserves both row identity and
last-update sequence through physical Parquet lineage fields.

### External replacements and object collection

The default writer stops on an unexpected head. Set the top-level
`trust_external_replacements = true` only for a trusted compactor that
publishes Iceberg `replace` snapshots, keeps immutable object identities,
preserves live rows and v3 lineage, and retains the checkpoint anchor.
Recovery validates each replacement segment around durable Postberg
commits. Missing proof requires a resnapshot. Reconciliation grants
no retention rights.

S3 Tables requires an explicit `[retention]` section. Use
`retention_owner = "postberg"` only with IAM-enforced exclusion from
creation (`exclusion = "inception_exclusion"`) or a verified administrative
drain (`exclusion = "verified_cutover"`). After verifying separate list and
delete grants, set `list_delete_granted = true` and use
`postberg gc --config FILE` under the same writer handoff rules as
`compact`. Collection covers Postberg staging namespaces in each
destination and preserves all retained catalog snapshots and leases.
Reserve `data/postberg/` and `metadata/postberg/` exclusively for this
writer within each table. Prevent external writes there and prohibit
reuse of abandoned object identities. GC also requires a matching
immutable allocation under the protected checkpoint prefix. Legacy
objects and foreign files outside these namespaces are left alone.

If a remote sweep stops, terminate the prior writer and conclusively
drain or prevent every outstanding storage DELETE as well as catalog
requests. Set top-level `drained_sweep` to the exact token reported
during handoff. Remove the setting after recovery. The takeover CAS
abandons that sweep and the next GC starts with a fresh mark set.
Local recovery uses the writer directory lock and synchronous deletes.

With `retention_owner = "catalog"`, provide enforced bounds for
`max_snapshot_age_hours`, `min_snapshots_to_keep`, `min_commit_interval_ms`,
`consumer_lifetime_ms`, `post_to_outcome_ms`, `stage_to_outcome_ms` and
`orphan_window_ms`. The last three must be positive and strictly increasing.
Include clock uncertainty and all downstream retries in the enforced
POST bound. A client timeout alone cannot enforce this guarantee.
Staging time starts before the lease CAS. An expired PREPARED request
remains pinned until its outcome is conclusive. Verify object availability
before accepting a late commit and restore missing files before recovery.
Use zero for the commit interval if bursts are possible. The consumer
bound must include the longest reader, job, recovery anchor or unresolved
publication. Acquisition requires strictly more remaining protection than
the bound. Leave catalog maintenance disabled if a bound cannot be proven.
Managed snapshot expiration excludes extra branches and tags. Set
`managed_compaction = true` under `[s3_tables]` only with trusted
replacements and a schema without fixed types, including PostgreSQL UUID.


### AWS RDS PostgreSQL → S3 Tables → GooseDB or DuckDB

**Prepare RDS.** In a custom [RDS parameter group](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.LogicalReplication.html),
set `rds.logical_replication = 1`, allow spare `max_replication_slots` and
`max_wal_senders`, attach the group and reboot. Allow the writer to reach the
RDS endpoint on TCP 5432. In database `app`, use the administrator and table
owner as appropriate. The example assumes a login named `postberg` and the
primary-key table above. Create the publication only once.

```sql
SHOW wal_level;  -- logical
GRANT rds_replication TO postberg;
GRANT CONNECT ON DATABASE app TO postberg;
GRANT USAGE ON SCHEMA public TO postberg;
GRANT SELECT ON public.items TO postberg;
CREATE PUBLICATION postberg_pub FOR TABLE public.items;
```

**Prepare AWS.** Create a dedicated table bucket. Grant these
[direct REST permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html)
to the writer, replacing the bucket ARN. Omit the create actions for resources
that already exist. Customer-managed encryption keys may require KMS grants.

| Resource | IAM actions |
| --- | --- |
| Table bucket ARN | `s3tables:GetTableBucket`, `s3tables:GetNamespace`, `s3tables:CreateNamespace`, `s3tables:CreateTable` |
| Table bucket ARN followed by `/table/*` | `s3tables:GetTableMetadataLocation`, `s3tables:UpdateTableMetadataLocation`, `s3tables:GetTableData`, `s3tables:PutTableData` |

For Postberg-owned retention, use a dedicated table with
maintenance excluded from creation or a verified administrative drain.
Disabling maintenance alone cannot prove an earlier job has stopped. Protect
staged files and retained snapshot ancestry from deletion. Configure
`checkpoint_location` in a separate ordinary S3 bucket with conditional PUT,
GET and permission to delete the completed slot creation claim. The checkpoint client uses `s3_tables.region` or the table
bucket ARN region. Use a checkpoint bucket in that region.

**Start the writer.** Use the RDS DNS name and the [RDS CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html).
Set `PGPASSWORD` through your secret manager. Supply AWS access keys through
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optional `AWS_SESSION_TOKEN`,
or use a static profile in `~/.aws/credentials` and `~/.aws/config`
(`aws_profile`, then `AWS_PROFILE`, then `default`). ECS and EC2 IMDSv2 roles
are the final fallback. Prefer a role for a continuous writer.

```sh
curl -fSLo global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
cp postberg.rds-s3tables.example.toml postberg.toml
# Edit the RDS host, database, user, table bucket ARN and destination names.
postberg run --config postberg.toml
# From another terminal
postberg status --config postberg.toml
```

The [example](postberg.rds-s3tables.example.toml) uses `verify-full` and
Iceberg v2 (the S3 Tables default). Select v3 only if the catalog and readers
support it. Postberg derives the region from the ARN unless overridden. It
creates an empty table first, then writes under its assigned location with
vended credentials. The native AWS S3 Tables endpoint can also use the caller's
IAM data permissions when it returns no credentials. For an
[integrated Glue catalog](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-glue-endpoint.html),
set `signing_service = "glue"`, leave `endpoint` unset and configure Glue and
Lake Formation grants. Postberg derives `ACCOUNT:s3tablescatalog/BUCKET`.

**Read the table.** In [DuckDB](https://duckdb.org/docs/current/core_extensions/iceberg/amazon_s3_tables)
with AWS credentials and access to list the catalog, run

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

For a GooseDB server with `iceberg_scan` and AWS read credentials configured,
resolve the [current metadata file](https://docs.aws.amazon.com/cli/latest/reference/s3tables/get-table-metadata-location.html)
again for each fresh snapshot.

```sh
arn=arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket
metadata=$(aws s3tables get-table-metadata-location --region us-east-1 \
  --table-bucket-arn "$arn" --namespace analytics --name items \
  --query metadataLocation --output text)
psql "$POSTBERG_GOOSE_DSN" -X -v ON_ERROR_STOP=1 -v metadata="$metadata" <<'SQL'
SELECT * FROM iceberg_scan(:'metadata') ORDER BY id;
SQL
```

### Inspect a local snapshot with DuckDB

```sh
n=$(cat postberg-data/table/metadata/version-hint.text)
duckdb -c "INSTALL iceberg; LOAD iceberg; SELECT * FROM iceberg_scan('postberg-data/table/metadata/v${n}.metadata.json')"
```

### Restart and recovery

Use one dedicated slot and one protected checkpoint prefix per deployment.
Local catalogs keep the root in `directory/checkpoint`. Remote catalogs
require `checkpoint_location`, outside every Iceberg table location. Retain
the root, content-addressed manifests, dictionaries and intents. Atomic
conditional object writes and a catalog that honors all REST requirements
are prerequisites.

**Remote writer handoff uses the managed exclusive lifecycle in RFC-0002.**
Before each restart or manual compaction, terminate the prior writer, revoke
its access and establish that every already forwarded catalog request has
completed or cannot commit. Only then issue credentials and set `writer_epoch`
to a higher integer (initial value 1). The orchestrator must establish this
drain. A higher epoch alone cannot stop a request already inside a remote
catalog. If the drain cannot be proven, keep the new writer stopped. Local
runs lock the writer directory and advance the epoch automatically.
During takeover with pending requests the CLI first changes the root owner
by CAS, preserving the previous epoch and pinning all pending intents. It then
resolves those requests before installing the new epoch. A changed checkpoint
ETag invalidates the takeover attempt.

Postberg checks system identity, timeline, database, publication, relation
OIDs, destination bindings, slot progress and WAL availability on startup.
Managed manual compaction also needs a source connection for these checks.
The bootstrap guard and snapshot export each have a ten-second deadline.
Large source contracts use content-addressed per-table attribute objects
under the checkpoint prefix. Each object and the creation claim must fit
within 1 MiB. Keep slot lifecycle
exclusive. PostgreSQL does not expose a durable creation identifier to detect
every manual recreation of the same slot. Before CREATE, the writer records
a protected creation claim for an absent slot. It persists the consistent
point before COPY. A claim alone cannot identify an existing slot. A crash
after CREATE but before checkpoint installation requires explicit rebootstrap.
An interrupted COPY after installation needs a spare temporary slot for a
replacement snapshot unless every missing table already has a prepared intent.
The old snapshot-only deployment format has no automatic migration.

| Interruption | Restart behavior |
| --- | --- |
| Before PREPARED | Abandon the staging lease after drain and replay WAL. |
| PREPARED before POST | Reissue the identical conditional request if the parent is still current. |
| Catalog accepted, index or root pending | Verify the intent in snapshot ancestry, repair the index and install the successor. |
| Ambiguous catalog outcome with missing history | Keep the intent and lease pinned and halt for reconciliation. |
| Root installed before feedback | Replay from the checkpoint and skip covered table effects. |
| Local index or scratch loss | Rebuild from protected dictionaries, standard Iceberg manifests and live Parquet rows. |

Only a durable checkpoint covering all participants advances feedback. Clean
tables and cancelled inserts can advance without an Iceberg snapshot.
A window combines cancelled keys for each table generation into one count,
operation digest and ordered set of contributing commits. The entire group
retires together. The checkpoint root holds the common coverage floor, so
idle advances reuse the existing table shards.
Visibility is atomic per table. Cross-table skew can persist indefinitely
during an outage. Monitor slot lag and retain WAL while the writer is stopped.

## Verification

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
bash tests/e2e/release.sh target/release-receipts
```

The release script measures Linux peak RSS for regular and streamed 2 GiB
transactions. The single-table tests require less than 1 GiB with reversed
upload completion. The 64-table and 256-table tests verify
every payload and the shared checkpoint. Their RSS limits are 2 GiB
and 1.5 GiB respectively.
CI runs those tests sequentially on Linux and uploads the logs. Run the full
script on the benchmark host before release. Tag publication requires a
Linux x64 runner labelled `postberg-benchmark` with these tools, Docker and
the live integration dependencies below. The tag job uses debug builds for
the live fault-injection and TLS suites. The six 2 GiB gates run in optimized
Rust test executables. The packaged Linux executable runs a PostgreSQL 16,
REST and MinIO smoke test covering COPY, streaming, feedback and a cold restart,
then runs the full benchmark matrix. The job checks the executable, commit
and archive hashes before publishing. The benchmark gate runs 22 queries
against two readers across `s3-standard`, `zero` and `s3-express`. It requires
132 exact matches and `s3-standard` catch-up lag strictly below the threshold.
Use the benchmark's `--postberg`, `--s1`, `--duckdb` and `--goose` options
to select the release binaries.

The workspace includes mock S3 Tables, Glue and S3 lifecycle tests. Run
`python3 tests/e2e/tls.py` as a non-root user with OpenSSL, `pg_config` and
PostgreSQL server binaries installed to exercise a disposable TLS-only server.

The deterministic oracle compares 240 windows of eight randomized mutations
with a reference map. It reads full Puffin footers and Parquet files separately
from the coordinator. Other tests cover captured PostgreSQL 16 frames, malformed
input, index persistence, schema changes, TOAST, concurrent compaction and crash
boundaries.

The external test needs Docker Compose, curl with SigV4 support, psql, Python 3
and DuckDB with the Iceberg and httpfs extensions. It creates disposable
containers on localhost ports 55485, 58185 and 59085 and removes them on exit.

```sh
python3 -m pip install duckdb
python3 tests/e2e/run.py
# Optional server override
POSTBERG_PG_IMAGE=postgres:17-alpine python3 tests/e2e/run.py
```

The test compares all source values with DuckDB reads from the REST catalog's
metadata location on MinIO. It exercises both formats, streamed transactions,
a process kill, index loss, compaction, strict DDL rejection and truncate. An optional
`POSTBERG_GOOSE_DSN` enables the same check through psql on a GooseDB server
already configured for that MinIO endpoint and Iceberg scans.

## MVP scope

- One source namespace, publication, slot and writer per process.
- Supported keys are signed integers, UUID, text and varchar, including
  composites. UUID maps to fixed 16-byte binary, JSON and JSONB to UTF-8, and
  unconstrained numeric to decimal(38,10). Values that require rounding fail.
- Mode B requires a schema and publication freeze. Startup and runtime checks
  verify all four publication actions, unfiltered whole rows, table OIDs and
  PostgreSQL attribute numbers, names and types. Postberg binds the immediate
  primary index and constraint, canonical key membership, and publication and
  explicit membership tuple versions. Use explicit table membership or
  FOR ALL TABLES. Schema-only membership is unsupported. Restoring publication
  settings after an ALTER still requires resnapshot. Catalog tuple rewrites can
  also trigger a conservative stop. COPY requires full visibility under RLS.
  These checks cannot reconstruct transient historical DDL or defaults.
- Publication targets unpartitioned tables on main. Declarative online
  backfill (`postberg apply`) and preflight/runtime resource admission
  (`postberg doctor` and the 2 GiB process admission budget) are implemented;
  applicable equality deletes and untrusted external writers remain outside
  this phase.

Licensed under [Apache-2.0](LICENSE).
