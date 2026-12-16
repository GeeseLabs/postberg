# Copyright 2026 Postberg Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Disposable PG16 + REST + MinIO. Compare every value with a DuckDB Iceberg scan."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess as sp
import tempfile
import time
from urllib.request import Request, urlopen

import duckdb

ROOT = Path(__file__).resolve().parents[2]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
BIN = TARGET / "debug/postberg"
COMPOSE = ["docker", "compose", "-p", "postberg-" + secrets.token_hex(4),
           "-f", str(ROOT / "tests/e2e/compose.yaml")]
REST = "http://127.0.0.1:58185/v1/namespaces"
TABLES = REST + "/demo/tables"
S3 = "http://127.0.0.1:59085"
os.environ.update(CARGO_TARGET_DIR=str(TARGET), PGHOST="127.0.0.1", PGPORT="55485",
                  PGUSER="postgres", PGPASSWORD="postberg-local",
                  AWS_ACCESS_KEY_ID="postberg", AWS_SECRET_ACCESS_KEY="postberg-local",
                  NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1")


def sql(stmt):
    return sp.check_output(["psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", stmt],
                           text=True, stderr=sp.PIPE).strip()


def wait(check, proc=None, poll=0.1, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc and proc.poll() is not None:
            raise RuntimeError(f"postberg exited with {proc.returncode}")
        try:
            if check():
                return
        except (OSError, sp.CalledProcessError):
            pass
        time.sleep(poll)
    raise TimeoutError(check)


def table(name):
    return json.load(urlopen(TABLES + "/" + name, timeout=5))


def verify(name, proc=None):
    expected = json.loads(sql(f"SELECT json_agg(ARRAY[id::text,name,payload] ORDER BY id) FROM {name}"))
    def matches():
        result = table(name)
        meta = result["metadata"]
        snaps = meta["snapshots"]
        if not snaps:
            return False
        snap = next(s for s in snaps if s["snapshot-id"] == meta["current-snapshot-id"])
        lsn = snap["summary"]["postberg.lsn"]
        if sql(f"SELECT confirmed_flush_lsn >= '{lsn}' FROM pg_replication_slots WHERE slot_name='{name}'") != "t":
            return False
        path = result["metadata-location"]
        actual = duckdb.sql(f"SELECT id::varchar,name,payload FROM iceberg_scan('{path}') ORDER BY id").fetchall()
        return [list(r) for r in actual] == expected
    wait(matches, proc)
    if dsn := os.environ.get("POSTBERG_GOOSE_DSN"):
        # An optional GooseDB server with the Iceberg extension and MinIO configured.
        location = table(name)["metadata-location"]
        query = f"SELECT to_json(list([id::varchar,name,payload] ORDER BY id)) FROM iceberg_scan('{location}')"
        result = sp.check_output(["psql", "-XAt", "-v", "ON_ERROR_STOP=1", dsn, "-c", query], text=True)
        assert json.loads(result) == expected
    print(name, len(expected), "live rows match PostgreSQL", flush=True)


def streamed_omission(directory):
    sql("CREATE TABLE source_a(id bigint PRIMARY KEY,t text); "
        "CREATE TABLE source_b(id bigint PRIMARY KEY,t text); "
        "INSERT INTO source_a VALUES(1,'before'); "
        "CREATE PUBLICATION interleaved FOR TABLE source_a,source_b")
    work = directory / "interleaved"
    cfg = directory / "interleaved.toml"
    cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
flush_interval_ms = 60000
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "interleaved"
publication = "interleaved"
namespace = "public"
tables = ["source_a","source_b"]
''')
    trace = directory / "frames"
    with trace.open("w") as log:
        writer = sp.Popen([BIN, "run", "--config", cfg], stderr=log,
                          env=dict(os.environ, POSTBERG_TEST_TRACE_FRAMES="1"))
    try:
        # Slot creation itself can report active before the COPY lock handoff.
        wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                         "ON s.active_pid=r.pid WHERE s.slot_name='interleaved' AND r.state='streaming'") == "1",
             writer, poll=0.002)
        with sp.Popen(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], stdin=sp.PIPE,
                      stdout=sp.PIPE, text=True) as stream:
            # Queue the complete interleaving before resuming the reader.
            # Otherwise a marker can land between the open TRUNCATE and
            # the filtered DELETE, blocking certification on our own lock.
            writer.send_signal(signal.SIGSTOP)
            try:
                stream.stdin.write("BEGIN; TRUNCATE source_b; INSERT INTO source_b "
                                   "SELECT i,repeat('x',500) FROM generate_series(1,500)i; SELECT 1;\n")
                stream.stdin.flush()
                assert stream.stdout.readline().strip() == "1"
                sql("INSERT INTO source_a VALUES(2,'pending')")
                omitted = sp.check_output([
                    "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                    "-c", "ALTER PUBLICATION interleaved SET (publish='insert,update,truncate')",
                    "-c", "SELECT pg_current_wal_insert_lsn()",
                    "-c", "DELETE FROM source_a WHERE id=1; SELECT pg_logical_emit_message(true,'test','omitted')",
                    "-c", "ALTER PUBLICATION interleaved SET (publish='insert,update,delete,truncate')"
                ], text=True, timeout=10).splitlines()[0]
                stream.stdin.write("COMMIT; SELECT 1;\n")
                stream.stdin.flush()
                assert stream.stdout.readline().strip() == "1"
            finally:
                writer.send_signal(signal.SIGCONT)
        assert writer.wait(timeout=15) != 0
        frames = trace.read_text()
        pending = frames.index("frame C")
        omitted_frame = frames.index("frame B\nframe M\nframe C\n")
        assert frames.index("frame T") < frames.index("frame E") < pending < omitted_frame < frames.index("frame c"), frames[-600:]
        assert "publication identity changed" in frames, frames[-600:]
        high, low = omitted.split("/")
        root = json.loads((work / "checkpoint/root.json").read_text())
        assert 0 < root["checkpointed_lsn"] < (int(high, 16) << 32) + int(low, 16)
        assert sql(f"SELECT confirmed_flush_lsn < '{omitted}' FROM pg_replication_slots "
                   "WHERE slot_name='interleaved'") == "t"
        print("Streamed TRUNCATE and filtered DELETE with message kept root and feedback below", omitted, flush=True)
    finally:
        if writer.poll() is None:
            writer.kill()
            writer.wait()
        if "publication identity changed" not in trace.read_text():
            print(trace.read_text()[-500:], flush=True)
        sql("SELECT pg_drop_replication_slot('interleaved')")


def local_snapshots(work, name):
    meta = work / name / "table/metadata"
    version = (meta / "version-hint.text").read_text().strip()
    return json.loads((meta / f"v{version}.metadata.json").read_text())["snapshots"]


def copy_boundary(directory):
    # One int4 and one bytea. Two 32-byte PgValue slots leave exactly
    # 67,108,800 bytes of payload at the engine's decoded row limit.
    # The first binary COPY frame adds 37 bytes including its length,
    # header, field count, lengths and int4. Exceed that limit by one.
    # Each decoded row costs width + 14 COPY bytes + 128 heap bytes.
    # With the 21-byte header/trailer these pairs cost 128 MiB - 3 and
    # 128 MiB + 1. record_send includes another 10 bytes per row.
    for name, width, rows, rejection in (
        ("copy_exact", 67108800, 1, None),
        ("copy_over", (64 << 20) - 37 + 1, 1, "max_wire_frame_bytes"),
        ("copy_pair", 67108710, 2, None),
        ("copy_pair_over", 67108712, 2, "128 MiB decoded budget"),
    ):
        sql(f"CREATE TABLE {name}(id integer PRIMARY KEY, payload bytea); "
            f"INSERT INTO {name} SELECT id, decode(repeat('ff', {width}), 'hex') "
            f"FROM generate_series(1, {rows}) id; "
            f"CREATE PUBLICATION {name} FOR TABLE {name}")
        work = directory / name
        cfg = directory / f"{name}.toml"
        cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "{name}"
publication = "{name}"
namespace = "public"
table = "{name}"
''')
        cmd = [BIN, "run", "--config", cfg]
        if rejection:
            failed = sp.run(cmd, capture_output=True, text=True, timeout=60)
            assert failed.returncode and f"COPY exceeds pre-allocation limit ({rejection})" in failed.stderr, failed.stderr
            assert json.loads((work / "checkpoint/root.json").read_text())["checkpointed_lsn"] == 0
        else:
            writer = sp.Popen(cmd)
            try:
                wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                                 f"ON s.active_pid=r.pid WHERE s.slot_name='{name}' AND r.state='streaming'") == "1",
                     writer)
                assert json.loads((work / "checkpoint/root.json").read_text())["checkpointed_lsn"] > 0
                assert duckdb.sql(f"SELECT id, payload = unhex(repeat('ff', {width})) "
                                  f"FROM iceberg_scan('{work}/table') ORDER BY id").fetchall() == [
                                      (i, True) for i in range(1, rows + 1)]
            finally:
                writer.terminate()
                writer.wait()
        sql(f"SELECT pg_drop_replication_slot('{name}')")
        sql(f"DROP PUBLICATION {name}; DROP TABLE {name}")
        outcome = "rejected before COPY" if rejection else "copied and verified"
        print(name, rows, "rows of", width, "payload bytes", outcome, flush=True)


def mixed_size_copy(directory):
    width = 62 << 20
    sql("CREATE TABLE mixed_copy(id integer PRIMARY KEY, payload bytea); "
        f"INSERT INTO mixed_copy VALUES(1, decode(repeat('ff', {width}), 'hex')); "
        "INSERT INTO mixed_copy SELECT id, ''::bytea FROM generate_series(2, 300000) id; "
        "CREATE PUBLICATION mixed_copy FOR TABLE mixed_copy")
    work = directory / "mixed_copy"
    cfg = directory / "mixed_copy.toml"
    cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
max_wire_frame_bytes = 1073741824
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "mixed_copy"
publication = "mixed_copy"
namespace = "public"
table = "mixed_copy"
''')
    frontier = 0
    for cold in (False, True):
        if cold:
            shutil.rmtree(work / "index")
        writer = sp.Popen([BIN, "run", "--config", cfg])
        try:
            wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                             "ON s.active_pid=r.pid WHERE s.slot_name='mixed_copy' AND r.state='streaming'") == "1",
                 writer, timeout=240)
            cut = json.loads((work / "checkpoint/root.json").read_text())["checkpointed_lsn"]
            assert cut >= frontier and cut > 0
            frontier = cut
            wait(lambda: sql("SELECT confirmed_flush_lsn - '0/0'::pg_lsn >= "
                             f"{cut} FROM pg_replication_slots WHERE slot_name='mixed_copy'") == "t", writer)
            assert len(local_snapshots(work, "")) == 1
            scan = f"iceberg_scan('{work}/table')"
            assert duckdb.sql(f"SELECT count(*), count(distinct id), min(id), max(id), "
                              f"count(*) FILTER (id > 1 AND octet_length(payload) = 0) FROM {scan}").fetchall()[0] == (
                                  300000, 300000, 1, 300000, 299999)
            assert duckdb.sql(f"SELECT payload = unhex(repeat('ff', {width})) FROM {scan} WHERE id = 1").fetchall()[0] == (True,)
        finally:
            writer.terminate()
            writer.wait()
    sql("SELECT pg_drop_replication_slot('mixed_copy')")
    sql("DROP PUBLICATION mixed_copy; DROP TABLE mixed_copy")
    print("COPY wire=1 GiB, rows=300000, jumbo=62 MiB, checkpoint and feedback verified, cold restart verified", flush=True)


def spilled_bootstrap(directory):
    sql("CREATE TABLE a(id integer PRIMARY KEY); INSERT INTO a VALUES(1); "
        "CREATE TABLE b(id integer PRIMARY KEY, t text); "
        "INSERT INTO b VALUES(2, repeat('x', 33554432)); "
        "CREATE PUBLICATION spilled_pub FOR TABLE a,b")
    work = directory / "spilled"
    cfg = directory / "spilled.toml"
    cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
max_wire_frame_bytes = 1_031_733_248
tx_spool_threshold_bytes = 1
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "spilled"
publication = "spilled_pub"
namespace = "public"
tables = ["a","b"]
''')
    cmd = [BIN, "run", "--config", cfg]
    failed = sp.run(cmd, capture_output=True, text=True, timeout=60,
                    env=dict(os.environ, POSTBERG_TEST_CRASH_AFTER_LEASE="b"))
    assert failed.returncode and "injected crash after lease" in failed.stderr, failed.stderr
    checkpoint = work / "checkpoint"
    root = json.loads((checkpoint / "root.json").read_text())
    def manifest(kind):
        digest = bytes(root[f"{kind}_manifest_sha256"]).hex()
        return json.loads((checkpoint / (kind + "s") / f"{digest}.bin").read_text())["Inline"]

    assert root["checkpointed_lsn"] == 0 and not manifest("intent")
    lease, = manifest("lease").values()
    assert lease["binding"]["source_relation_incarnation"]["table_oid"] == int(sql("SELECT 'b'::regclass::oid"))
    first = local_snapshots(work, "a")
    assert len(first) == 1 and not local_snapshots(work, "b")
    for name in ("a", "b"):
        shutil.rmtree(work / name / "index")
    writer = sp.Popen(cmd)
    try:
        wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                         "ON s.active_pid=r.pid WHERE s.slot_name='spilled' AND r.state='streaming'") == "1",
             writer)
        root = json.loads((checkpoint / "root.json").read_text())
        assert root["checkpointed_lsn"] > 0 and not manifest("intent") and not manifest("lease")
        assert local_snapshots(work, "a") == first and len(local_snapshots(work, "b")) == 1
        assert duckdb.sql(f"SELECT id FROM iceberg_scan('{work}/a/table')").fetchall() == [(1,)]
        assert duckdb.sql(f"SELECT id, t = repeat('x', 33554432) FROM iceberg_scan('{work}/b/table')").fetchall() == [(2, True)]
        print("Cold restart after B lease recovered A and copied B's 32 MiB spill under 2 GiB", flush=True)
    finally:
        writer.terminate()
        writer.wait()
    sql("SELECT pg_drop_replication_slot('spilled')")
    sql("DROP PUBLICATION spilled_pub; DROP TABLE a,b")


def mixed_bootstrap(directory):
    names = [f"mixed_{i}" for i in range(1, 7)]
    sql(";".join(f"CREATE TABLE {name}(id integer PRIMARY KEY); INSERT INTO {name} VALUES({i})"
                 for i, name in enumerate(names, 1)))
    sql("CREATE PUBLICATION mixed_pub FOR TABLE " + ",".join(names))
    work = directory / "mixed"
    cfg = directory / "mixed.toml"
    cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
max_wire_frame_bytes = 1073741824
tx_spool_threshold_bytes = 1
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "mixed"
publication = "mixed_pub"
namespace = "public"
tables = {json.dumps(names)}
''')
    sp.run(["cargo", "test", "-p", "postberg-cli", "--bin", "postberg",
            "interrupt_mixed_bootstrap", "--", "--exact", "--ignored"],
           cwd=ROOT, env=dict(os.environ, POSTBERG_MIXED_CONFIG=str(cfg)), check=True)

    assert all(not local_snapshots(work, name) for name in names[:5])
    sixth = local_snapshots(work, names[5])
    assert len(sixth) == 1
    for name in names:
        shutil.rmtree(work / name / "index")
    writer = sp.Popen([BIN, "run", "--config", cfg])
    try:
        wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                         "ON s.active_pid=r.pid WHERE s.slot_name='mixed' AND r.state='streaming'") == "1",
             writer)
        assert json.loads((work / "checkpoint/root.json").read_text())["checkpointed_lsn"] > 0
        assert local_snapshots(work, names[5]) == sixth
        for i, name in enumerate(names, 1):
            assert len(local_snapshots(work, name)) == 1
            path = work / name / "table"
            assert duckdb.sql(f"SELECT id FROM iceberg_scan('{path}')").fetchall() == [(i,)]
        print("Six-table cold restart recovered table 6 and copied tables 1-5 under 2 GiB", flush=True)
    finally:
        writer.terminate()
        writer.wait()
    sql("SELECT pg_drop_replication_slot('mixed')")
    sql("DROP PUBLICATION mixed_pub; DROP TABLE " + ",".join(names))


def wide_bootstrap(directory):
    names = [f"wide_{i:03}" for i in range(200)]
    columns = ",".join(f"attribute_with_long_descriptive_column_name_{i:03} integer" for i in range(100))
    sql(f"CREATE TABLE wide_template(id integer PRIMARY KEY,{columns})")
    sql(";".join(f"CREATE TABLE {name}(LIKE wide_template INCLUDING ALL)" for name in names))
    sql("CREATE PUBLICATION wide_pub FOR TABLE " + ",".join(names))
    work = directory / "wide"
    cfg = directory / "wide.toml"
    cfg.write_text(f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "wide"
publication = "wide_pub"
namespace = "public"
tables = {json.dumps(names)}
''')
    cmd = [BIN, "run", "--config", cfg]
    checkpoint = work / "checkpoint"
    sp.run(["cargo", "test", "-p", "postberg-cli", "--bin", "postberg",
            "live_contract_under_publication_pressure", "--", "--exact", "--ignored"],
           cwd=ROOT, env=dict(os.environ, POSTBERG_WIDE_CONFIG=str(cfg)), check=True)
    failed = sp.run(cmd, capture_output=True, timeout=30, text=True,
                    env=dict(os.environ, POSTBERG_TEST_SLOT_CRASH="before-create"))
    assert failed.returncode and "injected slot crash before-create" in failed.stderr, failed.stderr
    claim = checkpoint / "creating-slot.json"
    assert claim.stat().st_size <= 1 << 20
    assert len(json.loads(claim.read_text())["attribute_shards"]) == len(names)
    assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='wide'") == "0"
    for attempt in range(2):
        writer = sp.Popen(cmd)
        try:
            wait(lambda: sql("SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                             "ON s.active_pid=r.pid WHERE s.slot_name='wide' AND r.state='streaming'") == "1",
                 writer)
            assert json.loads((checkpoint / "root.json").read_text())["checkpointed_lsn"] > 0
            assert not claim.exists()
            shards = list((checkpoint / "attributes").glob("*.bin"))
            assert len(shards) == len(names) and sum(p.stat().st_size for p in shards) > 1 << 20
            assert all(p.stat().st_size <= 1 << 20 for p in shards + list((checkpoint / "slot").glob("*.json")))
            print("200 wide tables", "restarted" if attempt else "bootstrapped",
                  "with", len(shards), "bounded evidence shards", flush=True)
        finally:
            writer.terminate()
            writer.wait()
        wait(lambda: sql("SELECT NOT active FROM pg_replication_slots WHERE slot_name='wide'") == "t")
    # Force real WAL removal in this disposable cluster. PostgreSQL keeps
    # confirmed_flush_lsn, so the numeric frontier alone still looks usable.
    before = (checkpoint / "root.json").read_bytes()
    confirmed = sql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='wide'")
    assert confirmed
    sql("ALTER SYSTEM SET max_slot_wal_keep_size = '0'")
    try:
        sql("SELECT pg_reload_conf()")
        wait(lambda: sql("SHOW max_slot_wal_keep_size") == "0")
        for _ in range(3):
            sql("SELECT pg_logical_emit_message(false,'test','advance'),pg_switch_wal()")
        sql("CHECKPOINT")
        assert sql("SELECT restart_lsn IS NULL AND confirmed_flush_lsn = "
                   f"'{confirmed}' FROM pg_replication_slots WHERE slot_name='wide'") == "t"
        for action in ("run", "compact"):
            failed = sp.run([BIN, action, "--config", cfg], capture_output=True, timeout=20, text=True)
            assert failed.returncode and "required WAL unavailable" in failed.stderr, failed.stderr
            assert (checkpoint / "root.json").read_bytes() == before
        print("Invalidated slot with confirmed LSN", confirmed,
              "rejected before run and compact takeover", flush=True)
    finally:
        sql("ALTER SYSTEM RESET max_slot_wal_keep_size")
        sql("SELECT pg_reload_conf()")
        wait(lambda: sql("SHOW max_slot_wal_keep_size") == "-1")
    sql("SELECT pg_drop_replication_slot('wide')")
    sql("DROP PUBLICATION wide_pub; DROP TABLE wide_template," + ",".join(names))


def older_xid_truncate(cmd):
    # The same XID blocking snapshot construction now needs the guard's lock.
    with sp.Popen(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], stdin=sp.PIPE,
                  stdout=sp.PIPE, text=True) as blocker:
        blocker.stdin.write("BEGIN; SELECT txid_current();\n")
        blocker.stdin.flush()
        assert blocker.stdout.readline().strip().isdigit()
        writer = sp.Popen(cmd, stderr=sp.PIPE, text=True)
        try:
            wait(lambda: sql("SELECT count(*) FROM pg_stat_activity WHERE state='active' "
                             "AND query LIKE 'CREATE_REPLICATION_SLOT bootstrap LOGICAL%'") == "1", writer)
            blocker.stdin.write("TRUNCATE bootstrap; ROLLBACK; SELECT 1;\n")
            blocker.stdin.flush()
            wait(lambda: sql("SELECT count(*) FROM pg_locks WHERE relation='bootstrap'::regclass "
                             "AND mode='AccessExclusiveLock' AND NOT granted") == "1", writer)
            _, message = writer.communicate(timeout=13)
            assert writer.returncode and ("lock timeout" in message or "slot export timed out" in message), message
            assert blocker.communicate(timeout=5)[0].strip() == "1"
            assert sql("SELECT count(*) FROM pg_locks WHERE relation='bootstrap'::regclass") == "0"
            assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='bootstrap'") == "0"
            print("Older XID TRUNCATE resumed after bounded slot export, guard released", flush=True)
        finally:
            if writer.poll() is None:
                writer.kill()
                writer.wait()


def locked_export(cmd, temporary):
    # Make CREATE_REPLICATION_SLOT wait for an older writing transaction.
    # This samples the actual lock *during* export, before COPY can run.
    with sp.Popen(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], stdin=sp.PIPE,
                  stdout=sp.PIPE, text=True) as blocker:
        blocker.stdin.write("BEGIN; SELECT txid_current();\n")
        blocker.stdin.flush()
        assert blocker.stdout.readline().strip().isdigit()
        writer = sp.Popen(cmd, stderr=sp.PIPE, text=True)
        try:
            spec = "postberg_% TEMPORARY" if temporary else "bootstrap"
            wait(lambda: sql("SELECT count(*) FROM pg_stat_activity WHERE state='active' "
                             f"AND query LIKE 'CREATE_REPLICATION_SLOT {spec} LOGICAL%'") == "1", writer)
            assert sql("SELECT count(*) FROM pg_locks WHERE relation='bootstrap'::regclass "
                       "AND mode='AccessShareLock' AND granted") == "1"
            blocked = sp.run(["psql", "-XAt", "-c", "SET lock_timeout='100ms'; TRUNCATE bootstrap"],
                             capture_output=True, text=True, timeout=5)
            assert blocked.returncode and "lock timeout" in blocked.stderr, blocked.stderr
            blocker.stdin.write("ROLLBACK;\n")
            blocker.stdin.flush()
            _, message = writer.communicate(timeout=30)
            assert writer.returncode and "COPY exceeds pre-allocation limit" in message, message
            print("TRUNCATE blocked during", "temporary" if temporary else "owned", "snapshot export", flush=True)
        finally:
            if writer.poll() is None:
                writer.kill()
                writer.wait()


def bootstrap_faults(directory):
    """Exercise preflight, interrupted COPY and a durably staged first POST."""
    import http.server
    import threading
    from urllib.error import HTTPError

    sql("CREATE ROLE copier LOGIN REPLICATION PASSWORD 'postberg-local'; "
        "CREATE TABLE bootstrap(id bigint PRIMARY KEY, name text, payload text); "
        "INSERT INTO bootstrap VALUES(1,'first','retained'); "
        "CREATE PUBLICATION bootstrap_pub FOR TABLE bootstrap")
    class Proxy(http.server.BaseHTTPRequestHandler):
        block = True

        def forward(self):
            data = self.rfile.read(int(self.headers["Content-Length"])) if self.command == "POST" else None
            if self.block and self.command == "POST" and self.path.endswith("/bootstrap"):
                self.send_error(503)
                return
            try:
                response = urlopen(Request(TABLES + self.path.rstrip("/"), data=data,
                                           headers={"Content-Type": "application/json"}))
            except HTTPError as exc:
                response = exc
            self.send_response(response.code)
            self.end_headers()
            self.wfile.write(response.read())

        do_GET = do_POST = forward

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    cfg = directory / "bootstrap.toml"
    cmd = [BIN, "run", "--config", cfg]
    def configure(epoch, prefix="s3://warehouse/checkpoints/bootstrap"):
        cfg.write_text(f'''directory = "{directory / 'bootstrap'}"
spool_dir = "{directory / 'bootstrap'}/spool"
allow_tmp_spool = true
checkpoint_location = "{prefix}"
writer_epoch = {epoch}
[source]
host = "127.0.0.1"
port = 55485
user = "copier"
database = "postgres"
slot = "bootstrap"
publication = "bootstrap_pub"
namespace = "public"
table = "bootstrap"
[remote]
tables_url = "http://127.0.0.1:{server.server_port}"
table = "bootstrap"
location = "s3://warehouse/demo/bootstrap"
endpoint = "{S3}"
region = "us-east-1"

[retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true
''')
    def reject(reason):
        test = sp.run(cmd, capture_output=True, timeout=30, text=True)
        assert test.returncode and reason in test.stderr, test.stderr

    try:
        configure(1)
        sql("ALTER TABLE bootstrap REPLICA IDENTITY FULL; ALTER TABLE bootstrap DROP CONSTRAINT bootstrap_pkey; "
            "ALTER TABLE bootstrap ADD PRIMARY KEY(id) DEFERRABLE INITIALLY DEFERRED")
        sql("INSERT INTO bootstrap VALUES(2,'other','retained'); UPDATE bootstrap SET id=3-id")
        reject("non-deferrable primary key")
        sql("DELETE FROM bootstrap WHERE id=1; UPDATE bootstrap SET id=1")
        sql("ALTER TABLE bootstrap DROP CONSTRAINT bootstrap_pkey; ALTER TABLE bootstrap ADD PRIMARY KEY(id); "
            "ALTER TABLE bootstrap REPLICA IDENTITY DEFAULT; GRANT SELECT ON bootstrap TO copier; "
            "ALTER TABLE bootstrap ENABLE ROW LEVEL SECURITY; CREATE POLICY hide ON bootstrap USING (false)")
        reject("RLS prevents complete visibility")
        sql("ALTER TABLE bootstrap DISABLE ROW LEVEL SECURITY; REVOKE SELECT ON bootstrap FROM copier")
        faults = [("SET (publish='insert,update,delete')", "requires INSERT")]
        if int(sql("SHOW server_version_num")) >= 150000:
            faults += [
                ("SET TABLE bootstrap WHERE (id>0)", "row filter"),
                ("SET TABLE bootstrap (id,name)", "column list"),
            ]
        for change, reason in faults:
            sql("ALTER PUBLICATION bootstrap_pub " + change)
            reject(reason)
            sql("ALTER PUBLICATION bootstrap_pub SET (publish='insert,update,delete,truncate'); "
                "ALTER PUBLICATION bootstrap_pub SET TABLE bootstrap")
            assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='bootstrap'") == "0"
        reject("permission denied")
        assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='bootstrap'") == "0"
        sql("GRANT SELECT ON bootstrap TO copier")
        # Keep each path component below MinIO's filesystem limit.
        long_prefix = ("s3://warehouse/checkpoints/" + ("x" * 200 + "/") * 3).ljust(769, "x")
        for epoch, prefix, limit in [(0, "s3://warehouse/checkpoints/epoch-zero", None),
                                     (1, long_prefix, None),
                                     (1, "s3://warehouse/checkpoints/tiny-frame", 128)]:
            configure(epoch, prefix)
            if limit:
                cfg.write_text(f"max_wire_frame_bytes = {limit}\n" + cfg.read_text())
            reject("invalid max_wire_frame_bytes" if limit else "invalid checkpoint prefix or epoch")
            assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='bootstrap'") == "0"
            claim = S3 + "/" + prefix.removeprefix("s3://") + "/creating-slot.json"
            status = sp.check_output(["curl", "-sS", "-o", os.devnull, "-w", "%{http_code}", claim,
                                      "--aws-sigv4", "aws:amz:us-east-1:s3",
                                      "--user", "postberg:postberg-local"], text=True)
            assert status == "404", status
            print(f"Rejected writer_epoch={epoch}, {len(prefix)}-byte prefix, frame limit={limit} without claim or slot", flush=True)
        configure(1)
        for phase in ("before-create", "after-create"):
            failed = sp.run(cmd, capture_output=True, timeout=30, text=True,
                            env=dict(os.environ, POSTBERG_TEST_SLOT_CRASH=phase))
            assert failed.returncode and f"injected slot crash {phase}" in failed.stderr, failed.stderr
            if phase == "before-create":
                sql("SELECT pg_create_logical_replication_slot('bootstrap','pgoutput')")
            reject("ambiguous slot incarnation")
            sql("SELECT pg_drop_replication_slot('bootstrap')")
        older_xid_truncate(cmd)
        sql("UPDATE bootstrap SET payload=repeat('x', 200000)")
        for epoch in (1, 2):
            configure(epoch)
            cfg.write_text("max_wire_frame_bytes = 65536\n" + cfg.read_text())
            locked_export(cmd, epoch == 2)
            assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='bootstrap'") == "1"
        sql("UPDATE bootstrap SET payload='retained'")
        configure(3)
        reject("UNKNOWN")
        assert not table("bootstrap")["metadata"].get("snapshots")
        sql("REVOKE SELECT ON bootstrap FROM copier")
        # Exhaust all spare slots. A new COPY or temporary export cannot succeed.
        quota = int(sql("SHOW max_replication_slots"))
        for i in range(quota - 1):
            sql(f"SELECT pg_create_logical_replication_slot('occupied_{i}', 'pgoutput')")
        Proxy.block = False
        configure(4)
        writer = sp.Popen(cmd)
        try:
            verify("bootstrap", writer)
            target = sql("SELECT pg_current_wal_lsn()")
            # Irrelevant logical messages must not postpone the verified marker.
            noisy = sp.Popen(["psql", "-XAt", "-c",
                              "SELECT pg_logical_emit_message(false,'foreign','noise'),pg_sleep(0.1) FROM generate_series(1,50)"],
                             stdout=sp.DEVNULL)
            wait(lambda: sql(f"SELECT confirmed_flush_lsn > '{target}' FROM pg_replication_slots "
                             "WHERE slot_name='bootstrap'") == "t", writer)
            assert noisy.poll() is None
            noisy.wait(timeout=10)
            before = table("bootstrap")["metadata"]["current-snapshot-id"]
            sql("ALTER TABLE bootstrap DROP COLUMN payload; ALTER TABLE bootstrap ADD COLUMN payload text; "
                "INSERT INTO bootstrap VALUES(2,'second','new incarnation')")
            assert writer.wait(timeout=15) != 0
            assert table("bootstrap")["metadata"]["current-snapshot-id"] == before
            configure(5)
            reject("lineage or membership changed")
        finally:
            writer.terminate()
            writer.wait()
        for i in range(quota - 1):
            sql(f"SELECT pg_drop_replication_slot('occupied_{i}')")
        sql("SELECT pg_drop_replication_slot('bootstrap')")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def run(directory, version, smoke=False):
    name = f"items{version}"
    cfg = directory / (name + ".toml")
    cfg.write_text(f'''directory = "{directory / name}"
spool_dir = "{directory / name}/spool"
allow_tmp_spool = true
checkpoint_location = "s3://warehouse/checkpoints/{name}"
writer_epoch = 1
iceberg_version = {version}

[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "{name}"
publication = "pub{version}"
namespace = "public"
table = "{name}"

[remote]
tables_url = "{TABLES}"
table = "{name}"
location = "s3://warehouse/demo/{name}"
endpoint = "{S3}"
region = "us-east-1"

[retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true
''')
    sql(f"""CREATE TABLE {name}(id bigint primary key,name text,payload text);
        CREATE PUBLICATION pub{version} FOR TABLE {name};
        INSERT INTO {name} VALUES (1,'old',(SELECT string_agg(md5(i::text),'')
            FROM generate_series(1,500)i)), (2,'remove',null)""")
    def transfer(old):
        # The isolated test catalog has completed all POSTs before transfer.
        cfg.write_text(cfg.read_text().replace(f"writer_epoch = {old}", f"writer_epoch = {old+1}"))

    cmd = [str(BIN), "run", "--config", str(cfg)]
    receipt = directory / f"{name}.log"
    if smoke:
        proc = sp.Popen(cmd)
    else:
        with receipt.open("w") as log:
            proc = sp.Popen(cmd, stderr=log, env=dict(os.environ, POSTBERG_TEST_LOST_ROOT="1"))
    try:
        verify(name, proc)
        sql(f"""UPDATE {name} SET name='new' WHERE id=1;
            DELETE FROM {name} WHERE id=2;
            INSERT INTO {name} SELECT i,'streamed',repeat('X',200) FROM generate_series(10,1009)i""")
        verify(name, proc)
        proc.kill()
        proc.wait()
        if not smoke:
            assert "injected lost successful root CAS" in receipt.read_text(), receipt.read_text()
        shutil.rmtree(directory / name)
        sql(f"UPDATE {name} SET name='recovered' WHERE id=1")
        transfer(1)
        proc = sp.Popen(cmd)
        verify(name, proc)
        if smoke:
            print("Packaged executable passed COPY, streaming, feedback and cold restart:", BIN, flush=True)
            return
        for i in range(20):
            sql(f"UPDATE {name} SET name='version{i}' WHERE id={i+10}")
        sql(f"DELETE FROM {name} WHERE id BETWEEN 20 AND 26")
        verify(name, proc)
    finally:
        proc.terminate()
        proc.wait()
    transfer(2)
    sp.run([BIN, "compact", "--config", cfg], check=True)
    verify(name)
    transfer(3)
    proc = sp.Popen(cmd)
    try:
        sql(f"TRUNCATE {name}; INSERT INTO {name} VALUES(-1,'after truncate',null)")
        verify(name, proc)
        before = table(name)["metadata"]["current-snapshot-id"]
        if version == 2:
            sql(f"ALTER TABLE {name} DROP CONSTRAINT {name}_pkey; ALTER TABLE {name} ADD PRIMARY KEY(id)")
        else:
            # No client-side verification can observe the intermediate state.
            proc.send_signal(signal.SIGSTOP)
            try:
                sql(f"ALTER PUBLICATION pub{version} SET (publish='insert,update,truncate')")
                sql(f"DELETE FROM {name}")
                sql(f"ALTER PUBLICATION pub{version} SET (publish='insert,update,delete,truncate')")
            finally:
                proc.send_signal(signal.SIGCONT)
        assert proc.wait(timeout=15) != 0
        assert table(name)["metadata"]["current-snapshot-id"] == before
        transfer(4)
        rejected = sp.run(cmd, capture_output=True, timeout=15, text=True)
        assert rejected.returncode and "lineage or membership changed" in rejected.stderr, rejected.stderr
    finally:
        proc.terminate()
        proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", type=Path, metavar="EXECUTABLE",
                        help="exercise a packaged executable without debug fault injection")
    args = parser.parse_args()
    if args.smoke:
        BIN = args.smoke.resolve(strict=True)
    else:
        sp.run(["cargo", "build", "--bin", "postberg"], cwd=ROOT, check=True)
    duckdb.sql("INSTALL httpfs; INSTALL iceberg; LOAD httpfs; LOAD iceberg")
    duckdb.sql("SET http_proxy=''; CREATE SECRET (TYPE s3, KEY_ID 'postberg', "
               "SECRET 'postberg-local', REGION 'us-east-1', URL_STYLE 'path', "
               "ENDPOINT '127.0.0.1:59085', USE_SSL false)")
    try:
        sp.run(COMPOSE + ["up", "-d"], check=True)
        wait(lambda: sql("SELECT 1") == "1")
        wait(lambda: urlopen(REST, timeout=2).status == 200)
        wait(lambda: urlopen(S3 + "/minio/health/ready", timeout=2).status == 200)
        sp.run(["curl", "-fsS", "-X", "PUT", S3 + "/warehouse", "--aws-sigv4",
                "aws:amz:us-east-1:s3", "--user", "postberg:postberg-local"], check=True)
        urlopen(Request(REST, data=b'{"namespace":["demo"]}',
                        headers={"Content-Type": "application/json"})).close()
        with tempfile.TemporaryDirectory() as tmp:
            mixed_size_copy(Path(tmp))
            if args.smoke:
                run(Path(tmp), 3, smoke=True)
            else:
                streamed_omission(Path(tmp))
                bootstrap_faults(Path(tmp))
                mixed_bootstrap(Path(tmp))
                spilled_bootstrap(Path(tmp))
                copy_boundary(Path(tmp))
                wide_bootstrap(Path(tmp))
                for fmt in (3, 2):
                    run(Path(tmp), fmt)
    finally:
        sp.run(COMPOSE + ["down", "-v"], check=True)
