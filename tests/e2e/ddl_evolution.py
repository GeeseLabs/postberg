# Copyright 2026 Yu Lei <leiysky@outlook.com>
#
# Licensed under the Goose Community License 1.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License in the LICENSE file at the
# root of this repository.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Real PG16 + Iceberg REST + MinIO E2E for online incremental DDL evolution."""
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess as sp
import tempfile
import time
from urllib.request import Request, urlopen

try:
    import duckdb
except ImportError:
    duckdb = None

ROOT = Path(__file__).resolve().parents[2]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
BIN = TARGET / "debug/postberg"
COMPOSE = [
    "docker",
    "compose",
    "-p",
    "postberg-ddl-" + secrets.token_hex(4),
    "-f",
    str(ROOT / "tests/e2e/compose.yaml"),
]
REST = "http://127.0.0.1:58185/v1/namespaces"
TABLES = REST + "/demo/tables"
S3 = "http://127.0.0.1:59085"
os.environ.update(
    CARGO_TARGET_DIR=str(TARGET),
    PGHOST="127.0.0.1",
    PGPORT="55485",
    PGUSER="postgres",
    PGPASSWORD="postberg-local",
    AWS_ACCESS_KEY_ID="postberg",
    AWS_SECRET_ACCESS_KEY="postberg-local",
    NO_PROXY="localhost,127.0.0.1",
    no_proxy="localhost,127.0.0.1",
)


def sql(stmt):
    return sp.check_output(
        ["psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", stmt],
        text=True,
        stderr=sp.PIPE,
    ).strip()


def wait(check, proc=None, poll=0.15, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc and proc.poll() is not None:
            raise RuntimeError(f"postberg exited unexpectedly with {proc.returncode}")
        try:
            if check():
                return
        except (OSError, sp.CalledProcessError):
            pass
        time.sleep(poll)
    raise TimeoutError(f"timed out waiting for {check}")


def table(name):
    return json.load(urlopen(TABLES + "/" + name, timeout=5))


def wait_caught_up(name, slot, proc=None, min_schema_id=None, min_snapshots=None):
    target_lsn = sql("SELECT pg_current_wal_lsn()") if proc is not None else None

    def ready():
        result = table(name)
        meta = result["metadata"]
        snaps = meta.get("snapshots") or []
        if not snaps:
            return False
        if min_snapshots is not None and len(snaps) < min_snapshots:
            return False
        if min_schema_id is not None and meta["current-schema-id"] < min_schema_id:
            return False
        snap = next(s for s in snaps if s["snapshot-id"] == meta["current-snapshot-id"])
        lsn = snap["summary"]["postberg.lsn"]
        if target_lsn is None:
            return (
                sql(
                    f"SELECT confirmed_flush_lsn >= pg_lsn '{lsn}' "
                    f"FROM pg_replication_slots WHERE slot_name='{slot}'"
                )
                == "t"
            )
        return (
            sql(
                f"SELECT pg_lsn '{lsn}' >= pg_lsn '{target_lsn}' "
                f"AND confirmed_flush_lsn >= pg_lsn '{lsn}' "
                f"FROM pg_replication_slots WHERE slot_name='{slot}'"
            )
            == "t"
        )

    wait(ready, proc, timeout=60)
    return table(name)


def verify_rows(name, slot, select_exprs, proc=None, min_schema_id=None, verifier_bin=None):
    info = wait_caught_up(name, slot, proc=proc, min_schema_id=min_schema_id)
    cols_sql = ", ".join(select_exprs)
    expected = json.loads(
        sql(f"SELECT COALESCE(json_agg(json_build_array({cols_sql}) ORDER BY id), '[]'::json) FROM {name}")
    )
    if verifier_bin is not None:
        env = dict(
            os.environ,
            POSTBERG_E2E_TABLES_URL=TABLES,
            POSTBERG_E2E_TABLE=name,
            POSTBERG_E2E_LOCATION=f"s3://warehouse/demo/{name}",
            POSTBERG_E2E_S3_ENDPOINT=S3,
            POSTBERG_E2E_SLOT=slot,
            POSTBERG_E2E_EXPECTED_JSON=json.dumps(expected),
        )
        sp.run(
            [str(verifier_bin), "verify_rest_iceberg_live_rows", "--exact", "--ignored", "--nocapture"],
            env=env,
            check=True,
        )
    if duckdb is not None:
        path = info["metadata-location"]
        duck_cols = ", ".join(
            f"CAST({expr.split('::')[0]} AS VARCHAR)" if "::text" in expr else expr
            for expr in select_exprs
        )
        actual = duckdb.sql(
            f"SELECT {duck_cols} FROM iceberg_scan('{path}') ORDER BY id"
        ).fetchall()
        assert [list(r) for r in actual] == expected, (actual, expected)
    print(
        f"[OK] {name}: {len(expected)} rows match PostgreSQL (schema-id={info['metadata']['current-schema-id']}, last-column-id={info['metadata']['last-column-id']})",
        flush=True,
    )
    return info


def find_verifier_binary():
    candidates = list((TARGET / "debug" / "deps").glob("online_ddl_e2e-*"))
    candidates += list((TARGET / "debug" / "build" / "postberg-cli").glob("*/out/online_ddl_e2e-*"))
    matches = sorted(candidates, key=lambda p: p.stat().st_mtime, reverse=True)
    for m in matches:
        if os.access(m, os.X_OK) and m.is_file() and "." not in m.name:
            return m
    return None


def write_cfg(cfg_path, work, name, epoch):
    cfg_path.write_text(
        f'''directory = "{work}"
spool_dir = "{work}/spool"
allow_tmp_spool = true
checkpoint_location = "s3://warehouse/checkpoints/{name}"
writer_epoch = {epoch}
iceberg_version = 3

[source]
host = "127.0.0.1"
port = 55485
user = "postgres"
database = "postgres"
slot = "{name}"
publication = "pub_{name}"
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
'''
    )


def run_online_ddl_suite(directory, verifier_bin):
    name = "orders_ddl"
    work = directory / name
    cfg = directory / f"{name}.toml"
    write_cfg(cfg, work, name, epoch=1)

    sql(
        f"""
        CREATE TABLE {name} (
            id bigint PRIMARY KEY,
            score smallint,
            ratio real,
            tag varchar(20000),
            price numeric(10, 2),
            legacy text
        );
        CREATE PUBLICATION pub_{name} FOR TABLE {name};
        INSERT INTO {name} VALUES
            (1, 10, 1.5, (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 500) i), 12.34, 'old-legacy-1'),
            (2, 20, 2.25, 'short-tag', 56.78, 'old-legacy-2');
        """
    )

    log_path = directory / f"{name}.log"
    with log_path.open("w") as log:
        proc = sp.Popen([str(BIN), "run", "--config", str(cfg)], stderr=log)
    try:
        # Phase 1: Initial snapshot (Epoch 0).
        info0 = verify_rows(
            name,
            name,
            ["id::text", "score::text", "ratio::text", "tag", "price::text", "legacy"],
            proc=proc,
            verifier_bin=verifier_bin,
        )
        assert info0["metadata"]["last-column-id"] == 6

        # Phase 2: Online ADD COLUMN with constant DEFAULT and nullable column.
        sql(
            f"""
            ALTER TABLE {name} ADD COLUMN status text DEFAULT 'active';
            ALTER TABLE {name} ADD COLUMN note text;
            ALTER TABLE {name} ADD COLUMN cnt smallint DEFAULT 7;
            INSERT INTO {name} VALUES (3, 30, 3.5, 'v1-tag', 90.12, 'old-legacy-3', 'vip', 'memo', 99);
            """
        )
        info1 = verify_rows(
            name,
            name,
            [
                "id::text",
                "score::text",
                "ratio::text",
                "tag",
                "price::text",
                "legacy",
                "status",
                "note",
                "cnt::text",
            ],
            proc=proc,
            min_schema_id=1,
            verifier_bin=verifier_bin,
        )
        meta1 = info1["metadata"]
        assert meta1["last-column-id"] == 9, meta1
        cur_schema1 = next(
            s for s in meta1["schemas"] if s["schema-id"] == meta1["current-schema-id"]
        )
        fields1 = {f["name"]: f for f in cur_schema1["fields"]}
        assert fields1["status"]["id"] == 7 and fields1["status"]["initial-default"] == "active"
        assert fields1["note"]["id"] == 8 and "initial-default" not in fields1["note"]
        assert fields1["cnt"]["id"] == 9 and fields1["cnt"]["initial-default"] == 7

        # Phase 3: Online RENAME + safe widenings + DROP & RE-ADD same column name + TOAST update!
        sql(
            f"""
            ALTER TABLE {name} RENAME COLUMN tag TO label;
            ALTER TABLE {name} ALTER COLUMN score TYPE bigint;
            ALTER TABLE {name} ALTER COLUMN ratio TYPE double precision;
            ALTER TABLE {name} ALTER COLUMN label TYPE text;
            ALTER TABLE {name} ALTER COLUMN price TYPE numeric(18, 2);
            ALTER TABLE {name} ALTER COLUMN cnt TYPE bigint;
            ALTER TABLE {name} DROP COLUMN legacy;
            ALTER TABLE {name} ADD COLUMN legacy text DEFAULT 'reborn';
            INSERT INTO {name} VALUES (4, 300000000000, 4.125, 'v2-label', 123456789012.34, 'new', NULL, 42, 'fresh-legacy-4');
            UPDATE {name} SET note = 'updated-toast-row' WHERE id = 1;
            """
        )
        info2 = verify_rows(
            name,
            name,
            [
                "id::text",
                "score::text",
                "ratio::text",
                "label",
                "price::text",
                "status",
                "note",
                "cnt::text",
                "legacy",
            ],
            proc=proc,
            min_schema_id=2,
            verifier_bin=verifier_bin,
        )
        meta2 = info2["metadata"]
        assert meta2["last-column-id"] == 10, meta2
        cur_schema2 = next(
            s for s in meta2["schemas"] if s["schema-id"] == meta2["current-schema-id"]
        )
        fields2 = {f["name"]: f for f in cur_schema2["fields"]}
        assert fields2["label"]["id"] == 4, f"RENAME must preserve field_id=4: {fields2['label']}"
        assert fields2["score"]["type"] == "long" and fields2["score"]["id"] == 2
        assert fields2["ratio"]["type"] == "double" and fields2["ratio"]["id"] == 3
        assert fields2["price"]["type"] == "decimal(18, 2)" and fields2["price"]["id"] == 5
        assert fields2["cnt"]["type"] == "long" and fields2["cnt"]["initial-default"] == 7
        assert (
            fields2["legacy"]["id"] == 10
            and fields2["legacy"]["initial-default"] == "reborn"
        ), f"DROP+ADD must allocate fresh field_id=10: {fields2['legacy']}"
    except Exception:
        print("=== postberg stderr ===\n" + log_path.read_text()[-4000:], flush=True)
        raise
    finally:
        proc.terminate()
        proc.wait()

    # Phase 4: Cold restart after wiping local index & spool!
    shutil.rmtree(work)
    write_cfg(cfg, work, name, epoch=2)
    with log_path.open("a") as log:
        proc = sp.Popen([str(BIN), "run", "--config", str(cfg)], stderr=log)
    try:
        sql(f"INSERT INTO {name} VALUES (5, 500, 5.5, 'after-cold', 99.95, 'ok', 'cold', 55, 'post-cold')")
        verify_rows(
            name,
            name,
            [
                "id::text",
                "score::text",
                "ratio::text",
                "label",
                "price::text",
                "status",
                "note",
                "cnt::text",
                "legacy",
            ],
            proc=proc,
            verifier_bin=verifier_bin,
        )
    except Exception:
        print("=== postberg stderr ===\n" + log_path.read_text()[-4000:], flush=True)
        raise
    finally:
        proc.terminate()
        proc.wait()

    # Phase 5: K-way compaction across mixed multi-epoch Parquet files!
    write_cfg(cfg, work, name, epoch=3)
    sp.run([str(BIN), "compact", "--config", str(cfg)], check=True)
    verify_rows(
        name,
        name,
        [
            "id::text",
            "score::text",
            "ratio::text",
            "label",
            "price::text",
            "status",
            "note",
            "cnt::text",
            "legacy",
        ],
        verifier_bin=verifier_bin,
    )
    print("[OK] Multi-epoch compaction verified against PostgreSQL!", flush=True)

    # Phase 6: Destructive DDL (type narrowing) MUST fail closed!
    write_cfg(cfg, work, name, epoch=4)
    before_snap = table(name)["metadata"]["current-snapshot-id"]
    with log_path.open("a") as log:
        proc = sp.Popen([str(BIN), "run", "--config", str(cfg)], stderr=log)
    try:
        wait(
            lambda: sql(
                f"SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r "
                f"ON s.active_pid=r.pid WHERE s.slot_name='{name}' AND r.state='streaming'"
            )
            == "1",
            proc,
        )
        sql(
            f"UPDATE {name} SET score = 10 WHERE id = 4; "
            f"ALTER TABLE {name} ALTER COLUMN score TYPE smallint; "
            f"INSERT INTO {name} VALUES (6, 60, 6.5, 'bad', 1.00, 'ok', NULL, 6, 'bad')"
        )
        rc = proc.wait(timeout=20)
        assert rc != 0, "type narrowing MUST fail closed!"
        assert table(name)["metadata"]["current-snapshot-id"] == before_snap
        # Restarting after destructive narrowing must ALSO fail closed.
        write_cfg(cfg, work, name, epoch=5)
        rejected = sp.run(
            [str(BIN), "run", "--config", str(cfg)],
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert rejected.returncode != 0 and (
            "resnapshot" in rejected.stderr.lower()
            or "lineage or membership changed" in rejected.stderr.lower()
        ), rejected.stderr
        print("[OK] Destructive narrowing DDL failed closed (live + restart)!", flush=True)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    # Phase 7: Volatile table-rewriting default MUST fail closed!
    vname = "volatile_ddl"
    vwork = directory / vname
    vcfg = directory / f"{vname}.toml"
    write_cfg(vcfg, vwork, vname, epoch=1)
    sql(
        f"CREATE TABLE {vname}(id bigint PRIMARY KEY, name text); "
        f"CREATE PUBLICATION pub_{vname} FOR TABLE {vname}; "
        f"INSERT INTO {vname} VALUES (1, 'seed');"
    )
    vlog = directory / f"{vname}.log"
    with vlog.open("w") as log:
        vproc = sp.Popen([str(BIN), "run", "--config", str(vcfg)], stderr=log)
    try:
        verify_rows(vname, vname, ["id::text", "name"], proc=vproc, verifier_bin=verifier_bin)
        vbefore = table(vname)["metadata"]["current-snapshot-id"]
        # Truly volatile default (`random()`) triggers a PG heap rewrite without WAL updates
        # (`atthasdef=true, atthasmissing=false, relfilenode changed`) and MUST fail closed!
        sql(
            f"ALTER TABLE {vname} ADD COLUMN rand_val double precision DEFAULT random(); "
            f"INSERT INTO {vname} VALUES (2, 'after-volatile', 0.5);"
        )
        vrc = vproc.wait(timeout=20)
        assert vrc != 0, "volatile table-rewriting default MUST fail closed!"
        assert table(vname)["metadata"]["current-snapshot-id"] == vbefore
        verr = vlog.read_text()
        assert "volatile or table-rewriting default" in verr, verr[-1000:]
        print("[OK] Volatile table-rewriting ADD COLUMN DEFAULT failed closed!", flush=True)
    finally:
        if vproc.poll() is None:
            vproc.kill()
            vproc.wait()

    # Phase 8: Lagged consecutive DDL (L1: ADD c1 + DML, L2: DROP c1 + ADD c1 same name)
    # MUST fail closed via pg_attribute.xmin MVCC fence instead of misassigning attnum!
    lname = "lag_ddl"
    lwork = directory / lname
    lcfg = directory / f"{lname}.toml"
    write_cfg(lcfg, lwork, lname, epoch=1)
    sql(
        f"CREATE TABLE {lname}(id bigint PRIMARY KEY, name text); "
        f"CREATE PUBLICATION pub_{lname} FOR TABLE {lname}; "
        f"INSERT INTO {lname} VALUES (1, 'seed');"
    )
    llog = directory / f"{lname}.log"
    with llog.open("w") as log:
        lproc = sp.Popen([str(BIN), "run", "--config", str(lcfg)], stderr=log)
    try:
        verify_rows(lname, lname, ["id::text", "name"], proc=lproc, verifier_bin=verifier_bin)
        lbefore = table(lname)["metadata"]["current-snapshot-id"]
    finally:
        lproc.terminate()
        lproc.wait()
    # Execute L1 and L2 in separate committed transactions while Postberg is stopped.
    sql(
        f"BEGIN; "
        f"ALTER TABLE {lname} ADD COLUMN c1 text DEFAULT 'v1'; "
        f"INSERT INTO {lname} VALUES (2, 'from-l1', 'l1-val'); "
        f"COMMIT;"
    )
    sql(
        f"BEGIN; "
        f"ALTER TABLE {lname} DROP COLUMN c1; "
        f"ALTER TABLE {lname} ADD COLUMN c1 text DEFAULT 'v2'; "
        f"INSERT INTO {lname} VALUES (3, 'from-l2', 'l2-val'); "
        f"COMMIT;"
    )
    write_cfg(lcfg, lwork, lname, epoch=2)
    lag_res = sp.run(
        [str(BIN), "run", "--config", str(lcfg)],
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert lag_res.returncode != 0, "lagged DROP+ADD same-name column MUST fail closed!"
    assert table(lname)["metadata"]["current-snapshot-id"] == lbefore
    assert "newer ddl transaction" in lag_res.stderr.lower(), lag_res.stderr[-1500:]
    print("[OK] Lagged consecutive DDL (L1 ADD + L2 DROP/RE-ADD same name) failed closed!", flush=True)


if __name__ == "__main__":
    verifier = find_verifier_binary()
    if verifier is None and duckdb is None:
        raise RuntimeError(
            "Build postberg and online_ddl_e2e test binary first "
            "(or install duckdb) before running ddl_evolution.py"
        )
    if duckdb is not None:
        duckdb.sql("INSTALL httpfs; INSTALL iceberg; LOAD httpfs; LOAD iceberg")
        duckdb.sql(
            "SET http_proxy=''; CREATE SECRET (TYPE s3, KEY_ID 'postberg', "
            "SECRET 'postberg-local', REGION 'us-east-1', URL_STYLE 'path', "
            "ENDPOINT '127.0.0.1:59085', USE_SSL false)"
        )
    sp.run(COMPOSE + ["up", "-d"], check=True)
    try:
        wait(lambda: sql("SELECT 1") == "1")
        wait(
            lambda: sp.run(
                [
                    "curl",
                    "-fsS",
                    "-X",
                    "PUT",
                    S3 + "/warehouse",
                    "--aws-sigv4",
                    "aws:amz:us-east-1:s3",
                    "--user",
                    "postberg:postberg-local",
                ],
                stdout=sp.DEVNULL,
                stderr=sp.DEVNULL,
            ).returncode
            == 0
        )
        wait(
            lambda: urlopen(
                Request(
                    REST,
                    data=b'{"namespace":["demo"]}',
                    headers={"Content-Type": "application/json"},
                ),
                timeout=5,
            ).status
            == 200
        )
        with tempfile.TemporaryDirectory(prefix="postberg-ddl-e2e-") as tmp:
            run_online_ddl_suite(Path(tmp), verifier)
    finally:
        sp.run(COMPOSE + ["down", "-v"], check=False)
