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

"""Exercise replication, binary COPY and streaming on a disposable TLS-only PostgreSQL."""
import os
from pathlib import Path
import socket
import subprocess as sp
import tempfile
import time

pg = Path(sp.check_output(["pg_config", "--bindir"], text=True).strip())
binary = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug/postberg"
sp.run(["cargo", "build", "--bin", "postberg"], check=True)


def run(work, host, mode, ca, success):
    config = work / "postberg.toml"
    slot = mode.replace("-", "_") + ("_ca" if ca else "")
    config.write_text(f'''directory = "{work / slot}"
spool_dir = "{work / slot}/spool"
allow_tmp_spool = true
[source]
host = "{host}"
port = {port}
user = "postgres"
database = "postgres"
publication = "postberg_pub"
slot = "{slot}"
namespace = "public"
table = "items"
sslmode = "{mode}"
''' + (f'sslrootcert = "{work}/ca.pem"\n' if ca else ""))
    command = [binary, "run", "--config", config]
    if not success:
        proc = sp.run(command, capture_output=True, timeout=10)
        assert proc.returncode and b"certificate" in proc.stderr.lower(), proc.stderr
        return
    with sp.Popen(command) as writer:
        try:
            for sequence in (1, 2):
                for _ in range(200):
                    assert writer.poll() is None
                    if (work / slot / "table/metadata/version-hint.text").exists():
                        status = sp.check_output([binary, "status", "--config", config], text=True)
                        if f"sequence={sequence} " in status:
                            break
                    time.sleep(0.05)
                else:
                    raise TimeoutError(mode)
                if sequence == 1:
                    sql("UPDATE items SET n = n + 1")
        finally:
            writer.terminate()


with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    data = work / "data"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    os.environ.update(PGHOST=directory, PGPORT=str(port), PGUSER="postgres",
                      PGDATABASE="postgres", PGPASSWORD="tls-test")
    def sql(stmt):
        sp.run([pg / "psql", "-X", "-v", "ON_ERROR_STOP=1", "-c", stmt], check=True)
    (work / "pw").write_text(os.environ["PGPASSWORD"])
    sp.run([pg / "initdb", "-D", data, "-U", "postgres", "--pwfile", work / "pw",
            "--auth-local=trust", "--auth-host=scram-sha-256"], check=True, stdout=sp.DEVNULL)
    (data / "pg_hba.conf").write_text("local all all trust\nhostssl all all 127.0.0.1/32 scram-sha-256\n")
    for args in [
        "req -x509 -newkey rsa:2048 -nodes -subj /CN=test-ca -keyout ca.key -out ca.pem",
        "req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr",
        "x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -extfile san -out server.crt",
    ]:
        (work / "san").write_text("subjectAltName=DNS:localhost\n")
        sp.run(["openssl", *args.split()], cwd=work, check=True, stderr=sp.DEVNULL)
    (work / "server.key").chmod(0o600)
    with (data / "postgresql.conf").open("a") as f:
        f.write(f"""wal_level=logical
listen_addresses='127.0.0.1'
unix_socket_directories='{work}'
port={port}
ssl=on
ssl_cert_file='{work}/server.crt'
ssl_key_file='{work}/server.key'
""")
    ctl = [pg / "pg_ctl", "-D", data, "-w"]
    sp.run([*ctl, "-l", work / "server.log", "start"], check=True)
    try:
        sql("CREATE TABLE items(id int PRIMARY KEY, n int, t text); INSERT INTO items VALUES(1,1,'alias'); "
            "CREATE PUBLICATION postberg_pub FOR TABLE items")
        run(work, "127.0.0.1", "prefer", False, True)
        run(work, "127.0.0.1", "require", False, True)
        run(work, "127.0.0.1", "verify-ca", False, False)
        run(work, "127.0.0.1", "verify-ca", True, True)
        run(work, "127.0.0.1", "verify-full", True, False)
        run(work, "localhost", "verify-full", True, True)

        # Live PostgreSQL M2-D verification: preflight equivalence + negative counterexamples
        # (`bpchar` PK and `DEFERRABLE` PK) + live `xid8`-fenced chunk backfill with `postberg.wm`.
        m2d_cfg = work / "m2d.toml"
        m2d_cfg.write_text(f'''directory = "{work / "m2d"}"
spool_dir = "{work / "m2d/spool"}"
allow_tmp_spool = true
[source]
host = "localhost"
port = {port}
user = "postgres"
database = "postgres"
publication = "postberg_pub"
slot = "m2d_live_slot"
namespace = "public"
table = "items"
sslmode = "verify-full"
sslrootcert = "{work}/ca.pem"
''')
        sql("INSERT INTO items VALUES(2,20,'b'),(3,30,'c'),(4,40,'d'),(5,50,'e')")
        pf = sp.run([binary, "preflight", "--config", m2d_cfg], capture_output=True, text=True)
        assert pf.returncode == 0 and "preflight ok:" in pf.stdout and "pk_codec=1" in pf.stdout, (
            f"preflight failed (rc={pf.returncode})\nstdout:\n{pf.stdout}\nstderr:\n{pf.stderr}"
        )

        bf = sp.run(
            [binary, "backfill", "--config", m2d_cfg, "--chunk-max-rows", "2"],
            capture_output=True,
            text=True,
        )
        assert bf.returncode == 0 and "backfill ok:" in bf.stdout and "chunks=3 rows=5 complete=true" in bf.stdout, (
            f"backfill failed (rc={bf.returncode})\nstdout:\n{bf.stdout}\nstderr:\n{bf.stderr}"
        )

        # Counterexample 1: bpchar (char(4)) primary key MUST be rejected fail-closed.
        sql("CREATE TABLE bad_bpchar(id char(4) PRIMARY KEY, v int); ALTER PUBLICATION postberg_pub ADD TABLE bad_bpchar")
        bad_bpchar_cfg = work / "bad_bpchar.toml"
        bad_bpchar_cfg.write_text(m2d_cfg.read_text().replace('table = "items"', 'table = "bad_bpchar"'))
        r1 = sp.run([binary, "preflight", "--config", bad_bpchar_cfg], capture_output=True, text=True)
        assert r1.returncode != 0 and "bpchar" in r1.stderr.lower(), r1.stderr

        # Counterexample 2: deferrable primary key MUST be rejected fail-closed.
        sql("CREATE TABLE bad_defer(id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, v int); ALTER PUBLICATION postberg_pub ADD TABLE bad_defer")
        bad_defer_cfg = work / "bad_defer.toml"
        bad_defer_cfg.write_text(m2d_cfg.read_text().replace('table = "items"', 'table = "bad_defer"'))
        r2 = sp.run([binary, "preflight", "--config", bad_defer_cfg], capture_output=True, text=True)
        assert r2.returncode != 0 and ("defer" in r2.stderr.lower() or "immediate" in r2.stderr.lower()), r2.stderr
    finally:
        sp.run([*ctl, "stop"], check=True)
