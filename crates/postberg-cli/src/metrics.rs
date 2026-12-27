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

//! Read-only monitoring. Snapshot before formatting or doing network I/O.
use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::thread::{self};
use std::time::Duration;
use std::time::Instant;

use postberg_pg::lsn_text;
use serde::Serialize;

use crate::error::Result;
use crate::error::failure;

pub(crate) fn estimated_rows(state: &postberg_iceberg::State) -> u64 {
    state
        .files
        .iter()
        .map(|(id, file)| {
            let deleted = state.stats.get(id).map_or(0, |stats| stats.deleted);
            file.count.saturating_sub(deleted)
        })
        .sum()
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct TableStatus {
    pub committed_lsn: u64,
    pub snapshot_id: Option<u64>,
    pub rows: u64,
    pub files: u64,
    pub lag_bytes: u64,
    pub compaction_debt_bytes: u64,
    pub backfill_rows: u64,
    pub backfill_total_rows: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StatusReport {
    pub healthy: bool,
    pub ready: bool,
    pub phase: String,
    pub shutting_down: bool,
    pub memory_used_bytes: u64,
    pub memory_limit_bytes: u64,
    pub disk_used_bytes: u64,
    pub disk_limit_bytes: u64,
    pub index_cache_bytes: u64,
    pub index_sst_bytes: u64,
    pub s3_data_limit: usize,
    pub s3_data_in_flight: usize,
    pub s3_control_limit: usize,
    pub s3_control_in_flight: usize,
    pub wal_lag_bytes: u64,
    pub wal_tte_seconds: Option<u64>,
    pub gc_runs: u64,
    pub gc_expired_snapshots: u64,
    pub gc_deleted_objects: u64,
    pub gc_deleted_metadata_files: u64,
    pub gc_errors: u64,
    pub tables: BTreeMap<String, TableStatus>,
}

fn optional(n: Option<u64>) -> String {
    n.map_or_else(|| "-".into(), |v| v.to_string())
}

impl fmt::Display for StatusReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "phase={} healthy={} ready={} shutting_down={}",
            self.phase, self.healthy, self.ready, self.shutting_down
        )?;
        writeln!(
            f,
            "memory={}/{} disk={}/{} index_cache={} index_sst={} (bytes)",
            self.memory_used_bytes,
            self.memory_limit_bytes,
            self.disk_used_bytes,
            self.disk_limit_bytes,
            self.index_cache_bytes,
            self.index_sst_bytes
        )?;
        writeln!(
            f,
            "S3 permits data={}/{} control={}/{} WAL lag_bytes={} tte_seconds={} GC runs={} expired={} deleted_objects={} deleted_metadata={} errors={}",
            self.s3_data_in_flight,
            self.s3_data_limit,
            self.s3_control_in_flight,
            self.s3_control_limit,
            self.wal_lag_bytes,
            optional(self.wal_tte_seconds),
            self.gc_runs,
            self.gc_expired_snapshots,
            self.gc_deleted_objects,
            self.gc_deleted_metadata_files,
            self.gc_errors
        )?;
        for (name, t) in &self.tables {
            writeln!(
                f,
                "{name:?} postberg.lsn={} snapshot={} rows={} files={} lag_bytes={} compaction_debt_bytes={} backfill_rows={}/{}",
                lsn_text(t.committed_lsn),
                optional(t.snapshot_id),
                t.rows,
                t.files,
                t.lag_bytes,
                t.compaction_debt_bytes,
                t.backfill_rows,
                optional(t.backfill_total_rows)
            )?;
        }
        Ok(())
    }
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl StatusReport {
    fn prometheus(&self) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        for (key, value) in [
            ("healthy", u64::from(self.healthy)),
            ("ready", u64::from(self.ready)),
            ("shutting_down", u64::from(self.shutting_down)),
            ("memory_used_bytes", self.memory_used_bytes),
            ("memory_limit_bytes", self.memory_limit_bytes),
            ("disk_used_bytes", self.disk_used_bytes),
            ("disk_limit_bytes", self.disk_limit_bytes),
            ("index_cache_bytes", self.index_cache_bytes),
            ("index_sst_bytes", self.index_sst_bytes),
            ("s3_data_limit", self.s3_data_limit as u64),
            ("s3_data_in_flight", self.s3_data_in_flight as u64),
            ("s3_control_limit", self.s3_control_limit as u64),
            ("s3_control_in_flight", self.s3_control_in_flight as u64),
            ("wal_lag_bytes", self.wal_lag_bytes),
        ] {
            writeln!(out, "# TYPE postberg_{key} gauge\npostberg_{key} {value}")?;
        }
        for (key, value) in [
            ("gc_runs_total", self.gc_runs),
            ("gc_expired_snapshots_total", self.gc_expired_snapshots),
            ("gc_deleted_objects_total", self.gc_deleted_objects),
            (
                "gc_deleted_metadata_files_total",
                self.gc_deleted_metadata_files,
            ),
            ("gc_errors_total", self.gc_errors),
        ] {
            writeln!(out, "# TYPE postberg_{key} counter\npostberg_{key} {value}")?;
        }
        if let Some(tte) = self.wal_tte_seconds {
            writeln!(
                out,
                "# TYPE postberg_wal_tte_seconds gauge\npostberg_wal_tte_seconds {tte}"
            )?;
        }
        writeln!(
            out,
            "# TYPE postberg_phase gauge\npostberg_phase{{phase=\"{}\"}} 1",
            escape(&self.phase)
        )?;
        // Keep each metric family contiguous, even when a table lacks a snapshot.
        let mut family = |key: &str, get: fn(&TableStatus) -> Option<u64>| -> io::Result<()> {
            writeln!(out, "# TYPE postberg_table_{key} gauge")?;
            for (name, t) in &self.tables {
                if let Some(value) = get(t) {
                    writeln!(
                        out,
                        "postberg_table_{key}{{table=\"{}\"}} {value}",
                        escape(name)
                    )?;
                }
            }
            Ok(())
        };
        family("committed_lsn", |t| Some(t.committed_lsn))?;
        family("snapshot_id", |t| t.snapshot_id)?;
        family("rows", |t| Some(t.rows))?;
        family("files", |t| Some(t.files))?;
        family("lag_bytes", |t| Some(t.lag_bytes))?;
        family("compaction_debt_bytes", |t| Some(t.compaction_debt_bytes))?;
        family("backfill_rows", |t| Some(t.backfill_rows))?;
        family("backfill_total_rows", |t| t.backfill_total_rows)?;
        Ok(out)
    }
}

#[derive(Clone)]
pub struct MetricsRegistry(Arc<RwLock<StatusReport>>);

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self(Arc::new(RwLock::new(StatusReport {
            phase: "starting".into(),
            ..Default::default()
        })))
    }
}

impl MetricsRegistry {
    pub fn snapshot(&self) -> StatusReport {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Apply a short, synchronous mutation. Do not perform I/O under this lock.
    pub fn update(&self, change: impl FnOnce(&mut StatusReport)) {
        let mut state = self.0.write().unwrap_or_else(PoisonError::into_inner);
        change(&mut state);
        state.ready = state.ready && state.healthy && !state.shutting_down;
    }

    pub fn begin_shutdown(&self) {
        self.update(|s| {
            s.shutting_down = true;
            s.phase = "stopping".into();
        });
    }

    pub fn serve(&self, addr: impl ToSocketAddrs) -> Result<MetricsServerHandle> {
        let listener = TcpListener::bind(addr).map_err(|err| {
            if err.kind() == io::ErrorKind::AddrInUse {
                failure(err).raise(crate::error::CliError::new("metrics address in use; check the listener or choose another port with --metrics-addr HOST:PORT"))
            } else {
                failure(err)
            }
        })?;
        listener.set_nonblocking(true).map_err(failure)?;
        let addr = listener.local_addr().map_err(failure)?;
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let registry = self.clone();
        let worker = thread::Builder::new()
            .name("postberg-metrics".into())
            .spawn(move || {
                while !stopping.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            // A peer can disconnect at any point. Keep serving the next scrape.
                            let _ = registry.respond(&mut stream);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => thread::park_timeout(Duration::from_millis(20)),
                    }
                }
            })
            .map_err(failure)?;
        Ok(MetricsServerHandle {
            addr,
            stop,
            worker: Some(worker),
        })
    }
}

pub struct MetricsServerHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl MetricsServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) -> Result<()> {
        self.stop_worker().map_err(failure)
    }

    fn stop_worker(&mut self) -> io::Result<()> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            worker
                .join()
                .map_err(|_| io::Error::other("metrics worker failed"))?;
        }
        Ok(())
    }
}

impl Drop for MetricsServerHandle {
    fn drop(&mut self) {
        let _ = self.stop_worker();
    }
}

const MAX_REQUEST: usize = 8192;
const TIMEOUT: Duration = Duration::from_secs(1);
const TEXT: &str = "text/plain; charset=utf-8";

fn remaining(start: Instant) -> io::Result<Duration> {
    TIMEOUT
        .checked_sub(start.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(io::ErrorKind::TimedOut.into())
}

fn reply(stream: &mut TcpStream, status: &str, kind: &str, body: &[u8]) -> io::Result<()> {
    let allow = if status.starts_with("405") {
        "Allow: GET\r\n"
    } else {
        ""
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n{allow}Connection: close\r\n\r\n",
        body.len()
    );
    let start = Instant::now();
    for mut bytes in [header.as_bytes(), body] {
        while !bytes.is_empty() {
            stream.set_write_timeout(Some(remaining(start)?))?;
            let n = stream.write(bytes)?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            bytes = &bytes[n..];
        }
    }
    Ok(())
}

impl MetricsRegistry {
    fn respond(&self, stream: &mut TcpStream) -> io::Result<()> {
        stream.set_nonblocking(false)?;
        let mut buf = [0; MAX_REQUEST];
        let mut used: usize = 0;
        let start = Instant::now();
        let header_end = loop {
            if used == MAX_REQUEST {
                return reply(stream, "431 Request Header Fields Too Large", TEXT, b"");
            }
            stream.set_read_timeout(Some(remaining(start)?))?;
            let n = stream.read(&mut buf[used..])?;
            if n == 0 {
                return Ok(());
            }
            let scan = used.saturating_sub(3);
            used += n;
            if let Some(end) = buf[scan..used].windows(4).position(|w| w == b"\r\n\r\n") {
                break scan + end + 4;
            }
        };
        let Ok(request) = std::str::from_utf8(&buf[..header_end]) else {
            return reply(stream, "400 Bad Request", TEXT, b"");
        };
        let mut lines = request.split("\r\n");
        let mut parts = lines.next().unwrap_or_default().split(' ');
        let (Some(method), Some(path), Some("HTTP/1.0" | "HTTP/1.1"), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return reply(stream, "400 Bad Request", TEXT, b"");
        };
        if method != "GET" {
            return reply(stream, "405 Method Not Allowed", TEXT, b"");
        }
        if header_end != used {
            return reply(stream, "400 Bad Request", TEXT, b"");
        }
        for line in lines.take_while(|line| !line.is_empty()) {
            let Some((name, value)) = line.split_once(':') else {
                return reply(stream, "400 Bad Request", TEXT, b"");
            };
            if name.trim() != name
                || name.is_empty()
                || name.eq_ignore_ascii_case("transfer-encoding")
                || (name.eq_ignore_ascii_case("content-length") && value.trim() != "0")
            {
                return reply(stream, "400 Bad Request", TEXT, b"");
            }
        }
        match path {
            "/healthz" | "/readyz" => {
                let (ok, body) = {
                    let s = self.0.read().unwrap_or_else(PoisonError::into_inner);
                    let ok = if path == "/healthz" {
                        s.healthy
                    } else {
                        s.ready
                    };
                    let body = serde_json::json!({"healthy":s.healthy,"ready":s.ready,"phase":s.phase,"shutting_down":s.shutting_down});
                    (ok, body)
                };
                reply(
                    stream,
                    if ok {
                        "200 OK"
                    } else {
                        "503 Service Unavailable"
                    },
                    "application/json",
                    body.to_string().as_bytes(),
                )
            }
            "/metrics" => reply(
                stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                &self.snapshot().prometheus()?,
            ),
            _ => reply(stream, "404 Not Found", TEXT, b""),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(addr: SocketAddr, raw: &str, code: u16) -> String {
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(4)))
            .unwrap();
        client.write_all(raw.as_bytes()).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {code} ")),
            "{headers}"
        );
        assert!(headers.contains(&format!("Content-Length: {}\r\n", body.len())));
        if code == 405 {
            assert!(headers.contains("Allow: GET"));
        }
        if raw.starts_with("GET /metrics ") && code == 200 {
            assert!(headers.contains("text/plain; version=0.0.4"));
        }
        body.into()
    }

    fn get(addr: SocketAddr, path: &str, code: u16) -> String {
        request(
            addr,
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
            code,
        )
    }

    #[test]
    fn probes_and_graceful_shutdown() {
        let reg = MetricsRegistry::default();
        let server = reg.serve("127.0.0.1:0").unwrap();
        let addr = server.local_addr();
        let err = reg.serve(addr).err().unwrap();
        assert!(err.to_string().contains("--metrics-addr"));
        get(addr, "/healthz", 503);
        get(addr, "/readyz", 503);
        reg.update(|s| s.healthy = true);
        get(addr, "/healthz", 200);
        get(addr, "/readyz", 503);
        reg.update(|s| {
            s.ready = true;
            s.phase = "streaming".into();
        });
        let json: serde_json::Value = serde_json::from_str(&get(addr, "/readyz", 200)).unwrap();
        assert_eq!(json["phase"], "streaming");
        reg.begin_shutdown();
        reg.update(|s| s.ready = true);
        get(addr, "/healthz", 200);
        let json: serde_json::Value = serde_json::from_str(&get(addr, "/readyz", 503)).unwrap();
        assert_eq!(json["shutting_down"], true);
        server.shutdown().unwrap();
        assert!(TcpStream::connect(addr).is_err());
    }

    #[test]
    fn status_formats_and_prometheus_labels() {
        let reg = MetricsRegistry::default();
        let server = reg.serve("127.0.0.1:0").unwrap();
        let name = "public.a\"\\\nb";
        reg.update(|s| {
            s.index_sst_bytes = 90;
            s.wal_tte_seconds = Some(0);
            s.s3_control_in_flight = 3;
            s.tables.insert(
                name.into(),
                TableStatus {
                    committed_lsn: 0x1_0000_000a,
                    snapshot_id: Some(u64::MAX),
                    backfill_rows: 5,
                    ..Default::default()
                },
            );
            s.tables.insert("new".into(), TableStatus::default());
        });
        let report = reg.snapshot();
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["tables"][name]["snapshot_id"], u64::MAX);
        assert!(report.to_string().contains("postberg.lsn=1/A"));
        let text = get(server.local_addr(), "/metrics", 200);
        assert!(text.contains("postberg_index_sst_bytes 90\n"));
        assert!(text.contains("postberg_wal_tte_seconds 0\n"));
        assert!(text.contains("postberg_s3_control_in_flight 3\n"));
        assert!(text.contains(r#"postberg_table_backfill_rows{table="public.a\"\\\nb"} 5"#));
        assert!(!text.contains(r#"postberg_table_snapshot_id{table="new"}"#));
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn read_only_and_bounded() {
        let server = MetricsRegistry::default().serve("127.0.0.1:0").unwrap();
        let addr = server.local_addr();
        request(addr, "POST /metrics HTTP/1.1\r\n\r\n", 405);
        get(addr, "/other", 404);
        request(
            addr,
            "GET /metrics HTTP/1.1\r\nContent-Length: 1\r\n\r\n",
            400,
        );
        request(addr, "bad\r\n\r\n", 400);
        let prefix = "GET /metrics HTTP/1.1\r\nX: ";
        let exact = format!(
            "{prefix}{}\r\n\r\n",
            "x".repeat(MAX_REQUEST - prefix.len() - 4)
        );
        request(addr, &exact, 200);
        request(addr, &"x".repeat(MAX_REQUEST), 431);
        let mut slow = TcpStream::connect(addr).unwrap();
        slow.write_all(b"GET /").unwrap();
        get(addr, "/healthz", 503);
        drop(server);
        assert!(TcpStream::connect(addr).is_err());
    }
}
