// Copyright 2026 Postberg Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Read-only diagnostics. Never acquire the writer lock, create a slot,
//! generate a WAL marker or write probe files.
use std::fmt;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use exn::OptionExt;
use exn::ensure;
use postberg_engine::admission::Space;
use postberg_engine::admission::SpoolQuota;
use postberg_engine::admission::space;
use postberg_pg::Column;
use postberg_pg::Source;
use serde::Serialize;

use crate::CliError;
use crate::Config;
use crate::Result;
use crate::backfill_cmd::live_preflight;
use crate::failure;
use crate::from_exn;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Pass,
    Warn,
    Fail,
}

#[derive(Debug, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    pub remediation: String,
}

#[derive(Debug, Default, Serialize)]
pub struct DoctorReport {
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    pub fn failed(&self) -> bool {
        self.checks.iter().any(|c| c.status == CheckStatus::Fail)
    }

    fn push(&mut self, name: &str, status: CheckStatus, detail: impl Into<String>, fix: &str) {
        self.checks.push(DoctorCheck {
            name: name.into(),
            status,
            detail: detail.into(),
            remediation: if status == CheckStatus::Pass {
                String::new()
            } else {
                fix.into()
            },
        });
    }

    fn check(&mut self, name: &str, result: Result<String>, fix: &str) {
        match result {
            Ok(detail) => self.push(name, CheckStatus::Pass, detail, ""),
            Err(err) => self.push(name, CheckStatus::Fail, err.to_string(), fix),
        }
    }
}

impl fmt::Display for DoctorReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "STATUS  CHECK                 DETAIL / REMEDIATION")?;
        for c in &self.checks {
            let label = match c.status {
                CheckStatus::Pass => "PASS",
                CheckStatus::Warn => "WARN",
                CheckStatus::Fail => "FAIL",
            };
            writeln!(f, "{label:<7} {:<21} {}", c.name, c.detail)?;
            if !c.remediation.is_empty() {
                writeln!(f, "        Fix: {}", c.remediation)?;
            }
        }
        Ok(())
    }
}

fn validate(config: &Config) -> Result<String> {
    config.validate_destination()?;
    ensure!(
        matches!(config.version(), 2 | 3),
        CliError::new("unsupported Iceberg version")
    );
    postberg_pg::validate_wire_limit(config.wire_limit()).map_err(from_exn)?;
    let source = config
        .source
        .as_ref()
        .ok_or_raise(|| CliError::new("missing [source]"))?;
    let tables = source.table_names().map_err(from_exn)?;
    ensure!(
        [
            &source.host,
            &source.user,
            &source.database,
            &source.namespace,
            &source.publication,
            &source.slot
        ]
        .iter()
        .all(|v| !v.trim().is_empty())
            && source.port != 0,
        CliError::new("invalid source connection or replication settings")
    );
    config.index_budget(tables.len())?;
    Ok(format!(
        "{} table(s), destination={}, Iceberg v{}",
        tables.len(),
        config.destination_kind().as_str(),
        config.version()
    ))
}

// Use access checks under the effective user, including ACLs. A successful
// probe does not guarantee a later write will succeed.
fn directory(path: &Path, spool: Option<&Config>) -> Result<String> {
    ensure!(
        path.is_dir(),
        CliError::new(format!("{} is not an existing directory", path.display()))
    );
    let path = path.canonicalize().map_err(failure)?;
    for flag in ["-w", "-x"] {
        let status = Command::new("test")
            .arg(flag)
            .arg(&path)
            .status()
            .map_err(failure)?;
        ensure!(
            status.success(),
            CliError::new(format!(
                "{} requires write and search access",
                path.display()
            ))
        );
    }
    #[cfg(target_os = "linux")]
    {
        let output = Command::new("stat")
            .args(["-f", "-c", "%T", "--"])
            .arg(&path)
            .output()
            .map_err(failure)?;
        ensure!(
            output.status.success(),
            CliError::new("cannot identify filesystem")
        );
        let kind = String::from_utf8_lossy(&output.stdout);
        ensure!(
            !matches!(kind.trim(), "tmpfs" | "ramfs"),
            CliError::new("volatile memory filesystem")
        );
    }
    let d = space(&path).map_err(from_exn)?;
    if let Some(config) = spool {
        check_spool(&path, config, d)?;
    } else {
        ensure!(
            d.free_bytes > 0 && (d.inodes == 0 || d.free_inodes > 0),
            CliError::new("no free bytes or inodes")
        );
    }
    Ok(format!(
        "{} free bytes, {} free inodes",
        d.free_bytes, d.free_inodes
    ))
}

fn check_spool(path: &Path, config: &Config, space: Space) -> Result<()> {
    // Exercise the real admission predicate on a disposable in-memory quota.
    let mut quota =
        SpoolQuota::new(path, config.spool_limits(), config.allow_tmp_spool()).map_err(from_exn)?;
    quota.reserve_at(1, 1, 1, None, space).map_err(failure)?;
    ensure!(
        space.bytes == 0 || u128::from(space.free_bytes) * 100 >= u128::from(space.bytes) * 10,
        CliError::new(format!(
            "spool volume has {:.1}% free space (< 10% RED admission threshold); free disk space or move sync.spool_dir",
            (space.free_bytes as f64 / space.bytes.max(1) as f64) * 100.0
        ))
    );
    ensure!(
        space.inodes == 0 || u128::from(space.free_inodes) * 100 >= u128::from(space.inodes) * 10,
        CliError::new(format!(
            "spool volume has {:.1}% free inodes (< 10% RED admission threshold); free inodes or move sync.spool_dir",
            (space.free_inodes as f64 / space.inodes.max(1) as f64) * 100.0
        ))
    );
    Ok(())
}

fn memory_limit() -> Option<u64> {
    let root = Path::new("/sys/fs/cgroup");
    let mut paths = vec![
        root.join("memory.max"),
        root.join("memory/memory.limit_in_bytes"),
    ];
    if let Ok(groups) = fs::read_to_string("/proc/self/cgroup")
        && let Some(group) = groups.lines().find_map(|line| line.strip_prefix("0::/"))
    {
        for ancestor in Path::new(group).ancestors() {
            paths.push(root.join(ancestor).join("memory.max"));
        }
    }
    paths
        .iter()
        .filter_map(|p| fs::read_to_string(p).ok()?.trim().parse::<u64>().ok())
        .min()
}

fn memory(report: &mut DoctorReport, limit: Option<u64>) {
    let ceiling = postberg_engine::PROCESS_CREDIT_CEILING as u64;
    match limit {
        Some(n) if n < ceiling => report.push(
            "memory",
            CheckStatus::Warn,
            format!("cgroup limit {n} B below process credit ceiling {ceiling} B"),
            "Increase the container memory limit and allow for process overhead.",
        ),
        Some(n) => report.push(
            "memory",
            CheckStatus::Pass,
            format!("cgroup limit {n} B"),
            "",
        ),
        None => report.push(
            "memory",
            CheckStatus::Warn,
            "No finite cgroup limit detected",
            "Verify available host memory and container limits.",
        ),
    }
}

pub fn run(config: &Config, online: bool) -> Result<DoctorReport> {
    let mut report = DoctorReport::default();
    report.check(
        "config",
        validate(config),
        "Check source, destination, table selection and resource budgets.",
    );
    report.check(
        "directory",
        directory(&config.directory, None),
        "Provide a writable, persistent data directory.",
    );
    let spool = config
        .spool_dir
        .as_deref()
        .ok_or_raise(|| CliError::new("missing spool_dir"))
        .and_then(|p| directory(p, Some(config)));
    report.check(
        "spool_dir",
        spool,
        "Provide a writable persistent spool with free bytes and inodes above reserves.",
    );
    memory(&mut report, memory_limit());
    if online && let Some(source) = &config.source {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(failure)?;
        let result = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(30), postgres(source, &mut report)).await
        });
        match result {
            Ok(Ok(())) => (),
            Ok(Err(e)) => report.push(
                "postgres",
                CheckStatus::Fail,
                e.to_string(),
                "Check connectivity, TLS, credentials and catalog access.",
            ),
            Err(_) => report.push(
                "postgres",
                CheckStatus::Fail,
                "Timed out after 30 seconds",
                "Check network reachability and database load.",
            ),
        }
    }
    Ok(report)
}

async fn postgres(source: &Source, report: &mut DoctorReport) -> Result<()> {
    let tables = source.table_names().map_err(from_exn)?;
    let password = std::env::var("PGPASSWORD").unwrap_or_default();
    let client = source.connect_sql(&password).await.map_err(from_exn)?;
    report.push(
        "connection",
        CheckStatus::Pass,
        "Connected to PostgreSQL",
        "",
    );
    // Keep checks independent; one failed query must not abort later checks.
    client
        .batch_execute("SET default_transaction_read_only = on; SET search_path = pg_catalog")
        .await
        .map_err(failure)?;
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT FROM pg_stat_ssl WHERE pid = pg_backend_pid() AND ssl),
                current_setting('wal_level') = 'logical',
                rolsuper OR rolreplication OR EXISTS (
                    SELECT FROM pg_roles r WHERE r.rolname = 'rds_replication'
                    AND pg_has_role(current_user, r.oid, 'MEMBER')),
                EXISTS (SELECT FROM pg_publication WHERE pubname = $1),
                (SELECT CASE WHEN slot_type <> 'logical' OR plugin <> 'pgoutput'
                                  OR database <> current_database() OR wal_status = 'lost'
                             THEN 'incompatible' WHEN active THEN 'active' ELSE 'available' END
                 FROM pg_replication_slots WHERE slot_name = $2)
         FROM pg_roles WHERE rolname = current_user",
            &[&source.publication, &source.slot],
        )
        .await
        .map_err(failure)?;
    let tls: bool = row.try_get(0).map_err(failure)?;
    report.push(
        "tls",
        if tls {
            CheckStatus::Pass
        } else {
            CheckStatus::Warn
        },
        if tls {
            "Encrypted connection"
        } else {
            "Plaintext connection"
        },
        "Configure verify-full and a trusted root certificate.",
    );
    for (i, name, fix) in [
        (
            1usize,
            "wal_level",
            "Set wal_level=logical and restart PostgreSQL.",
        ),
        (
            2,
            "replication",
            "Use a replication role or managed replication equivalent.",
        ),
        (
            3,
            "publication",
            "Create the configured publication in the source database.",
        ),
    ] {
        let ok: bool = row.try_get(i).map_err(failure)?;
        report.push(
            name,
            if ok {
                CheckStatus::Pass
            } else {
                CheckStatus::Fail
            },
            if ok { "OK" } else { "Requirement not met" },
            fix,
        );
    }
    let slot: Option<String> = row.try_get(4).map_err(failure)?;
    slot_check(report, slot.as_deref());
    for name in tables {
        let result = live_preflight(&client, source, &name, "postberg")
            .await
            .and_then(|info| {
                for col in &info.all_columns {
                    Column {
                        name: col.name.clone(),
                        oid: col.type_oid,
                        typmod: col.typmod,
                        id: i32::from(col.attnum),
                        key: false,
                        attnum: 0,
                        initial_default: None,
                    }
                    .iceberg_type()
                    .map_err(from_exn)?;
                }
                if info.validated.is_partitioned_root {
                    Ok(format!(
                        "partitioned root ({} leaf partition(s), publish_via_partition_root=true), PK and {} column types compatible",
                        info.validated.leaf_oids.len(),
                        info.all_columns.len()
                    ))
                } else {
                    Ok(format!(
                        "PK and {} column types compatible",
                        info.all_columns.len()
                    ))
                }
            });
        match result {
            Ok(detail) => report.push(
                &format!("{}.{}", source.namespace, name),
                CheckStatus::Pass,
                detail,
                "",
            ),
            Err(err) => {
                let text = err.to_string();
                let (detail, fix) = match text.split_once(". Fix: ") {
                    Some((d, f)) => (d.to_owned(), f.to_owned()),
                    None => (
                        text,
                        "Check publication coverage, SELECT and marker privileges, primary key and column types."
                            .to_owned(),
                    ),
                };
                report.push(
                    &format!("{}.{}", source.namespace, name),
                    CheckStatus::Fail,
                    detail,
                    &fix,
                );
            }
        }
    }
    Ok(())
}

fn slot_check(report: &mut DoctorReport, slot: Option<&str>) {
    let (status, detail, fix) = match slot {
        None => (
            CheckStatus::Warn,
            "Slot absent",
            "Verify this is a first bootstrap before starting replication.",
        ),
        Some("available") => (CheckStatus::Pass, "Logical pgoutput slot available", ""),
        Some("active") => (
            CheckStatus::Warn,
            "Slot in use",
            "Confirm the active consumer is the expected writer.",
        ),
        Some(_) => (
            CheckStatus::Fail,
            "Incompatible slot or lost WAL",
            "Check slot database, plugin and WAL retention before recovery.",
        ),
    };
    report.push("slot", status, detail, fix);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        toml::from_str(include_str!("../../../postberg.example.toml")).unwrap()
    }

    #[test]
    fn offline_checks_collect_errors_without_creating_directories() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config();
        c.directory = dir.path().join("absent");
        c.spool_dir = None;
        c.source = None;
        let report = run(&c, false).unwrap();
        assert!(report.failed());
        assert_eq!(report.checks.len(), 4);
        for check in &report.checks[..3] {
            assert_eq!(check.status, CheckStatus::Fail);
            assert!(!check.remediation.is_empty());
        }
        assert!(!c.directory.exists());
        assert!(report.to_string().contains("Fix:"));
        assert_eq!(
            serde_json::to_value(report).unwrap()["checks"][0]["status"],
            "fail"
        );
    }

    #[test]
    fn config_checks_table_selection_and_budget() {
        let mut c = config();
        assert!(validate(&c).is_ok());
        c.index_cache_bytes = Some(1 << 32);
        assert!(validate(&c).is_err());
        c.index_cache_bytes = None;
        c.source.as_mut().unwrap().tables = Some(vec!["items".into()]);
        assert!(validate(&c).is_err());
    }

    #[test]
    fn quota_probe_does_not_write() {
        let temp = tempfile::tempdir().unwrap();
        let mut c = config();
        c.allow_tmp_spool = Some(true);
        c.spool_reserve_bytes = Some(10);
        c.spool_reserve_inodes = Some(2);
        let d = Space {
            bytes: 100,
            free_bytes: 11,
            inodes: 20,
            free_inodes: 3,
        };
        let path = temp.path();
        assert!(check_spool(path, &c, d).is_ok());
        assert!(
            check_spool(
                path,
                &c,
                Space {
                    free_bytes: 10,
                    ..d
                }
            )
            .is_err()
        );
        assert!(
            check_spool(
                path,
                &c,
                Space {
                    free_inodes: 2,
                    ..d
                }
            )
            .is_err()
        );
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
    }

    #[test]
    fn slot_and_memory_warnings_are_nonfatal() {
        let mut report = DoctorReport::default();
        for slot in [None, Some("active"), Some("available")] {
            slot_check(&mut report, slot);
        }
        memory(&mut report, None);
        memory(&mut report, Some(1));
        memory(&mut report, Some(u64::MAX));
        assert!(!report.failed());
        assert_eq!(
            report
                .checks
                .iter()
                .filter(|c| c.status == CheckStatus::Warn)
                .count(),
            4
        );
        slot_check(&mut report, Some("incompatible"));
        assert!(report.failed());
    }
}
