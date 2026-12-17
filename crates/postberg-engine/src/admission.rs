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

//! Coordinator-owned counters. The caller samples on the timer and before disk writes.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;

use crate::EngineError;
use crate::Result;
use crate::error::failure;

#[derive(Clone, Copy, Debug)]
pub struct Space {
    pub bytes: u64,
    pub free_bytes: u64,
    pub inodes: u64,
    pub free_inodes: u64,
}
#[cfg(unix)]
pub fn space(path: &Path) -> Result<Space> {
    let s = rustix::fs::statvfs(path).map_err(failure)?;
    Ok(Space {
        bytes: s.f_blocks.saturating_mul(s.f_frsize),
        free_bytes: s.f_bavail.saturating_mul(s.f_frsize),
        inodes: s.f_files,
        free_inodes: s.f_favail,
    })
}
#[cfg(not(unix))]
pub fn space(_: &Path) -> Result<Space> {
    exn::bail!(EngineError::new("provide a mount probe"))
}

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub rss: u64,
    pub cgroup: u64,
    pub disk: Space,
}
/// Extract non-reclaimable cgroup memory from `memory.stat` (`anon` preferred, falling
/// back to `memory.current - inactive_file`) so reclaimable spool/SST/Parquet page cache
/// never triggers false `RED` pressure.
pub fn parse_cgroup_memory_stat(memory_stat: &str, memory_current: u64) -> u64 {
    let mut anon = None;
    let mut inactive_file = 0u64;
    for line in memory_stat.lines() {
        let mut parts = line.split_whitespace();
        match (
            parts.next(),
            parts.next().and_then(|v| v.parse::<u64>().ok()),
        ) {
            (Some("anon"), Some(v)) => anon = Some(v),
            (Some("inactive_file"), Some(v)) => inactive_file = v,
            _ => {}
        }
    }
    anon.unwrap_or_else(|| memory_current.saturating_sub(inactive_file))
}

impl Sample {
    /// Sample current memory (RSS + non-reclaimable cgroup anon memory on Linux) and mount space.
    pub fn capture(path: &Path) -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            Self::linux(path)
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(Self {
                rss: 0,
                cgroup: 0,
                disk: space(path)?,
            })
        }
    }

    #[cfg(target_os = "linux")]
    pub fn linux(path: &Path) -> Result<Self> {
        use std::fs::read_to_string;
        let status = read_to_string("/proc/self/status").map_err(failure)?;
        let kb = status
            .lines()
            .find_map(|l| {
                l.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
            .ok_or_raise(|| EngineError::new("missing RSS"))?;
        let groups = read_to_string("/proc/self/cgroup").map_err(failure)?;
        let mut cgroup = 0;
        if let Some(group) = groups.lines().find_map(|l| l.strip_prefix("0::/")) {
            let base = Path::new("/sys/fs/cgroup").join(group);
            // Only charge cgroup memory when this cgroup enforces a finite memory limit
            // (e.g., a Docker/Kubernetes container). On bare-metal Linux hosts and systemd
            // user slices where `memory.max` is `"max"`, `memory.current` aggregates every
            // unrelated process in the session and must not trigger false RED pressure.
            let finite_limit = read_to_string(base.join("memory.max"))
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .is_some();
            if finite_limit {
                let current = match read_to_string(base.join("memory.current")) {
                    Ok(v) => Some(v.trim().parse::<u64>().map_err(failure)?),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(failure(e)),
                };
                if let Some(current) = current {
                    cgroup = match read_to_string(base.join("memory.stat")) {
                        Ok(stat) => parse_cgroup_memory_stat(&stat, current),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => current,
                        Err(e) => return Err(failure(e)),
                    };
                }
            }
        }
        Ok(Self {
            rss: kb.saturating_mul(1024),
            cgroup,
            disk: space(path)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialOrd, Ord, PartialEq, Eq)]
pub enum MemDiskLevel {
    Green,
    Yellow,
    Orange,
    Red,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreditPool {
    Ingestion,
    ClosureDrain,
    Compaction,
    Backfill,
    Index,
    Control,
}

pub struct MemDiskController {
    limit: u64,
    used: [u64; 6],
    level: MemDiskLevel,
    closure: BTreeSet<u64>,
}
impl MemDiskController {
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            used: [0; 6],
            level: MemDiskLevel::Green,
            closure: BTreeSet::new(),
        }
    }
    pub fn level(&self) -> MemDiskLevel {
        self.level
    }
    pub fn credited(&self) -> u64 {
        self.used.iter().sum()
    }
    pub fn sample(&mut self, s: Sample) -> MemDiskLevel {
        use MemDiskLevel::*;
        let d = s.disk;
        let mem = u128::from(self.credited().max(s.rss).max(s.cgroup)) * 100;
        let limit = u128::from(self.limit);
        let low = |pct: u128| {
            u128::from(d.free_bytes) * 100 < u128::from(d.bytes) * pct
                || (d.inodes > 0 && u128::from(d.free_inodes) * 100 < u128::from(d.inodes) * pct)
        };
        self.level = if d.bytes == 0
            || mem >= 90 * limit
            || low(10)
            || (self.level == Red && (mem >= 80 * limit || low(15)))
        {
            Red
        } else if mem >= 78 * limit || (self.level >= Orange && mem >= 68 * limit) {
            Orange
        } else if mem >= 60 * limit || (self.level >= Yellow && mem >= 50 * limit) {
            Yellow
        } else {
            Green
        };
        self.level
    }
    /// Recompute after the frontier changes. The graph maps work IDs to prerequisites.
    pub fn set_oldest(&mut self, root: Option<u64>, deps: &BTreeMap<u64, Vec<u64>>) {
        self.closure.clear();
        let mut pending: Vec<_> = root.into_iter().collect();
        while let Some(id) = pending.pop() {
            if self.closure.insert(id)
                && let Some(children) = deps.get(&id)
            {
                pending.extend(children);
            }
        }
    }
    pub fn capacity(&self, p: CreditPool) -> u64 {
        ((self.limit as u128) * [30, 15, 20, 10, 20, 5][p as usize] / 100) as u64
    }
    pub fn try_reserve(&mut self, p: CreditPool, work: u64, bytes: u64) -> bool {
        use CreditPool::*;
        if (p == ClosureDrain && !self.closure.contains(&work))
            || (self.level == MemDiskLevel::Red && !matches!(p, ClosureDrain | Control))
            || bytes > self.capacity(p) - self.used[p as usize]
        {
            return false;
        }
        self.used[p as usize] += bytes;
        true
    }
    pub fn release(&mut self, p: CreditPool, bytes: u64) {
        self.used[p as usize] = self.used[p as usize]
            .checked_sub(bytes)
            .expect("unbalanced credit release");
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SpoolLimits {
    pub max_bytes: u64,
    pub max_xids: usize,
    pub max_fds: u64,
    pub reserve_bytes: u64,
    pub reserve_inodes: u64,
}
#[derive(Debug)]
pub struct ExhaustionDiagnostic {
    pub reason: &'static str,
    pub required_bytes: u64,
    pub blocking_xids: Vec<u32>,
    pub wal_headroom: Option<u64>,
}
impl std::fmt::Display for ExhaustionDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: required spool bytes {}, blocking XIDs {:?}, WAL headroom {:?}",
            self.reason, self.required_bytes, self.blocking_xids, self.wal_headroom
        )
    }
}
impl std::error::Error for ExhaustionDiagnostic {}

pub struct SpoolQuota {
    dir: PathBuf,
    limits: SpoolLimits,
    open: BTreeMap<u32, (u64, u64)>,
    bytes: u64,
    fds: u64,
}
impl SpoolQuota {
    pub fn new(dir: &Path, limits: SpoolLimits, allow_tmp: bool) -> Result<Self> {
        ensure!(
            dir.is_absolute() && dir.is_dir(),
            EngineError::new("explicit spool_dir required")
        );
        let dir = dir
            .canonicalize()
            .or_raise(|| EngineError::new("canonicalize spool_dir"))?;
        ensure!(
            allow_tmp
                || !dir.starts_with(
                    Path::new("/tmp")
                        .canonicalize()
                        .unwrap_or_else(|_| "/tmp".into())
                ),
            EngineError::new("temporary spool disabled")
        );
        Ok(Self {
            dir,
            limits,
            open: BTreeMap::new(),
            bytes: 0,
            fds: 0,
        })
    }
    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn bytes_used(&self) -> u64 {
        self.bytes
    }
    pub fn reserve(
        &mut self,
        xid: u32,
        bytes: u64,
        new_files: u64,
        wal: Option<u64>,
    ) -> Result<()> {
        self.reserve_at(xid, bytes, new_files, wal, space(&self.dir)?)
            .map_err(failure)?;
        Ok(())
    }
    /// Each new file consumes one descriptor and inode. Sample immediately before writing.
    pub fn reserve_at(
        &mut self,
        xid: u32,
        bytes: u64,
        new_files: u64,
        wal: Option<u64>,
        d: Space,
    ) -> std::result::Result<(), ExhaustionDiagnostic> {
        let l = self.limits;
        let reason = if bytes > l.max_bytes - self.bytes {
            "spool byte limit"
        } else if !self.open.contains_key(&xid) && self.open.len() >= l.max_xids {
            "open XID limit"
        } else if new_files > l.max_fds - self.fds {
            "descriptor limit"
        } else if d
            .free_bytes
            .checked_sub(bytes)
            .is_none_or(|n| n < l.reserve_bytes)
        {
            "free byte reserve"
        } else if d.inodes > 0
            && d.free_inodes
                .checked_sub(new_files)
                .is_none_or(|n| n < l.reserve_inodes)
        {
            "inode reserve"
        } else {
            let e = self.open.entry(xid).or_default();
            e.0 += bytes;
            e.1 += new_files;
            self.bytes += bytes;
            self.fds += new_files;
            return Ok(());
        };
        let mut ids: Vec<_> = self.open.keys().copied().collect();
        if let Err(i) = ids.binary_search(&xid) {
            ids.insert(i, xid);
        }
        Err(ExhaustionDiagnostic {
            reason,
            required_bytes: self.bytes.saturating_add(bytes),
            blocking_xids: ids,
            wal_headroom: wal,
        })
    }
    pub fn finish(&mut self, xid: u32) {
        if let Some((bytes, fds)) = self.open.remove(&xid) {
            self.bytes -= bytes;
            self.fds -= fds;
        }
    }
    /// Release a subset of bytes and file descriptors accounted to `xid` when
    /// intermediate scratch files are reclaimed mid-operation.
    pub fn release_partial(&mut self, xid: u32, bytes: u64, fds: u64) {
        if let Some((used_bytes, used_fds)) = self.open.get_mut(&xid) {
            let db = bytes.min(*used_bytes);
            let df = fds.min(*used_fds);
            *used_bytes -= db;
            *used_fds -= df;
            self.bytes -= db;
            self.fds -= df;
            if *used_bytes == 0 && *used_fds == 0 {
                self.open.remove(&xid);
            }
        }
    }
}

pub struct ProgressWatchdog {
    high: u64,
    stalls: u32,
    limit: u32,
}
impl ProgressWatchdog {
    pub fn new(checkpointed_lsn: u64, max_replays: u32) -> Self {
        Self {
            high: checkpointed_lsn,
            stalls: 0,
            limit: max_replays.max(1),
        }
    }
    /// Call on disconnect before abandoning the open spools.
    pub fn replay(
        &mut self,
        checkpointed_lsn: u64,
        quota: &SpoolQuota,
        wal: Option<u64>,
    ) -> std::result::Result<(), ExhaustionDiagnostic> {
        if checkpointed_lsn > self.high {
            self.high = checkpointed_lsn;
            self.stalls = 0;
        } else {
            self.stalls = self.stalls.saturating_add(1);
        }
        if self.stalls >= self.limit {
            return Err(ExhaustionDiagnostic {
                reason: "replay without checkpoint progress",
                required_bytes: quota.bytes,
                blocking_xids: quota.open.keys().copied().collect(),
                wal_headroom: wal,
            });
        }
        Ok(())
    }
}
