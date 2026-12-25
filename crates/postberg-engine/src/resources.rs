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

//! Process-wide limits are resolved once, before the first reservation.
use std::fs::read_to_string;
use std::path::Path;
use std::path::PathBuf;
use std::sync::LazyLock;
use std::sync::OnceLock;

use exn::ensure;

use crate::EngineError;
use crate::Result;

#[cfg_attr(
    not(any(target_os = "linux", test)),
    expect(dead_code, reason = "only Linux samples cgroup usage")
)]
struct MemoryGroup {
    path: PathBuf,
    unified: bool,
    limit: u64,
}

fn memory_group(groups: &str, root: &Path) -> Option<MemoryGroup> {
    let mut tightest: Option<MemoryGroup> = None;
    for line in groups.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let unified = id == "0" && controllers.is_empty();
        let mount = if unified {
            root.to_owned()
        } else if controllers.split(',').any(|c| c == "memory") {
            let memory = root.join("memory");
            if memory.exists() {
                memory
            } else {
                root.join(controllers)
            }
        } else {
            continue;
        };
        let leaf = if path.split('/').any(|p| p == "..") {
            mount.clone()
        } else {
            mount.join(path.trim_start_matches('/'))
        };
        let name = if unified {
            "memory.max"
        } else {
            "memory.limit_in_bytes"
        };
        for dir in leaf.ancestors().take_while(|p| p.starts_with(&mount)) {
            let Some(limit) = read_to_string(dir.join(name))
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
            else {
                continue;
            };
            // v1 expresses no limit as a page-aligned value near LONG_MAX.
            // On ties sample the leaf, excluding siblings charged to the parent.
            if (unified || limit < 1 << 60) && tightest.as_ref().is_none_or(|g| limit < g.limit) {
                tightest = Some(MemoryGroup {
                    path: dir.to_owned(),
                    unified,
                    limit,
                });
            }
        }
    }
    tightest
}

static GROUP: LazyLock<Option<MemoryGroup>> = LazyLock::new(|| {
    memory_group(
        &read_to_string("/proc/self/cgroup").ok()?,
        Path::new("/sys/fs/cgroup"),
    )
});

#[cfg(target_os = "linux")]
pub(crate) fn charged_group() -> Option<(&'static Path, &'static str)> {
    let group = GROUP.as_ref()?;
    let usage = if group.unified {
        "memory.current"
    } else {
        "memory.usage_in_bytes"
    };
    Some((&group.path, usage))
}

#[cfg(target_os = "macos")]
fn host_memory() -> Option<u64> {
    let out = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()?;
    std::str::from_utf8(&out.stdout).ok()?.trim().parse().ok()
}

#[cfg(not(target_os = "macos"))]
fn host_memory() -> Option<u64> {
    let info = read_to_string("/proc/meminfo").ok()?;
    info.lines().find_map(|line| {
        line.strip_prefix("MemTotal:")?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?
            .checked_mul(1024)
    })
}

/// Physical RAM limited by the tightest finite cgroup ancestor.
pub fn effective_memory_bytes() -> Option<u64> {
    static MEMORY: LazyLock<Option<u64>> = LazyLock::new(|| {
        host_memory()
            .into_iter()
            .chain(GROUP.iter().map(|g| g.limit))
            .min()
    });
    *MEMORY
}

#[derive(Clone, Copy, Debug)]
pub struct MemoryBudget {
    pub ceiling: usize,
    pub catalog: usize,
    pub recovery: usize,
    pub overlay: usize,
    pub index_cache: u64,
    pub index_write_buffer: u64,
    pub compaction: usize,
    pub tx_spool_threshold: usize,
}

impl MemoryBudget {
    /// Preserve the original budget ratios at a 2 GiB process ceiling.
    pub(crate) fn new(ceiling: usize) -> Self {
        Self {
            ceiling,
            catalog: ceiling / 64 * 3,
            recovery: ceiling / 16 * 3,
            overlay: ceiling / 8,
            index_cache: (ceiling / 16) as u64,
            index_write_buffer: (ceiling / 16) as u64,
            compaction: (ceiling / 32).clamp(4 << 20, 512 << 20),
            tx_spool_threshold: (ceiling / 256).max(1),
        }
    }

    fn automatic(bytes: Option<u64>) -> Self {
        // Retain the previous fallback only on hosts with no usable probe.
        let ceiling = bytes.map_or(2 << 30, |n| {
            (u128::from(n) * 7 / 10).min(usize::MAX as u128) as usize
        });
        Self::new(ceiling.max(1))
    }
}

static BUDGET: OnceLock<MemoryBudget> = OnceLock::new();

pub fn memory_budget() -> &'static MemoryBudget {
    BUDGET.get_or_init(|| MemoryBudget::automatic(effective_memory_bytes()))
}

/// Set the optional process-wide override before opening any coordinators.
pub fn set_process_credit_bytes(bytes: usize) -> Result<()> {
    ensure!(
        bytes > 0,
        EngineError::new("process_credit_bytes must be positive")
    );
    ensure!(
        BUDGET.get_or_init(|| MemoryBudget::new(bytes)).ceiling == bytes,
        EngineError::new("process_credit_bytes cannot change after startup")
    );
    Ok(())
}

#[cfg(unix)]
pub fn open_file_limit() -> Option<u64> {
    rustix::process::getrlimit(rustix::process::Resource::Nofile).current
}

#[cfg(not(unix))]
pub fn open_file_limit() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn memory_limits_include_ancestors_and_skip_unlimited_sentinels() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let groups = "0::/a/b\n3:memory:/parent/job";
        fs::create_dir_all(root.join("a/b")).unwrap();
        fs::create_dir_all(root.join("memory/parent/job")).unwrap();
        fs::write(root.join("a/b/memory.max"), "max").unwrap();
        fs::write(
            root.join("memory/parent/job/memory.limit_in_bytes"),
            "9223372036854771712",
        )
        .unwrap();
        assert!(memory_group(groups, root).is_none());
        fs::write(root.join("memory.max"), "4096").unwrap();
        fs::write(root.join("a/memory.max"), "2048").unwrap();
        let g = memory_group(groups, root).unwrap();
        assert_eq!((g.limit, g.path, g.unified), (2048, root.join("a"), true));
        fs::write(root.join("a/b/memory.max"), "2048").unwrap();
        assert_eq!(memory_group(groups, root).unwrap().path, root.join("a/b"));
        fs::write(root.join("memory/parent/memory.limit_in_bytes"), "1024").unwrap();
        let g = memory_group(groups, root).unwrap();
        assert_eq!(
            (g.limit, g.path, g.unified),
            (1024, root.join("memory/parent"), false)
        );
    }

    #[test]
    fn small_and_large_hosts_scale_every_pool() {
        assert_eq!(MemoryBudget::automatic(Some(0)).ceiling, 1);
        for gib in [1u64, 32] {
            let b = MemoryBudget::automatic(Some(gib << 30));
            let limit = ((gib << 30) * 7 / 10) as usize;
            assert_eq!(b.ceiling, limit);
            assert_eq!(b.catalog, limit / 64 * 3);
            assert_eq!(b.recovery, limit / 16 * 3);
            assert_eq!(b.overlay, limit / 8);
            assert_eq!(b.tx_spool_threshold, limit / 256);
            assert_eq!(
                b.index_cache + b.index_write_buffer,
                (limit / 16 * 2) as u64
            );
            assert_eq!(b.compaction, (limit / 32).min(512 << 20));
        }
    }
}
