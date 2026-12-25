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

use std::path::Path;

/// CPU capacity at startup, bounded by affinity and every visible CPU quota.
pub fn effective_cpus() -> usize {
    static CPUS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(detect);
    *CPUS
}

fn detect() -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    cpu_count(cpus, &groups, Path::new("/sys/fs/cgroup"))
}

fn cpu_count(mut cpus: usize, groups: &str, root: &Path) -> usize {
    for line in groups.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let unified = id == "0" && controllers.is_empty();
        let mount = if unified {
            root.to_owned()
        } else if controllers.split(',').any(|c| c == "cpu") {
            let cpu = root.join("cpu");
            if cpu.exists() {
                cpu
            } else {
                root.join(controllers)
            }
        } else {
            continue;
        };
        // Namespace-relative memberships may point above the visible mount.
        let leaf = mount.join(path.trim_start_matches('/'));
        let leaf = if path.split('/').any(|p| p == "..") {
            &mount
        } else {
            &leaf
        };
        for dir in leaf.ancestors().take_while(|p| p.starts_with(&mount)) {
            if let Some(limit) = cpu_quota(dir, unified) {
                cpus = cpus.min(limit);
            }
        }
    }
    cpus.max(1)
}

fn cpu_quota(dir: &Path, unified: bool) -> Option<usize> {
    let read = |name: &str| std::fs::read_to_string(dir.join(name)).ok();
    let (quota, period): (u64, u64) = if unified {
        let text = read("cpu.max")?;
        let mut words = text.split_whitespace();
        (words.next()?.parse().ok()?, words.next()?.parse().ok()?)
    } else {
        (
            read("cpu.cfs_quota_us")?.trim().parse().ok()?,
            read("cpu.cfs_period_us")?.trim().parse().ok()?,
        )
    };
    (quota > 0 && period > 0).then(|| usize::try_from(quota.div_ceil(period)).unwrap_or(usize::MAX))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::cpu_count;

    #[test]
    fn quota_in_an_ancestor_caps_parallelism() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::create_dir_all(root.join("tenant/service")).unwrap();
        fs::write(root.join("tenant/service/cpu.max"), "max 100000").unwrap();
        fs::write(root.join("tenant/cpu.max"), "150000 100000").unwrap();
        let groups = "0::/tenant/service";
        assert_eq!(cpu_count(64, groups, root), 2);
        assert_eq!(cpu_count(1, groups, root), 1);
        fs::write(root.join("cpu.max"), "25000 100000").unwrap();
        assert_eq!(cpu_count(64, groups, root), 1);
    }

    #[test]
    fn shared_v1_controller_and_unlimited_hosts() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let cpu = root.join("cpu,cpuacct");
        fs::create_dir_all(cpu.join("worker")).unwrap();
        fs::write(cpu.join("cpu.cfs_quota_us"), "600000").unwrap();
        fs::write(cpu.join("cpu.cfs_period_us"), "100000").unwrap();
        let groups = "4:memory:/other\n2:cpu,cpuacct:/worker";
        assert_eq!(cpu_count(32, groups, root), 6);
        fs::write(cpu.join("cpu.cfs_quota_us"), "-1").unwrap();
        assert_eq!(cpu_count(64, groups, root), 64);
        assert_eq!(cpu_count(8, "", root), 8);
    }
}
