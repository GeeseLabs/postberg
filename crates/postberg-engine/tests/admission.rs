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

use std::collections::BTreeMap;

use postberg_engine::admission::*;
const G: u64 = 1 << 30;
fn sample(rss: u64, free: u64) -> Sample {
    Sample {
        rss,
        cgroup: 0,
        disk: Space {
            bytes: 100,
            free_bytes: free,
            inodes: 100,
            free_inodes: free,
        },
    }
}

#[test]
fn pressure_hysteresis_even_with_empty_queue() {
    use MemDiskLevel::*;
    let mut c = MemDiskController::new(100);
    for (mem, free, level) in [
        (59, 10, Green),
        (60, 10, Yellow),
        (50, 20, Yellow),
        (49, 20, Green),
        (78, 20, Orange),
        (68, 20, Orange),
        (67, 20, Yellow),
        (90, 20, Red),
        (80, 20, Red),
        (79, 14, Red),
        (79, 15, Orange),
        (0, 9, Red),
        (0, 15, Green),
    ] {
        assert_eq!(c.sample(sample(mem, free)), level);
    }
    let mut s = sample(0, 100);
    s.disk.free_inodes = 9;
    assert_eq!(c.sample(s), Red);
    assert_eq!(
        c.sample(Sample {
            cgroup: 90,
            ..sample(0, 100)
        }),
        Red
    );
}
#[test]
fn oldest_transitive_work_retains_fifteen_percent() {
    use CreditPool::*;
    let mut c = MemDiskController::new(100);
    for (pool, n) in [
        (Ingestion, 30),
        (Compaction, 20),
        (Backfill, 10),
        (Index, 20),
        (Control, 5),
    ] {
        assert!(c.try_reserve(pool, 0, n));
        assert!(!c.try_reserve(pool, 0, 1));
    }
    assert_eq!(c.sample(sample(0, 100)), MemDiskLevel::Orange);
    c.release(Ingestion, 1);
    c.sample(sample(90, 100));
    assert!(!c.try_reserve(Ingestion, 1, 1));
    assert!(!c.try_reserve(ClosureDrain, 1, 1));
    c.set_oldest(Some(1), &BTreeMap::from([(1, vec![2, 3]), (3, vec![4])]));
    for id in 1..=4 {
        assert!(!c.try_reserve(ClosureDrain, 5, 1));
        assert!(c.try_reserve(ClosureDrain, id, 15));
        assert!(!c.try_reserve(ClosureDrain, id, 1));
        c.release(ClosureDrain, 15);
    }
}
fn limits() -> SpoolLimits {
    SpoolLimits {
        max_bytes: 10 * G,
        max_xids: 2,
        max_fds: 3,
        reserve_bytes: 100,
        reserve_inodes: 10,
    }
}
fn ample() -> Space {
    Space {
        bytes: 100 * G,
        free_bytes: 50 * G,
        inodes: 100,
        free_inodes: 50,
    }
}
#[test]
fn interleaved_open_transactions_and_replay() -> std::result::Result<(), exn::Exn> {
    let dir = tempfile::tempdir()?;
    let mut q = SpoolQuota::new(dir.path(), limits(), true)?;
    q.reserve_at(1, 6 * G, 1, None, ample())?;
    let e = q.reserve_at(2, 6 * G, 1, Some(123), ample()).unwrap_err();
    assert_eq!(e.required_bytes, 12 * G);
    assert_eq!(e.blocking_xids, [1, 2]);
    assert_eq!(e.wal_headroom, Some(123));
    q.finish(1);
    q.reserve_at(2, 6 * G, 1, None, ample())?;
    let mut w = ProgressWatchdog::new(8, 2);
    w.replay(8, &q, None)?;
    w.replay(9, &q, None)?;
    w.replay(8, &q, None)?;
    assert_eq!(w.replay(9, &q, None).unwrap_err().blocking_xids, [2]);
    Ok(())
}
#[test]
fn spool_reserves_and_descriptors() -> std::result::Result<(), exn::Exn> {
    let dir = tempfile::tempdir()?;
    assert!(SpoolQuota::new(std::path::Path::new(""), limits(), false).is_err());
    assert!(SpoolQuota::new(std::path::Path::new("/tmp"), limits(), false).is_err());
    let mut q = SpoolQuota::new(dir.path(), limits(), true)?;
    for d in [
        Space {
            free_bytes: 100,
            ..ample()
        },
        Space {
            free_inodes: 10,
            ..ample()
        },
    ] {
        assert!(q.reserve_at(1, 1, 1, None, d).is_err());
    }
    q.reserve(1, 1, 1, None)?;
    assert!(q.reserve_at(1, 1, 3, None, ample()).is_err());
    q.reserve_at(2, 1, 1, None, ample())?;
    assert!(q.reserve_at(3, 1, 1, None, ample()).is_err());
    Ok(())
}

#[test]
fn btrfs_fuse_zero_inodes_and_cgroup_page_cache_do_not_trigger_false_red()
-> std::result::Result<(), exn::Exn> {
    // Filesystems that do not report inodes (f_files == 0, e.g. btrfs/FUSE) skip inode gates.
    let no_inodes = Space {
        bytes: 100 * G,
        free_bytes: 50 * G,
        inodes: 0,
        free_inodes: 0,
    };
    let mut ctrl = MemDiskController::new(2 * G);
    assert_eq!(
        ctrl.sample(Sample {
            rss: 100 << 20,
            cgroup: 0,
            disk: no_inodes,
        }),
        MemDiskLevel::Green
    );
    let dir = tempfile::tempdir()?;
    let mut q = SpoolQuota::new(dir.path(), limits(), true)?;
    q.reserve_at(1, 1 << 20, 1, None, no_inodes)?;

    // cgroup memory.stat prefers `anon`, falling back to `memory.current - inactive_file`.
    let stat_with_anon = "anon 314572800\nfile 1700000000\ninactive_file 1500000000\n";
    assert_eq!(parse_cgroup_memory_stat(stat_with_anon, 2 * G), 314_572_800);
    let stat_without_anon = "file 1700000000\ninactive_file 1500000000\n";
    assert_eq!(
        parse_cgroup_memory_stat(stat_without_anon, 2 * G),
        (2 * G) - 1_500_000_000
    );
    Ok(())
}
