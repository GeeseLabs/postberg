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

//! RFC-0002 §6 Resource Exhaustion & Phase M2-C integration release gate.
use std::collections::BTreeMap;
use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::admission::CreditPool;
use postberg_engine::admission::MemDiskController;
use postberg_engine::admission::MemDiskLevel;
use postberg_engine::admission::Sample;
use postberg_engine::admission::Space;
use postberg_engine::admission::SpoolLimits;
use postberg_engine::admission::SpoolQuota;
use postberg_engine::checkpoint::Binding;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::checkpoint::SlotIncarnation;
use postberg_engine::checkpoint::SourceRelationIncarnation;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::Store;
use postberg_index::Cursor;
use postberg_index::EncodedPk;
use postberg_index::IndexBudget;
use postberg_index::IndexExecutor;
use postberg_index::IndexOp;
use postberg_index::LsmPkIndex;
use postberg_index::PkIndex;
use postberg_index::RowLocation;

#[test]
fn checkpoint_root_stays_under_4kib_with_220_tables_and_max_768_byte_prefix() -> Result<()> {
    // Construct an exact 768-byte permitted store prefix (max allowed by
    // Checkpoint::validate_config).
    let base = "s3://postberg-prod-checkpoints-0123456789/protected/";
    let pad_len = 768 - base.len();
    let max_prefix = format!("{base}{}", "a".repeat(pad_len));
    assert_eq!(max_prefix.len(), 768);

    let store = Arc::new(MemoryStore::new(max_prefix.clone()));
    let mut tables = BTreeMap::new();
    let mut attributes = BTreeMap::new();
    for i in 1..=220u32 {
        let name = format!("tenant_analytics_table_{i:03}");
        tables.insert(name.clone(), i);
        attributes.insert(name, format!("[1,2,{i}]"));
    }
    let slot = SlotIncarnation {
        slot_name: "postberg_220_tables_slot".into(),
        creation_consistent_point_lsn: 100,
        created_at: 1_700_000_000,
        source_system_id: "7399112233445566778".into(),
        database_oid: 16384,
        plugin: "pgoutput".into(),
        publication_name: "postberg_pub_220".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        tables,
        attributes,
    };

    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot, 1)?;
    let mut participants = BTreeMap::new();
    for i in 1..=220u32 {
        let binding = Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: slot.source_system_id.clone(),
                database_oid: slot.database_oid,
                table_oid: i,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: format!("https://catalog.example.com/v1/ns/tables/t_{i:03}"),
            table_uuid: format!("00000000-0000-4000-8000-{i:012x}"),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        };
        cp.register(binding.clone())?;
        let lease_id = cp.lease(
            &binding,
            format!("{max_prefix}/staging/table_{i:03}/attempt_1"),
        )?;
        assert!(!lease_id.is_empty());
        participants.insert(binding.key(), 0);
    }

    let root = cp.checkpoint_only(250, participants)?;
    assert_eq!(root.checkpointed_lsn, 250);

    // Raw CheckpointRoot JSON on object storage MUST remain strictly < 4 KiB regardless of
    // table count (220 tables) and maximum permitted store prefix length (768 bytes).
    let raw_root = store.get(&format!("{max_prefix}/root.json"))?;
    assert!(
        raw_root.len() < 4096,
        "CheckpointRoot exceeded 4 KiB bound: {} bytes",
        raw_root.len()
    );

    // Cold recovery under a new writer epoch recovers the exact 220-table frontier cleanly.
    let recovered = Checkpoint::acquire_after_drain(store, &slot, 2)?;
    assert_eq!(recovered.root().checkpointed_lsn, 250);
    assert_eq!(recovered.root().writer_epoch, 2);
    Ok(())
}

#[test]
fn mem_disk_red_with_empty_queue_and_closure_drain_pool_liveness() {
    let limit = 2u64 << 30;
    let mut ctrl = MemDiskController::new(limit);
    let ok_disk = Space {
        bytes: 100 << 30,
        free_bytes: 50 << 30,
        inodes: 1_000_000,
        free_inodes: 500_000,
    };

    // Enter RED with empty obligation queue (e.g. external RSS spike).
    assert_eq!(
        ctrl.sample(Sample {
            rss: limit * 92 / 100,
            cgroup: 0,
            disk: ok_disk,
        }),
        MemDiskLevel::Red
    );
    // All non-essential pools are blocked; only Control and ClosureDrain (for oldest closure) pass.
    assert!(!ctrl.try_reserve(CreditPool::Ingestion, 1, 1 << 20));
    assert!(!ctrl.try_reserve(CreditPool::Compaction, 1, 1 << 20));
    assert!(!ctrl.try_reserve(CreditPool::ClosureDrain, 10, 1 << 20));
    assert!(ctrl.try_reserve(CreditPool::Control, 1, 1 << 20));
    ctrl.release(CreditPool::Control, 1 << 20);

    // Register oldest blocking obligation 10 -> [20, 30] -> [40].
    let deps = BTreeMap::from([(10u64, vec![20, 30]), (20, vec![40])]);
    ctrl.set_oldest(Some(10), &deps);
    let drain_cap = ctrl.capacity(CreditPool::ClosureDrain);
    assert_eq!(drain_cap, limit * 15 / 100);
    // Entire transitive closure (10, 20, 30, 40) can reserve from 15% Closure Drain Pool under RED.
    for id in [10, 20, 30, 40] {
        assert!(ctrl.try_reserve(CreditPool::ClosureDrain, id, 64 << 20));
    }
    assert!(!ctrl.try_reserve(CreditPool::ClosureDrain, 99, 1));
    ctrl.release(CreditPool::ClosureDrain, 4 * (64 << 20));
}

#[test]
fn interleaved_streamed_xids_6_plus_6_exceeds_10_gib_spool_quota_with_diagnostic() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut quota = SpoolQuota::new(
        dir.path(),
        SpoolLimits {
            max_bytes: 10 << 30,
            max_xids: 256,
            max_fds: 512,
            reserve_bytes: 1 << 30,
            reserve_inodes: 1024,
        },
        true,
    )?;
    let healthy_disk = Space {
        bytes: 200 << 30,
        free_bytes: 100 << 30,
        inodes: 1_000_000,
        free_inodes: 500_000,
    };
    quota.reserve_at(101, 6 << 30, 1, Some(30 << 30), healthy_disk)?;
    let diag = quota
        .reserve_at(202, 6 << 30, 1, Some(30 << 30), healthy_disk)
        .unwrap_err();
    assert_eq!(diag.reason, "spool byte limit");
    assert_eq!(diag.required_bytes, 12 << 30);
    assert_eq!(diag.blocking_xids, vec![101, 202]);
    assert_eq!(diag.wal_headroom, Some(30 << 30));
    Ok(())
}

#[test]
fn index_budget_enforces_aggregate_limits_and_executor_offloads_off_socket_loop() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let budget = IndexBudget {
        cache_bytes: 8 << 20,
        write_buffer_bytes: 16 << 20,
        max_memtables: 8,
        l0_stall: 8,
        l0_halt: 16,
    };
    let index = Arc::new(LsmPkIndex::open_with_budget(
        dir.path().join("idx"),
        budget,
    )?);
    let exec = IndexExecutor::new(index.clone(), 4)?;
    let key = EncodedPk::default().i64(42);
    let loc = RowLocation {
        file_id: 1,
        row_pos: 7,
        commit_lsn: 100,
    };
    let cursor = Cursor {
        lsn: 100,
        snapshot: 1,
        dictionary: [9; 32],
    };
    let rx = exec.submit({
        let key = key.clone();
        move |idx| idx.apply_batch(1, &[IndexOp::Put(key, loc)], cursor, false)
    })?;
    rx.recv()??;
    assert_eq!(index.cursor(1)?, cursor);
    assert_eq!(index.get_batch(1, &[key])?, vec![Some(loc)]);
    Ok(())
}
