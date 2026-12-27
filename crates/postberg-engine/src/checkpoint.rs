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

//! Durable slot state. Only the root is mutable. Its ETag protects the whole
//! transition, including checkpoint-only barriers across several tables.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;

use exn::OptionExt;
use exn::bail;
use exn::ensure;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::Retention;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_pg::SlotObservation;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use uuid::Uuid;

use crate::EngineError;
use crate::Result;
use crate::cutover::Activation;
use crate::cutover::ActivationTarget;
use crate::cutover::Generation;
use crate::cutover::PartialCoverage;
use crate::cutover::Promotion;
use crate::error::failure;
use crate::error::from_exn;

mod sweep;
pub use sweep::GcReport;

use crate::Credits;

pub type Hash = [u8; 32];
pub fn digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}
fn uuid() -> String {
    Uuid::new_v4().to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SlotIncarnation {
    pub slot_name: String,
    pub creation_consistent_point_lsn: u64,
    pub created_at: u64,
    pub source_system_id: String,
    pub database_oid: u32,
    pub plugin: String,
    pub publication_name: String,
    pub publication_epoch: u64,
    pub timeline_id: u32,
    pub timeline_divergence_lsn: Option<u64>,
    pub tables: BTreeMap<String, u32>,
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
}
// Legacy small records embed the complete contract. Large records bind
// each table to immutable, independently bounded evidence by SHA-256.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct SlotRecord {
    #[serde(flatten)]
    slot: SlotIncarnation,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    attribute_shards: BTreeMap<String, String>,
}
impl SlotRecord {
    fn prepare(slot: &SlotIncarnation) -> Result<Self> {
        let mut record = Self {
            slot: slot.header(),
            attribute_shards: BTreeMap::new(),
        };
        // Use the worst case even before CREATE has returned its LSN.
        record.slot.creation_consistent_point_lsn = u64::MAX;
        let mut largest_shard = 0;
        if slot.attributes.values().map(String::len).sum::<usize>() <= object_limit("slot") {
            record.slot.attributes.clone_from(&slot.attributes);
            if serde_json::to_vec(&record).map_err(failure)?.len() > object_limit("slot") {
                record.slot.attributes.clear();
            }
        }
        if record.slot.attributes.is_empty() {
            for (name, attrs) in &slot.attributes {
                let bytes = serde_json::to_vec(attrs).map_err(failure)?;
                ensure!(
                    bytes.len() <= object_limit("attributes"),
                    EngineError::new(format!("oversized slot attributes for {name}"))
                );
                largest_shard = largest_shard.max(bytes.len());
                record
                    .attribute_shards
                    .insert(name.clone(), hex::encode(digest(&bytes)));
            }
        }
        let size = serde_json::to_vec(&record).map_err(failure)?.len();
        ensure!(
            size <= object_limit("slot"),
            EngineError::new("oversized slot checkpoint")
        );
        // The caller already holds the configured backend frame. Model the
        // initial root and its three empty directories, then the slot directory
        // retained across one shard read. Smaller shards reuse the same peak.
        let mut decoded = Credits::reserve(ROOT_CREDITS)?;
        let empty = serde_json::to_vec(&Directory::<()>::Inline(Manifest::new()))
            .map_err(failure)?
            .len();
        for kind in ["tables", "intents", "leases"] {
            let _wire = wire_credits(kind)?;
            charge_decoded(&mut decoded, kind, empty)?;
        }
        {
            let _wire = wire_credits("slot")?;
            charge_decoded(&mut decoded, "slot", size)?;
        }
        if largest_shard > 0 {
            let _wire = wire_credits("attributes")?;
            charge_decoded(&mut decoded, "attributes", largest_shard)?;
        }
        record.slot.creation_consistent_point_lsn = slot.creation_consistent_point_lsn;
        Ok(record)
    }

    fn save(store: &dyn Store, slot: &SlotIncarnation) -> Result<Hash> {
        let record = Self::prepare(slot)?;
        for name in record.attribute_shards.keys() {
            save(store, "attributes", &slot.attributes[name])?;
        }
        save(store, "slot", &record)
    }

    // A standalone inspection can request the full contract. Managed startup
    // already owns it, so compare each shard and retain only the header.
    fn load(
        store: &dyn Store,
        hash: &Hash,
        live: Option<&SlotIncarnation>,
    ) -> Result<SlotIncarnation> {
        let mut decoded = Credits::default();
        let mut record: Self = load(store, "slot", hash, &mut decoded)?;
        if let Some(live) = live {
            ensure!(
                record.slot.attributes.len() + record.attribute_shards.len()
                    == live.attributes.len(),
                EngineError::new("source lineage or membership changed")
            );
            for (name, attrs) in &record.slot.attributes {
                let live_attrs = live
                    .attributes
                    .get(name)
                    .ok_or_raise(|| EngineError::new("source lineage or membership changed"))?;
                if let Err(err) = postberg_pg::contract_evidence_compatible(attrs, live_attrs) {
                    return Err(from_exn(err)
                        .raise(EngineError::new("source lineage or membership changed")));
                }
            }
        }
        for (name, value) in record.attribute_shards {
            ensure!(
                !record.slot.attributes.contains_key(&name),
                EngineError::new("duplicate slot evidence")
            );
            let mut hash = [0; 32];
            hex::decode_to_slice(value, &mut hash).map_err(failure)?;
            let mut shard = Credits::default();
            let attrs: String = load(store, "attributes", &hash, &mut shard)?;
            if let Some(live) = live {
                let live_attrs = live
                    .attributes
                    .get(&name)
                    .ok_or_raise(|| EngineError::new("source lineage or membership changed"))?;
                if let Err(err) = postberg_pg::contract_evidence_compatible(&attrs, live_attrs) {
                    return Err(from_exn(err)
                        .raise(EngineError::new("source lineage or membership changed")));
                }
            } else {
                // The directory already covers the map entries. Only an
                // explicit full inspection retains the string allocations.
                decoded.grow(attrs.capacity())?;
                record.slot.attributes.insert(name, attrs);
            }
        }
        if live.is_some() {
            record.slot.attributes.clear();
        }
        Ok(record.slot)
    }
}

impl SlotIncarnation {
    fn contract_bytes(&self) -> usize {
        postberg_pg::contract_buffer_bytes(self.tables.len())
            + self
                .attributes
                .iter()
                .map(|(name, evidence)| postberg_pg::contract_entry_bytes(name, evidence))
                .sum::<usize>()
    }
    // Avoid cloning a potentially very wide live contract.
    fn header(&self) -> Self {
        Self {
            slot_name: self.slot_name.clone(),
            creation_consistent_point_lsn: self.creation_consistent_point_lsn,
            created_at: self.created_at,
            source_system_id: self.source_system_id.clone(),
            database_oid: self.database_oid,
            plugin: self.plugin.clone(),
            publication_name: self.publication_name.clone(),
            publication_epoch: self.publication_epoch,
            timeline_id: self.timeline_id,
            timeline_divergence_lsn: self.timeline_divergence_lsn,
            tables: self.tables.clone(),
            attributes: BTreeMap::new(),
        }
    }

    /// Reserve the exact contract before CREATE. A claim carries the
    /// evidence digests, which must be reproduced by a retry's live query.
    pub fn claim(
        &mut self,
        store: &dyn Store,
        epoch: u64,
        slot_exists: bool,
        wire: u32,
    ) -> Result<()> {
        Checkpoint::validate_config(store, epoch, wire)?;
        ensure!(
            wire as usize + self.contract_bytes() + recovery_headroom(0) <= Credits::ceiling(),
            EngineError::new("insufficient cold recovery headroom for source contract")
        );
        let key = format!("{}/creating-slot.json", store.root());
        let mut record = SlotRecord::prepare(self)?;
        let _wire = wire_credits("slot")?;
        if let Some((bytes, _)) = store
            .get_with_etag(&key, object_limit("slot"))
            .map_err(from_exn)?
        {
            let mut decoded = Credits::default();
            charge_decoded(&mut decoded, "slot", bytes.len())?;
            let claim: SlotRecord = serde_json::from_slice(&bytes).map_err(failure)?;
            record.slot.created_at = claim.slot.created_at;
            ensure!(
                record == claim,
                EngineError::new("slot creation claim mismatch")
            );
            self.created_at = record.slot.created_at;
        } else {
            ensure!(
                !slot_exists,
                EngineError::new("unknown slot incarnation, rebootstrap required")
            );
            let bytes = serde_json::to_vec(&record).map_err(failure)?;
            ensure!(
                bytes.len() <= object_limit("slot"),
                EngineError::new("oversized slot claim")
            );
            store.put_if_none_match(&key, bytes).map_err(from_exn)?;
        }
        // A claim proves permission to CREATE, never ownership of a slot.
        ensure!(
            !slot_exists,
            EngineError::new("ambiguous slot incarnation after CREATE, rebootstrap required")
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceRelationIncarnation {
    pub source_system_id: String,
    pub database_oid: u32,
    pub table_oid: u32,
    pub topology_generation: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Binding {
    pub source_relation_incarnation: SourceRelationIncarnation,
    pub membership_epoch: u64,
    pub destination_catalog_id: String,
    pub table_uuid: String,
    pub target_ref: String,
    pub destination_generation: u64,
    pub activation_id: String,
}
impl Binding {
    pub fn key(&self) -> String {
        format!(
            "{}:{}",
            self.source_relation_incarnation.table_oid, self.destination_generation
        )
    }
}

// Omit new zero-valued fields to preserve legacy root and PREPARED hashes.
fn is_zero(value: &u64) -> bool {
    *value == 0
}
fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckpointRoot {
    pub checkpoint_version: u64,
    pub transition_id: String,
    pub transition_digest: Hash,
    pub writer_instance_id: String,
    pub writer_epoch: u64,
    pub gc_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_acquisition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweeping: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub clean_shutdown: bool,
    pub checkpointed_lsn: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub idle_covered_through_lsn: u64,
    pub slot_incarnation_sha256: Hash,
    pub table_manifest_sha256: Hash,
    pub intent_manifest_sha256: Hash,
    pub lease_manifest_sha256: Hash,
}
impl CheckpointRoot {
    fn coverage(&self, t: &TableCheckpoint) -> u64 {
        if t.last_snapshot_id == 0 && t.partial_coverage.is_some() {
            return 0;
        }
        if t.participates() {
            t.covered_through_lsn.max(self.idle_covered_through_lsn)
        } else {
            t.covered_through_lsn
        }
    }
    pub(crate) fn effective_table(&self, t: &TableCheckpoint) -> TableCheckpoint {
        let mut table = t.clone();
        table.covered_through_lsn = self.coverage(t);
        table
    }
    fn checksum(&self) -> Result<Hash> {
        let mut root = self.clone();
        root.transition_digest = [0; 32];
        Ok(digest(&serde_json::to_vec(&root).map_err(failure)?))
    }
    fn encode(&mut self) -> Result<Vec<u8>> {
        self.transition_digest = self.checksum()?;
        let bytes = serde_json::to_vec(self).map_err(failure)?;
        ensure!(
            bytes.len() < 4096,
            EngineError::new("checkpoint root overflow")
        );
        Ok(bytes)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableCheckpoint {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_coverage: Option<PartialCoverage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<Generation>,
    pub binding: Binding,
    pub last_snapshot_id: u64,
    pub last_published_batch_id: u64,
    pub successor_transition_digest: Hash,
    pub covered_through_lsn: u64,
    pub last_data_lsn: u64,
    pub schema_generation: u32,
    pub reset_generation: u64,
    pub dict_generation: u64,
    pub dictionary: Option<Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_anchor: Option<Hash>,
    #[serde(default)]
    pub live_set: Option<Hash>,
    #[serde(default)]
    pub cancellation_through: u64,
    pub cancellation_manifest: Option<Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery: Option<TableRecovery>,
}

impl TableCheckpoint {
    pub(crate) fn empty(binding: Binding) -> Self {
        TableCheckpoint {
            binding,
            partial_coverage: None,
            generation: None,
            last_snapshot_id: 0,
            last_published_batch_id: 0,
            successor_transition_digest: [0; 32],
            covered_through_lsn: 0,
            last_data_lsn: 0,
            schema_generation: 0,
            reset_generation: 0,
            dict_generation: 0,
            dictionary: None,
            external_anchor: None,
            live_set: None,
            recovery: None,
            cancellation_manifest: None,
            cancellation_through: 0,
        }
    }
}
// Persist the peak over the entire live dictionary chain. A small delta
// can reference a much larger base, even after most files are retired.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct TableRecovery {
    resident: usize,
    dictionary_page: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Lease {
    #[serde(default, skip_serializing_if = "is_zero")]
    staged_at_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    protection_deadline_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    expiring: Vec<u64>,
    gc_epoch: u64,
    binding: Binding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_snapshot: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reader: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retired: Option<u64>,
    data_prefix: String,
    metadata_prefix: String,
    // A PREPARED successor can win the catalog CAS before finish().
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<(TableRecovery, usize)>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancellationCertificate {
    pub table_binding_id: String,
    pub generation: (u32, u64),
    pub key_ops_digest: Hash,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cancelled_count: u64,
    pub contributing_commit_seqs: Vec<u64>,
    pub min_lsn: u64,
    pub max_lsn: u64,
}
impl CancellationCertificate {
    // Each key history is hashed in operation order. Add those fingerprints
    // modulo 2^256 so grouping keys by spill run or flush window cannot
    // change the proof. Multiplicity is also recorded without wrapping.
    pub(crate) fn accumulate(&mut self, fingerprint: Hash, count: u64) -> Result<()> {
        self.cancelled_count = self
            .cancelled_count
            .checked_add(count)
            .ok_or_raise(|| EngineError::new("cancellation count overflow"))?;
        let mut carry = 0u16;
        for (byte, add) in self.key_ops_digest.iter_mut().zip(fingerprint).rev() {
            let sum = u16::from(*byte) + u16::from(add) + carry;
            *byte = sum as u8;
            carry = sum >> 8;
        }
        Ok(())
    }

    /// Only after the sequencer verifies every contributing obligation may
    /// the unsplittable interval be represented by its two endpoints.
    pub fn compact(&self) -> Result<Self> {
        ensure!(
            self.valid_range(),
            EngineError::new("invalid cancellation interval")
        );
        let mut bounds = vec![self.contributing_commit_seqs[0]];
        if self.min_lsn != self.max_lsn {
            bounds.push(*self.contributing_commit_seqs.last().unwrap());
        }
        Ok(Self {
            table_binding_id: self.table_binding_id.clone(),
            generation: self.generation,
            key_ops_digest: self.key_ops_digest,
            cancelled_count: self.cancelled_count,
            contributing_commit_seqs: bounds,
            min_lsn: self.min_lsn,
            max_lsn: self.max_lsn,
        })
    }

    pub fn extend(&mut self, next: &Self) -> Result<()> {
        ensure!(
            self.table_binding_id == next.table_binding_id
                && self.generation == next.generation
                && self.valid_range()
                && next.valid_range()
                && self.max_lsn < next.min_lsn
                && self.contributing_commit_seqs.last() < next.contributing_commit_seqs.first(),
            EngineError::new("incompatible or overlapping cancellation intervals")
        );
        self.accumulate(next.key_ops_digest, next.cancelled_count)?;
        self.max_lsn = next.max_lsn;
        self.contributing_commit_seqs.truncate(1);
        self.contributing_commit_seqs
            .push(*next.contributing_commit_seqs.last().unwrap());
        Ok(())
    }

    pub fn charge(&self) -> usize {
        512 + self.table_binding_id.len() + self.contributing_commit_seqs.len() * 24
    }
    pub fn valid_range(&self) -> bool {
        self.cancelled_count > 0
            && self.min_lsn <= self.max_lsn
            && self
                .contributing_commit_seqs
                .first()
                .is_some_and(|&s| s > 0)
            && self
                .contributing_commit_seqs
                .windows(2)
                .all(|w| w[0] < w[1])
            && (self.min_lsn == self.max_lsn) == (self.contributing_commit_seqs.len() == 1)
    }
}
#[derive(Serialize)]
struct ProofPage<'a> {
    previous: Option<Hash>,
    proofs: &'a [&'a CancellationCertificate],
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepared {
    #[serde(skip)]
    _decoded: Arc<Credits>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub staged_at_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub protection_deadline_ms: u64,
    pub intent_id: String,
    pub writer_instance_id: String,
    pub writer_epoch: u64,
    pub source_lineage: Hash,
    pub expected_parent_snapshot_id: Option<i64>,
    pub proposed_snapshot_id: u64,
    pub predecessor_batch_id: u64,
    pub successor_batch_id: u64,
    pub exact_replayable_commit_request: Value,
    pub successor_transition_digest: Hash,
    pub successor: TableCheckpoint,
    pub table_coverage_interval: (u64, u64),
    pub covered_commit_seqs: Vec<u64>,
    pub cancellation_certs: Vec<CancellationCertificate>,
    pub staged_object_uris: Vec<String>,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    Rejected,
    Unknown,
}

fn now_ms() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(failure)?
        .as_millis()
        .try_into()
        .map_err(failure)
}

impl Prepared {
    fn is_legacy_exclusive(&self, cat: &dyn IcebergCatalog) -> bool {
        self.staged_at_ms == 0
            && self.protection_deadline_ms == 0
            && match cat.retention() {
                Some(Retention::Postberg { .. }) => true,
                Some(Retention::Catalog { .. }) => false,
                None => cat.is_exclusive_local(),
            }
    }
    fn verify_staged_objects(&self, cat: &dyn IcebergCatalog) -> Result<()> {
        // Always bypass process-local caches against authoritative storage.
        let store = cat.store();
        for path in &self.staged_object_uris {
            ensure!(
                !store
                    .get_uncached(path, 256 << 20)
                    .map_err(from_exn)?
                    .is_empty(),
                EngineError::new("missing staged object after deadline")
            );
        }
        Ok(())
    }
    fn check_submission(&self, cat: &dyn IcebergCatalog) -> Result<()> {
        if self.is_legacy_exclusive(cat) {
            // M2-A PREPARED intents serialized without staging timestamps can
            // replay only under proven exclusive Postberg-owned retention after
            // authoritative verification of all staged objects.
            return self.verify_staged_objects(cat);
        }
        let now = now_ms()?;
        ensure!(
            self.staged_at_ms > 0 && self.staged_at_ms <= now,
            EngineError::new("unproven staging time")
        );
        let mut deadline = self.protection_deadline_ms;
        let mut margin = 0;
        match cat.retention() {
            Some(Retention::Postberg { .. }) => {}
            Some(Retention::Catalog {
                stage_to_outcome_ms,
                post_to_outcome_ms,
                orphan_window_ms,
                ..
            }) => {
                ensure!(
                    deadline != u64::MAX
                        && post_to_outcome_ms > 0
                        && stage_to_outcome_ms < orphan_window_ms,
                    EngineError::new("unproven staging protection")
                );
                deadline = deadline.min(
                    self.staged_at_ms
                        .checked_add(stage_to_outcome_ms)
                        .ok_or_raise(|| EngineError::new("deadline overflow"))?,
                );
                margin = post_to_outcome_ms;
            }
            None => {
                ensure!(
                    cat.is_exclusive_local(),
                    EngineError::new("unproven remote retention ownership, intent remains fenced")
                );
            }
        }
        ensure!(
            deadline.saturating_sub(now) > margin,
            EngineError::new("expired staging protection, intent remains fenced")
        );
        Ok(())
    }
    pub(crate) fn verify_committed(&self, cat: &dyn IcebergCatalog) -> Result<()> {
        if self.is_legacy_exclusive(cat) || self.check_submission(cat).is_err() {
            // A late success or legacy upgrade replay is not evidence that
            // orphan removal spared the files.
            self.verify_staged_objects(cat)?;
        }
        Ok(())
    }
    /// A retained, different commit consumed the immutable sequence. Under
    /// monotonic table allocation and no rollback, no copy can still win.
    pub(crate) fn allocation_lost(&self, meta: &Value) -> bool {
        let Some(snapshot) = self.exact_replayable_commit_request["updates"]
            .as_array()
            .and_then(|a| a.iter().find_map(|u| u.get("snapshot")))
        else {
            return false;
        };
        let Some(seq) = snapshot["sequence-number"].as_u64() else {
            return false;
        };
        postberg_iceberg::validate_descriptor(meta).is_ok()
            && meta["table-uuid"] == self.successor.binding.table_uuid
            && postberg_iceberg::head(meta)
                .is_ok_and(|h| h.map(|n| n as i64) == self.expected_parent_snapshot_id)
            && meta["last-sequence-number"]
                .as_u64()
                .is_some_and(|n| n >= seq)
            && meta["snapshots"].as_array().is_some_and(|snaps| {
                snaps.iter().any(|s| {
                    s["sequence-number"] == seq
                        && s["snapshot-id"].is_u64()
                        && s["manifest-list"].is_string()
                }) && snaps.iter().all(|s| {
                    s["snapshot-id"] != self.proposed_snapshot_id
                        && s["summary"]["postberg.intent_id"] != self.intent_id
                })
            })
    }

    /// Only a complete, competing parent CAS proves rejection. This assumes
    /// the exclusively managed, never-rolled-back main branch.
    pub fn classify(&self, meta: &Value) -> Outcome {
        if self.successor.binding.target_ref != "main"
            || meta["table-uuid"] != self.successor.binding.table_uuid
            || postberg_iceberg::validate_descriptor(meta).is_err()
        {
            return Outcome::Unknown;
        }
        let Ok(Some(mut id)) = postberg_iceberg::head(meta) else {
            return Outcome::Unknown;
        };
        let Some(snaps) = meta["snapshots"].as_array() else {
            return Outcome::Unknown;
        };
        let Some(proposed) = self.exact_replayable_commit_request["updates"]
            .as_array()
            .and_then(|a| a.iter().find_map(|u| u.get("snapshot")))
        else {
            return Outcome::Unknown;
        };
        let Some(proposed_seq) = proposed["sequence-number"].as_u64() else {
            return Outcome::Unknown;
        };
        let mut sequence = meta["last-sequence-number"].as_u64();
        let mut visited = std::collections::BTreeSet::new();
        for _ in 0..snaps.len() {
            if !visited.insert(id) {
                return Outcome::Unknown;
            }
            if Some(id as i64) == self.expected_parent_snapshot_id {
                return Outcome::Unknown;
            }
            let mut matches = snaps.iter().filter(|s| s["snapshot-id"] == id);
            let Some(s) = matches.next() else {
                return Outcome::Unknown;
            };
            let Some(actual) = s["sequence-number"].as_u64() else {
                return Outcome::Unknown;
            };
            // Other refs may consume sequence numbers between two main
            // commits. The parent edge is authoritative, but its sequence
            // must be strictly smaller than the child.
            if matches.next().is_some() || !sequence.is_some_and(|ceiling| actual <= ceiling) {
                return Outcome::Unknown;
            }
            if s["summary"]["postberg.intent_id"] == self.intent_id
                || id == self.proposed_snapshot_id
            {
                return if postberg_iceberg::matches_proposal(s, proposed)
                    && s["summary"]["postberg.intent_digest"]
                        == hex::encode(self.successor_transition_digest)
                {
                    Outcome::Committed
                } else {
                    Outcome::Unknown
                };
            }
            // A missing link never establishes a competing root. Require
            // the expected retained parent and strictly monotonic sequence
            // ordering, allowing intervening sequence allocations on other refs.
            let Some(parent) = s["parent-snapshot-id"].as_i64().filter(|n| *n > 0) else {
                return Outcome::Unknown;
            };
            sequence = actual.checked_sub(1);
            if Some(parent) == self.expected_parent_snapshot_id {
                let mut parents = snaps.iter().filter(|p| p["snapshot-id"] == parent);
                let Some(p) = parents.next() else {
                    return Outcome::Unknown;
                };
                let Some(p_seq) = p["sequence-number"].as_u64() else {
                    return Outcome::Unknown;
                };
                if parents.next().is_some()
                    || !(p_seq < actual && p_seq < proposed_seq)
                    || !s["summary"]["operation"].is_string()
                    || !s["manifest-list"].is_string()
                    || snaps.iter().any(|other| {
                        other["snapshot-id"] == self.proposed_snapshot_id
                            || other["summary"]["postberg.intent_id"] == self.intent_id
                    })
                {
                    return Outcome::Unknown;
                }
                // Validate the retained expected parent and its retained
                // ancestry against visited nodes and sequence monotonicity.
                let mut cur = p;
                let mut cur_seq = p_seq;
                if !visited.insert(parent as u64) {
                    return Outcome::Unknown;
                }
                for _ in 0..=snaps.len() {
                    let ancestor_id = match cur.get("parent-snapshot-id") {
                        None | Some(Value::Null) => return Outcome::Rejected,
                        Some(v) => match v.as_i64().filter(|n| *n > 0) {
                            Some(n) => n as u64,
                            None => return Outcome::Unknown,
                        },
                    };
                    if ancestor_id == self.proposed_snapshot_id || !visited.insert(ancestor_id) {
                        return Outcome::Unknown;
                    }
                    let mut ancestor_matches =
                        snaps.iter().filter(|a| a["snapshot-id"] == ancestor_id);
                    let Some(ancestor) = ancestor_matches.next() else {
                        return Outcome::Rejected;
                    };
                    let Some(ancestor_seq) = ancestor["sequence-number"].as_u64() else {
                        return Outcome::Unknown;
                    };
                    if ancestor_matches.next().is_some() || ancestor_seq >= cur_seq {
                        return Outcome::Unknown;
                    }
                    cur = ancestor;
                    cur_seq = ancestor_seq;
                }
                return Outcome::Unknown;
            }
            id = parent as u64;
        }
        Outcome::Unknown
    }
    fn post(&self, cat: &dyn IcebergCatalog) -> Result<Outcome> {
        cat.acquire(
            self.expected_parent_snapshot_id
                .unwrap_or_default()
                .try_into()
                .map_err(failure)?,
        )
        .map_err(from_exn)?;
        self.check_submission(cat)?;
        match cat.submit(&self.exact_replayable_commit_request) {
            Ok(()) => {
                self.verify_committed(cat)?;
                Ok(Outcome::Committed)
            }
            Err(e)
                if postberg_iceberg::find_error::<postberg_iceberg::InvalidCommitResponse>(&e)
                    .is_some()
                    || postberg_iceberg::find_error::<postberg_iceberg::DurabilityFailure>(&e)
                        .is_some()
                    || matches!(
                        postberg_iceberg::find_error::<postberg_iceberg::CatalogError>(&e),
                        Some(postberg_iceberg::CatalogError::OwnershipConflict { .. })
                    ) =>
            {
                Err(from_exn(e))
            }
            // Even a structured rejection of this copy cannot rule out
            // an earlier forwarded copy. Require authoritative ancestry.
            Err(e) => {
                let meta = cat.metadata().map_err(from_exn)?;
                if postberg_iceberg::find_error::<postberg_iceberg::CatalogRejection>(&e).is_some()
                    && self.allocation_lost(&meta)
                {
                    return Ok(Outcome::Rejected);
                }
                let outcome = self.classify(&meta);
                if outcome == Outcome::Committed {
                    self.verify_committed(cat)?;
                }
                Ok(outcome)
            }
        }
    }
}

fn path(store: &dyn Store, kind: &str, hash: &Hash) -> String {
    let ext = if kind == "slot" { "json" } else { "bin" };
    format!("{}/{kind}/{}.{ext}", store.root(), hex::encode(hash))
}
fn immutable(store: &dyn Store, key: &str, data: Vec<u8>) -> Result<Hash> {
    let len = data.len();
    let hash = digest(&data);
    if let Err(write_error) = store.put_if_none_match(key, data) {
        if postberg_iceberg::find_error::<postberg_iceberg::DurabilityFailure>(&write_error)
            .is_some()
        {
            return Err(from_exn(write_error));
        }
        // Both a conflicting create and a lost response can mean the exact
        // object is already durable. Never accept mere key existence.
        let _wire = Credits::reserve(len * 2 + 1)?;
        // Local versioned reads also re-establish the directory barrier
        // after a previous process failed between rename and fsync.
        let (existing, _) = store
            .get_with_etag(key, len)
            .map_err(from_exn)?
            .ok_or_else(|| from_exn(write_error))?;
        ensure!(
            digest(&existing) == hash,
            EngineError::new("immutable object changed")
        );
    }
    Ok(hash)
}
fn save(store: &dyn Store, kind: &str, value: &impl Serialize) -> Result<Hash> {
    Ok(save_sized(store, kind, value)?.0)
}
fn save_sized(store: &dyn Store, kind: &str, value: &impl Serialize) -> Result<(Hash, usize)> {
    let bytes = serde_json::to_vec(value).map_err(failure)?;
    ensure!(
        bytes.len() <= object_limit(kind),
        EngineError::new(format!("oversized {kind} checkpoint"))
    );
    let len = bytes.len();
    Ok((
        immutable(store, &path(store, kind, &digest(&bytes)), bytes)?,
        len,
    ))
}
fn object_limit(kind: &str) -> usize {
    match kind {
        "slot" | "attributes" => 1 << 20,
        "dict" | "prepared" | "cancellations" => 64 << 20,
        _ => 4 << 20,
    }
}
const ROOT_CREDITS: usize = 64 << 10;
fn wire_bytes(kind: &str) -> usize {
    2 * object_limit(kind) + 1
}
fn wire_credits(kind: &str) -> Result<Credits> {
    Credits::reserve(wire_bytes(kind))
}
fn decoded_bytes(kind: &str, len: usize) -> usize {
    4096 + len * if kind == "dict" { 8 } else { 16 }
}
// Sequential cold open needs one catalog operation, scratch space, the
// live path map, and one dictionary page. Keep the full wire allowance
// even when the protected page-length bound permits a smaller read.
fn recovery_headroom(page: usize) -> usize {
    crate::memory_budget().catalog
        + crate::memory_budget().recovery
        + postberg_iceberg::DESCRIPTOR_LIMIT
        + wire_bytes("dict")
        + decoded_bytes("dict", page)
}
fn charge_decoded(decoded: &mut Credits, kind: &str, len: usize) -> Result<()> {
    // Cover typed maps, strings and transition clones before serde allocates.
    decoded.grow(decoded_bytes(kind, len))
}
fn checked<T: DeserializeOwned>(
    store: &dyn Store,
    key: &str,
    kind: &str,
    hash: &Hash,
    decoded: &mut Credits,
) -> Result<T> {
    Ok(checked_sized(store, key, kind, hash, decoded, object_limit(kind))?.0)
}
fn checked_sized<T: DeserializeOwned>(
    store: &dyn Store,
    key: &str,
    kind: &str,
    hash: &Hash,
    decoded: &mut Credits,
    limit: usize,
) -> Result<(T, usize)> {
    ensure!(
        limit <= object_limit(kind),
        EngineError::new(format!("oversized {kind} checkpoint"))
    );
    let _wire = Credits::reserve(2 * limit + 1)?;
    let bytes = store.get_bounded(key, limit).map_err(from_exn)?;
    ensure!(
        &digest(&bytes) == hash,
        EngineError::new(format!("corrupt checkpoint object {key}"))
    );
    charge_decoded(decoded, kind, bytes.len())?;
    Ok((
        serde_json::from_slice(&bytes).map_err(failure)?,
        bytes.len(),
    ))
}
fn load<T: DeserializeOwned>(
    store: &dyn Store,
    kind: &str,
    hash: &Hash,
    decoded: &mut Credits,
) -> Result<T> {
    checked(store, &path(store, kind, hash), kind, hash, decoded)
}

type Manifest<T> = BTreeMap<String, T>;
#[derive(Serialize, Deserialize)]
enum Directory<T> {
    Inline(Manifest<T>),
    Shards(BTreeMap<u8, Hash>),
}
fn partition<T>(map: &Manifest<T>) -> BTreeMap<u8, Manifest<&T>> {
    let mut groups = BTreeMap::<u8, Manifest<&T>>::new();
    for (key, value) in map {
        groups
            .entry(digest(key.as_bytes())[0] >> 4)
            .or_default()
            .insert(key.clone(), value);
    }
    groups
}
#[expect(
    clippy::too_many_arguments,
    reason = "checkpoint shard writer passes explicit store, prefix, shard bounds, and metadata fields"
)]
fn save_map<T: Serialize + PartialEq>(
    store: &dyn Store,
    kind: &str,
    map: &Manifest<T>,
    prior: &Manifest<T>,
    old: Hash,
    decoded: &mut Arc<Credits>,
    empty: Option<Hash>,
    donor: Option<&Mutex<Credits>>,
) -> Result<Hash> {
    if old != [0; 32] && map == prior {
        return Ok(old);
    }
    // A cloned view shares unchanged directory credits. Charge changed
    // objects by their exact encoded lengths, just as load_map does.
    let mut bytes = 0;
    let directory = if map.len() <= 32 {
        Directory::Inline(map.iter().map(|(k, v)| (k.clone(), v)).collect())
    } else {
        let previous = if prior.len() > 32 {
            partition(prior)
        } else {
            Default::default()
        };
        let mut shards = BTreeMap::new();
        for (bucket, group) in partition(map) {
            let (hash, len) = if previous.get(&bucket) == Some(&group) {
                let data = serde_json::to_vec(&group).map_err(failure)?;
                (digest(&data), data.len())
            } else {
                save_sized(store, kind, &group)?
            };
            bytes += decoded_bytes(kind, len);
            shards.insert(bucket, hash);
        }
        Directory::Shards(shards)
    };
    let (hash, len) = if map.is_empty()
        && let Some(hash) = empty
    {
        (hash, serde_json::to_vec(&directory).map_err(failure)?.len())
    } else {
        save_sized(store, kind, &directory)?
    };
    let need = bytes + decoded_bytes(kind, len);
    let next_credits = if let Some(pool) = donor {
        let mut guard = pool.lock().unwrap();
        if guard.bytes() >= need {
            guard.split(need)?
        } else {
            drop(guard);
            Credits::reserve(need)?
        }
    } else {
        Credits::reserve(need)?
    };
    *decoded = Arc::new(next_credits);
    Ok(hash)
}
fn load_map<T: DeserializeOwned>(
    store: &dyn Store,
    kind: &str,
    hash: &Hash,
) -> Result<(Manifest<T>, Arc<Credits>)> {
    let mut decoded = Credits::default();
    let map = match load(store, kind, hash, &mut decoded)? {
        Directory::Inline(m) => m,
        Directory::Shards(shards) => {
            let mut map = Manifest::new();
            for h in shards.values() {
                map.append(&mut load(store, kind, h, &mut decoded)?);
            }
            map
        }
    };
    Ok((map, Arc::new(decoded)))
}

#[derive(Clone)]
pub(crate) struct View {
    _decoded: Arc<Credits>,
    table_credits: Arc<Credits>,
    intent_credits: Arc<Credits>,
    lease_credits: Arc<Credits>,
    pub(crate) root: CheckpointRoot,
    etag: String,
    pub(crate) tables: Manifest<TableCheckpoint>,
    pub(crate) intents: Manifest<Hash>,
    leases: Manifest<Lease>,
    // Content-addressed empty manifests are immutable within a retention
    // epoch. Reuse only a proven reference from an installed root.
    empty_intents: Option<Hash>,
    empty_leases: Option<Hash>,
}
impl View {
    pub(crate) fn retire(&mut self, id: &str) {
        if self.root.sweeping.is_some() {
            if let Some(lease) = self.leases.get_mut(id) {
                lease.retired = Some(self.root.gc_epoch);
                lease.pending = None;
            }
        } else {
            self.leases.remove(id);
        }
    }
    // Check the candidate view under the root CAS serializer, including
    // every worker in a coalesced batch and on every retry. Charge growth
    // immediately and give shrinkage back only after the catalog CAS wins.
    fn check_recovery(&self, source_bytes: usize) -> Result<()> {
        // A directory has at most 16 shards plus a small hash directory.
        // Allow for the wrappers, per-object decode overhead and root.
        let mut directories = ROOT_CREDITS + 3 * (17 * 4096 + 16 * 4096);
        let mut resident = 0;
        let mut page = 0;
        let mut pending = 0;
        for t in self.tables.values() {
            // The fixed fields (including hashes, key and decimal counters)
            // fit in 2 KiB even after a checkpoint-only coverage advance.
            directories += 16 * (2048 + serde_json::to_vec(&t.binding).map_err(failure)?.len());
            if t.partial_coverage.is_some() || t.generation.is_some() {
                directories += 16
                    * serde_json::to_vec(&(&t.partial_coverage, &t.generation))
                        .map_err(failure)?
                        .len();
            }
            if t.last_snapshot_id != 0 {
                let r = t.recovery.unwrap_or(TableRecovery {
                    // Conservative bound for a legacy table still unopened
                    // during manual, one-table-at-a-time compaction.
                    resident: postberg_iceberg::DESCRIPTOR_LIMIT + (4 << 20),
                    dictionary_page: object_limit("dict"),
                });
                resident += r.resident;
                page = page.max(r.dictionary_page);
            }
        }
        for lease in self.leases.values() {
            directories += 16 * (512 + serde_json::to_vec(lease).map_err(failure)?.len());
            if let Some((next, len)) = lease.pending {
                let prior = self.tables[&lease.binding.key()].recovery;
                resident += next
                    .resident
                    .saturating_sub(prior.map_or(0, |r| r.resident));
                page = page.max(next.dictionary_page);
                pending = pending.max(decoded_bytes("prepared", len));
            }
        }
        // Cold open retains the source, view and prior coordinators. The
        // current schema-only coordinator fits in its final resident cost.
        // Path remapping coexists with the largest decoded dictionary page.
        let headroom = source_bytes + directories + pending + recovery_headroom(page);
        ensure!(
            resident + headroom <= Credits::ceiling(),
            EngineError::new(format!(
                "insufficient cold recovery headroom: {resident} resident + {headroom} recovery bytes"
            ))
        );
        Ok(())
    }

    fn validate_table_frontier(&self, slot: &SlotIncarnation) -> Result<()> {
        let frontier = self.root.checkpointed_lsn;
        let creation = slot.creation_consistent_point_lsn;
        let has_ready_or_initial_building = |oid: u32| {
            self.tables.values().any(|t| {
                t.binding.source_relation_incarnation.table_oid == oid
                    && ((t.primary()
                        && t.last_snapshot_id != 0
                        && self.root.coverage(t) >= frontier)
                        || (t.is_initial_building()
                            && self.root.effective_table(t).required_lsn() >= frontier))
            })
        };
        ensure!(
            frontier == 0
                || (frontier >= creation
                    && self
                        .tables
                        .values()
                        .filter(|t| t.primary() || t.is_initial_building())
                        .count()
                        == slot.tables.len()
                    && self
                        .tables
                        .values()
                        .filter(|t| t.participates())
                        .all(|t| self.root.effective_table(t).required_lsn() >= frontier)
                    && slot
                        .tables
                        .values()
                        .all(|oid| has_ready_or_initial_building(*oid))),
            EngineError::new("invalid per-table checkpoint frontier")
        );
        Ok(())
    }

    fn validate_frontier(&self, slot: &SlotIncarnation, confirmed: u64) -> Result<()> {
        let frontier = self.root.checkpointed_lsn;
        let creation = slot.creation_consistent_point_lsn;
        ensure!(
            confirmed >= creation,
            EngineError::new("slot regressed before creation point")
        );
        ensure!(
            confirmed <= frontier.max(creation),
            EngineError::new("slot advanced beyond checkpoint")
        );
        self.validate_table_frontier(slot)
    }

    fn read(store: &dyn Store) -> Result<Option<Self>> {
        let decoded = Credits::reserve(ROOT_CREDITS)?;
        let Some((bytes, etag)) = store
            .get_with_etag(&format!("{}/root.json", store.root()), 4095)
            .map_err(from_exn)?
        else {
            return Ok(None);
        };
        let root: CheckpointRoot = serde_json::from_slice(&bytes).map_err(failure)?;
        ensure!(
            bytes.len() < 4096
                && root.transition_digest == root.checksum()?
                && root.idle_covered_through_lsn <= root.checkpointed_lsn,
            EngineError::new("invalid checkpoint root")
        );
        let (tables, table_credits) = load_map(store, "tables", &root.table_manifest_sha256)?;
        let (intents, intent_credits) = load_map(store, "intents", &root.intent_manifest_sha256)?;
        let (leases, lease_credits) = load_map(store, "leases", &root.lease_manifest_sha256)?;
        Ok(Some(Self {
            tables,
            intents,
            leases,
            table_credits,
            intent_credits,
            lease_credits,
            _decoded: Arc::new(decoded),
            empty_intents: None,
            empty_leases: None,
            root,
            etag,
        }))
    }
    fn save(&mut self, store: &dyn Store, prior: &Self) -> Result<()> {
        self.save_with_donor(store, prior, None)
    }
    fn save_with_donor(
        &mut self,
        store: &dyn Store,
        prior: &Self,
        donor: Option<&Mutex<Credits>>,
    ) -> Result<()> {
        let root = &mut self.root;
        if root.gc_epoch != prior.root.gc_epoch
            || root.gc_acquisition.is_some()
            || prior.root.gc_acquisition.is_some()
        {
            self.empty_intents = None;
            self.empty_leases = None;
        } else if !prior.etag.is_empty() {
            if prior.intents.is_empty() {
                self.empty_intents = Some(prior.root.intent_manifest_sha256);
            }
            if prior.leases.is_empty() {
                self.empty_leases = Some(prior.root.lease_manifest_sha256);
            }
        }
        std::thread::scope(|scope| -> Result<()> {
            let intents = scope.spawn(|| {
                save_map(
                    store,
                    "intents",
                    &self.intents,
                    &prior.intents,
                    prior.root.intent_manifest_sha256,
                    &mut self.intent_credits,
                    self.empty_intents,
                    donor,
                )
            });
            let leases = scope.spawn(|| {
                save_map(
                    store,
                    "leases",
                    &self.leases,
                    &prior.leases,
                    prior.root.lease_manifest_sha256,
                    &mut self.lease_credits,
                    self.empty_leases,
                    donor,
                )
            });
            root.table_manifest_sha256 = save_map(
                store,
                "tables",
                &self.tables,
                &prior.tables,
                root.table_manifest_sha256,
                &mut self.table_credits,
                None,
                donor,
            )?;
            root.intent_manifest_sha256 = intents
                .join()
                .map_err(|_| exn::Exn::new(EngineError::new("intent writer failed")))??;
            root.lease_manifest_sha256 = leases
                .join()
                .map_err(|_| exn::Exn::new(EngineError::new("lease writer failed")))??;
            Ok(())
        })?;
        Ok(())
    }
}

type Change = Box<dyn Fn(&mut View, bool) -> Result<()> + Send>;
type Pending = (
    Change,
    mpsc::Sender<Result<CheckpointRoot>>,
    Option<Arc<Mutex<Credits>>>,
);
pub struct Checkpoint {
    trusted: std::sync::atomic::AtomicBool,
    source_bytes: usize,
    // Fill pre-upgrade estimates from verified raw state on the next CAS.
    // Keep them separate from the immutable, hashed predecessor view.
    recovered: Mutex<BTreeMap<String, (u64, TableRecovery)>>,
    store: Arc<dyn Store>,
    view: Mutex<View>,
    queue: Mutex<Vec<Pending>>,
    writer: Mutex<()>,
    prune_guard: std::sync::RwLock<()>,
    shutdown: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
    admission: std::sync::RwLock<bool>,
    uncertain: std::sync::atomic::AtomicBool,
    durability_failed: std::sync::atomic::AtomicBool,
}
impl Checkpoint {
    pub(crate) fn store_arc(&self) -> Arc<dyn Store> {
        self.store.clone()
    }

    pub(crate) fn load_slot_record(store: &dyn Store, sha: &Hash) -> Result<SlotIncarnation> {
        SlotRecord::load(store, sha, None)
    }

    pub fn validate_config(store: &dyn Store, epoch: u64, wire: u32) -> Result<()> {
        postberg_pg::validate_wire_limit(wire).map_err(from_exn)?;
        ensure!(
            store.root().len() <= 768 && !store.root().is_empty() && epoch > 0,
            EngineError::new("invalid checkpoint prefix or epoch")
        );
        Ok(())
    }

    /// Recover the two creation fields only after matching the live contract.
    /// Fenced slot-membership onboarding: verifies that the live slot shares
    /// the exact identity, lineage, frontier, and existing table attributes of
    /// the saved slot incarnation, and atomically records purely added tables
    /// in the checkpoint's `SlotRecord` without weakening [`Checkpoint::verify_slot`].
    pub fn onboard_tables(
        &self,
        observation: &SlotObservation,
        expanded: &mut SlotIncarnation,
    ) -> Result<Vec<String>> {
        let obs = observation.validate().map_err(from_exn)?;
        let saved = {
            let v = self.view.lock().unwrap();
            SlotRecord::load(&*self.store, &v.root.slot_incarnation_sha256, None)?
        };
        ensure!(
            expanded.source_system_id == saved.source_system_id
                && expanded.database_oid == saved.database_oid
                && expanded.slot_name == saved.slot_name
                && expanded.plugin == saved.plugin
                && expanded.publication_name == saved.publication_name
                && expanded.publication_epoch == saved.publication_epoch
                && expanded.timeline_id == saved.timeline_id
                && expanded.timeline_divergence_lsn == saved.timeline_divergence_lsn,
            EngineError::new("source lineage or slot identity changed")
        );
        for (table, oid) in &saved.tables {
            ensure!(
                expanded.tables.get(table) == Some(oid),
                EngineError::new(format!(
                    "existing table {table} missing or OID changed during onboarding"
                ))
            );
        }
        let added: Vec<(String, u32)> = expanded
            .tables
            .iter()
            .filter(|(name, _)| !saved.tables.contains_key(*name))
            .map(|(name, &oid)| (name.clone(), oid))
            .collect();
        expanded.created_at = saved.created_at;
        expanded.creation_consistent_point_lsn = saved.creation_consistent_point_lsn;
        if added.is_empty() {
            return Ok(vec![]);
        }
        let new_hash = SlotRecord::save(&*self.store, expanded)?;
        let expected_old_hash = self.root().slot_incarnation_sha256;
        let obs_clone = obs;
        let expanded_header = expanded.header();
        let added_for_cas = added.clone();
        self.change(move |v, retry| {
            if retry && v.root.slot_incarnation_sha256 == new_hash {
                return Ok(());
            }
            ensure!(
                v.root.slot_incarnation_sha256 == expected_old_hash,
                EngineError::new("slot incarnation changed concurrently")
            );
            ensure!(
                v.intents.is_empty(),
                EngineError::new("cannot onboard new tables while intents are pending")
            );
            v.validate_frontier(&saved, obs_clone)?;
            let start = v
                .root
                .checkpointed_lsn
                .max(expanded_header.creation_consistent_point_lsn);
            for (name, oid) in &added_for_cas {
                let binding = Binding {
                    source_relation_incarnation: SourceRelationIncarnation {
                        source_system_id: expanded_header.source_system_id.clone(),
                        database_oid: expanded_header.database_oid,
                        table_oid: *oid,
                        topology_generation: 1,
                    },
                    membership_epoch: expanded_header.publication_epoch,
                    destination_catalog_id: name.clone(),
                    table_uuid: String::new(),
                    target_ref: "main".into(),
                    destination_generation: 1,
                    activation_id: "initial".into(),
                };
                let key = binding.key();
                if let Some(existing) = v.tables.get(&key) {
                    ensure!(
                        matches!(existing.generation, Some(Generation::Retired { .. }))
                            && !v.generation_leased(&key),
                        EngineError::new(format!(
                            "table {name} (oid {oid}) still has an active or leased checkpoint generation"
                        ))
                    );
                }
                let mut b = TableCheckpoint::empty(binding);
                b.covered_through_lsn = start;
                b.generation = Some(Generation::Building {
                    primary: String::new(),
                });
                b.partial_coverage = Some(PartialCoverage {
                    committed_pk: None,
                    committed_cut_lsn: start,
                    mandatory_future_scan_obligation: true,
                    reset_generation: 0,
                    membership_epoch: expanded_header.publication_epoch,
                    complete: false,
                });
                v.tables.insert(key, b);
            }
            v.root.slot_incarnation_sha256 = new_hash;
            v.validate_frontier(&expanded_header, obs_clone)?;
            Ok(())
        })?;
        Ok(added.into_iter().map(|(name, _)| name).collect())
    }

    /// Atomically persist table retirement (e.g. `SIGHUP` table removal) into both
    /// the checkpoint's `SlotRecord` and `View.tables` inside a single fenced CAS so
    /// subsequent checkpoints, reconnects, and crash-restarts see the reduced
    /// membership consistently without resurrecting retired tables.
    pub fn retire_tables(&self, table_names: &[String]) -> Result<Vec<String>> {
        if table_names.is_empty() {
            return Ok(vec![]);
        }
        let (expected_old_hash, saved) = {
            let v = self.view.lock().unwrap();
            let hash = v.root.slot_incarnation_sha256;
            let saved = SlotRecord::load(&*self.store, &hash, None)?;
            (hash, saved)
        };
        let mut retired = Vec::new();
        let mut retired_oids = std::collections::BTreeSet::new();
        let mut reduced = saved.clone();
        for name in table_names {
            if let Some(oid) = reduced.tables.remove(name) {
                reduced.attributes.remove(name);
                retired.push(name.clone());
                retired_oids.insert(oid);
            }
        }
        if retired.is_empty() {
            return Ok(vec![]);
        }
        ensure!(
            !reduced.tables.is_empty(),
            EngineError::new("cannot retire the last remaining table from a replication slot")
        );
        let new_hash = SlotRecord::save(&*self.store, &reduced)?;
        let reduced_header = reduced.header();
        self.change(move |v, retry| {
            if retry && v.root.slot_incarnation_sha256 == new_hash {
                return Ok(());
            }
            ensure!(
                v.root.slot_incarnation_sha256 == expected_old_hash,
                EngineError::new("slot incarnation changed concurrently")
            );
            ensure!(
                v.intents.is_empty(),
                EngineError::new("cannot retire tables while intents are pending")
            );
            let matching_keys: Vec<String> = v
                .tables
                .iter()
                .filter(|(_, t)| {
                    retired_oids.contains(&t.binding.source_relation_incarnation.table_oid)
                        && t.participates()
                })
                .map(|(k, _)| k.clone())
                .collect();
            for key in &matching_keys {
                ensure!(
                    !v.busy(key),
                    EngineError::new("cannot retire table with active intent")
                );
            }
            for key in matching_keys {
                if v.generation_leased(&key) {
                    let through = v.root.coverage(&v.tables[&key]);
                    v.tables.get_mut(&key).unwrap().generation =
                        Some(Generation::Retired { through });
                } else {
                    v.tables.remove(&key);
                    v.retire(&format!("generation-{key}"));
                }
            }
            v.root.slot_incarnation_sha256 = new_hash;
            v.validate_table_frontier(&reduced_header)?;
            Ok(())
        })?;
        Ok(retired)
    }

    pub fn verify_slot(
        store: &dyn Store,
        observation: Option<&SlotObservation>,
        live: &mut SlotIncarnation,
    ) -> Result<bool> {
        let Some(v) = View::read(store)? else {
            return Ok(false);
        };
        let saved = SlotRecord::load(store, &v.root.slot_incarnation_sha256, Some(live))?;
        let mut expected = live.header();
        expected.created_at = saved.created_at;
        expected.creation_consistent_point_lsn = saved.creation_consistent_point_lsn;
        ensure!(
            expected == saved,
            EngineError::new("source lineage or membership changed")
        );
        v.validate_frontier(
            &saved,
            observation
                .ok_or_raise(|| EngineError::new("owned replication slot disappeared"))?
                .validate()
                .map_err(from_exn)?,
        )?;
        live.created_at = saved.created_at;
        live.creation_consistent_point_lsn = saved.creation_consistent_point_lsn;
        Ok(true)
    }

    pub fn next_epoch(store: &dyn Store) -> Result<u64> {
        View::read(store)?.map_or(Ok(1), |v| {
            v.root
                .writer_epoch
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("writer epoch overflow"))
        })
    }

    /// Inspect the durable checkpoint root's current `writer_epoch` and whether
    /// the previous writer recorded a clean graceful shutdown (`clean_shutdown == true`,
    /// zero pending intents, zero active sweeps, and zero unresolved expiration leases).
    pub fn inspect_epoch(store: &dyn Store) -> Result<Option<(u64, bool)>> {
        Ok(View::read(store)?.map(|v| {
            let clean = v.root.clean_shutdown
                && v.intents.is_empty()
                && v.root.sweeping.is_none()
                && !v.leases.values().any(|l| !l.expiring.is_empty());
            (v.root.writer_epoch, clean)
        }))
    }
    pub fn exists(store: &dyn Store) -> Result<bool> {
        Ok(View::read(store)?.is_some())
    }
    pub fn slot(store: &dyn Store) -> Result<Option<SlotIncarnation>> {
        Self::inspect_slot(store, None)
    }
    pub fn inspect_tables(
        store: &dyn Store,
    ) -> Result<Option<(SlotIncarnation, Vec<TableCheckpoint>)>> {
        let Some(v) = View::read(store)? else {
            return Ok(None);
        };
        let slot = SlotRecord::load(store, &v.root.slot_incarnation_sha256, None)?;
        Ok(Some((slot, v.tables.into_values().collect())))
    }
    pub fn inspect_slot(
        store: &dyn Store,
        observation: Option<&SlotObservation>,
    ) -> Result<Option<SlotIncarnation>> {
        let Some(v) = View::read(store)? else {
            return Ok(None);
        };
        let slot = SlotRecord::load(store, &v.root.slot_incarnation_sha256, None)?;
        if let Some(observation) = observation {
            v.validate_frontier(&slot, observation.validate().map_err(from_exn)?)?;
        }
        Ok(Some(slot))
    }
    /// Managed-exclusive lifecycle. The caller must terminate the old
    /// writer and drain all admitted catalog requests and storage DELETE requests
    /// before epoch transfer. This conclusively abandons a crashed sweep.
    pub fn acquire_after_drain(
        store: Arc<dyn Store>,
        slot: &SlotIncarnation,
        epoch: u64,
    ) -> Result<Arc<Self>> {
        Self::acquire(
            store,
            slot,
            epoch,
            postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES,
            None,
            None::<fn(&Prepared) -> Result<()>>,
        )
    }
    /// Close the race between checking the former owner's admitted POSTs
    /// and installing a new epoch. Any new PREPARED changes the root ETag,
    /// so the transfer CAS below must fail and the caller must retry.
    pub fn acquire_fenced(
        store: Arc<dyn Store>,
        slot: &SlotIncarnation,
        epoch: u64,
        observation: Option<&SlotObservation>,
        resolve: impl Fn(&Binding) -> Result<Arc<dyn IcebergCatalog>>,
    ) -> Result<Arc<Self>> {
        Self::acquire_fenced_limited(
            store,
            slot,
            epoch,
            observation,
            postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES,
            resolve,
        )
    }
    pub fn acquire_fenced_limited(
        store: Arc<dyn Store>,
        slot: &SlotIncarnation,
        epoch: u64,
        observation: Option<&SlotObservation>,
        wire: u32,
        resolve: impl Fn(&Binding) -> Result<Arc<dyn IcebergCatalog>>,
    ) -> Result<Arc<Self>> {
        Self::acquire(
            store,
            slot,
            epoch,
            wire,
            observation,
            Some(|p: &Prepared| {
                let _metadata = crate::Credits::catalog()?;
                let catalog = resolve(&p.successor.binding)?;
                let mut meta = catalog.metadata().map_err(from_exn)?;
                ensure!(
                    meta["table-uuid"] == p.successor.binding.table_uuid,
                    EngineError::new("destination changed during handoff")
                );
                if p.allocation_lost(&meta) {
                    return Ok(());
                }
                if postberg_iceberg::head(&meta)
                    .map_err(from_exn)?
                    .map(|id| id as i64)
                    == p.expected_parent_snapshot_id
                {
                    // The old request and this identical conditional replay
                    // cannot both win. A replay conflict alone proves nothing.
                    let _ = p.post(&*catalog)?;
                    meta = catalog.metadata().map_err(from_exn)?;
                }
                ensure!(
                    p.allocation_lost(&meta) || p.classify(&meta) != Outcome::Unknown,
                    EngineError::new("UNKNOWN catalog operation blocks epoch transfer")
                );
                Ok(())
            }),
        )
    }
    fn acquire(
        store: Arc<dyn Store>,
        slot: &SlotIncarnation,
        epoch: u64,
        wire: u32,
        observation: Option<&SlotObservation>,
        fence: Option<impl Fn(&Prepared) -> Result<()>>,
    ) -> Result<Arc<Self>> {
        Self::validate_config(&*store, epoch, wire)?;
        let source_bytes = wire as usize + slot.contract_bytes();
        let key = format!("{}/root.json", store.root());
        let owner = uuid();
        let mut view = if let Some(mut v) = View::read(&*store)? {
            ensure!(
                v.root.writer_epoch < epoch,
                EngineError::new("stale or reused writer epoch")
            );
            ensure!(
                SlotRecord::load(&*store, &v.root.slot_incarnation_sha256, Some(slot))?
                    == slot.header(),
                EngineError::new("slot incarnation changed")
            );
            // Validate this exact version before revoking the owner or
            // resolving even one catalog request. A changed ETag aborts
            // takeover and requires fresh source and checkpoint inspection.
            if let Some(observation) = observation {
                v.validate_frontier(slot, observation.validate().map_err(from_exn)?)?;
            } else {
                ensure!(
                    fence.is_none(),
                    EngineError::new("slot observation required before takeover")
                );
            }
            if let Some(token) = &v.root.sweeping {
                ensure!(
                    fence.is_none(),
                    EngineError::new(format!(
                        "terminate previous owner and drain outstanding DELETE requests for sweep {token}"
                    ))
                );
                // acquire_after_drain includes all old-owner storage requests.
                v.root.sweeping = None;
                v.root.gc_acquisition = None;
            }
            if v.leases
                .iter()
                .any(|(id, l)| !v.intents.contains_key(id) && !l.expiring.is_empty())
            {
                ensure!(
                    fence.is_none(),
                    EngineError::new(
                        "terminate previous owner and drain unresolved snapshot expiration requests"
                    )
                );
            }
            if !v.intents.is_empty() {
                // Revoke the old owner's CAS authority *before* replay. Leave
                // the epoch unchanged until downstream requests are resolved.
                // A crash here leaves every intent pinned for the next owner.
                v.root.writer_instance_id = uuid();
                v.root.clean_shutdown = false;
                v.root.checkpoint_version += 1;
                v.root.transition_id = uuid();
                v.etag = store
                    .put_if_match(&key, v.root.encode()?, &v.etag)
                    .map_err(from_exn)?;
            }
            for (id, sha) in &v.intents {
                let mut decoded = Credits::default();
                let intent: Prepared = checked(
                    &*store,
                    &format!("{}/intents/{id}.json", store.root()),
                    "prepared",
                    sha,
                    &mut decoded,
                )?;
                ensure!(
                    intent.intent_id == *id
                        && intent.source_lineage == v.root.slot_incarnation_sha256
                        && v.leases
                            .get(id)
                            .is_some_and(|l| l.binding == intent.successor.binding),
                    EngineError::new("invalid handoff intent")
                );
                if !id.starts_with("promotion-")
                    && let Some(ref fence) = fence
                {
                    fence(&intent)?;
                }
            }
            v.root.writer_instance_id = owner;
            v.root.writer_epoch = epoch;
            v.root.clean_shutdown = false;
            v.root.checkpoint_version += 1;
            v.root.transition_id = uuid();
            let prior = v.clone();
            v.leases.retain(|id, l| {
                v.intents.contains_key(id)
                    || id.starts_with("generation-")
                    || (l.reader.is_some()
                        && v.tables
                            .get(&l.binding.key())
                            .is_some_and(|t| t.generation.is_some()))
            });
            v.save(&*store, &prior)?;
            v
        } else {
            ensure!(
                observation.is_none(),
                EngineError::new("lost protected checkpoint")
            );
            let slot_hash = SlotRecord::save(&*store, slot)?;
            let mut v = View {
                _decoded: Arc::new(Credits::reserve(ROOT_CREDITS)?),
                table_credits: Default::default(),
                intent_credits: Default::default(),
                lease_credits: Default::default(),
                root: CheckpointRoot {
                    writer_instance_id: owner,
                    writer_epoch: epoch,
                    checkpoint_version: 1,
                    transition_id: uuid(),
                    gc_epoch: 0,
                    gc_acquisition: None,
                    sweeping: None,
                    clean_shutdown: false,
                    checkpointed_lsn: 0,
                    idle_covered_through_lsn: 0,
                    slot_incarnation_sha256: slot_hash,
                    transition_digest: [0; 32],
                    table_manifest_sha256: [0; 32],
                    intent_manifest_sha256: [0; 32],
                    lease_manifest_sha256: [0; 32],
                },
                etag: String::new(),
                tables: Manifest::new(),
                empty_intents: None,
                empty_leases: None,
                intents: Manifest::new(),
                leases: Manifest::new(),
            };
            v.save(&*store, &v.clone())?;
            v
        };
        let bytes = view.root.encode()?;
        view.etag = if view.etag.is_empty() {
            store.put_if_none_match(&key, bytes)
        } else {
            store.put_if_match(&key, bytes, &view.etag)
        }
        .or_else(|e| -> Result<String> {
            if postberg_iceberg::find_error::<postberg_iceberg::DurabilityFailure>(&e).is_some() {
                return Err(from_exn(e));
            }
            if let Some(v) = View::read(&*store)?
                && v.root.transition_digest == view.root.transition_digest
            {
                return Ok(v.etag);
            }
            Err(from_exn(e))
        })?;
        Ok(Arc::new(Self {
            source_bytes,
            trusted: Default::default(),
            recovered: Mutex::default(),
            store,
            view: Mutex::new(view),
            queue: Mutex::default(),
            writer: Mutex::default(),
            prune_guard: std::sync::RwLock::new(()),
            shutdown: Mutex::new(None),
            admission: std::sync::RwLock::new(true),
            uncertain: std::sync::atomic::AtomicBool::new(false),
            durability_failed: Default::default(),
        }))
    }
    /// Hold the admission guard through the downstream result, including
    /// ambiguity resolution. Epoch transfer is never a substitute for
    /// draining requests already forwarded by the managed catalog.
    pub fn post(&self, p: &Prepared, cat: &dyn IcebergCatalog) -> Result<Outcome> {
        use std::sync::atomic::Ordering;
        let open = self.admission.read().unwrap();
        ensure!(*open, EngineError::new("publisher drained"));
        let hash = digest(&serde_json::to_vec(p).map_err(failure)?);
        {
            let view = self.view.lock().unwrap();
            ensure!(
                view.intents.get(&p.intent_id) == Some(&hash)
                    && p.source_lineage == view.root.slot_incarnation_sha256,
                EngineError::new("proposal is not PREPARED")
            );
        }
        let result = p.post(cat);
        if matches!(result, Err(_) | Ok(Outcome::Unknown)) {
            self.uncertain.store(true, Ordering::Release);
        }
        result
    }
    /// Close admission and wait for all local POSTs. A timeout may leave an
    /// accepted request at the catalog. In that case require external drain.
    ///
    /// When no intents, sweeps, or pending snapshot expirations remain, records
    /// `clean_shutdown = true` in `root.json` so a subsequent restart on remote
    /// object storage can safely advance `writer_epoch` without manual intervention.
    pub fn drain(&self) -> Result<()> {
        *self.admission.write().unwrap() = false;
        ensure!(
            !self.uncertain.load(std::sync::atomic::Ordering::Acquire),
            EngineError::new("UNKNOWN request requires downstream drain")
        );
        if !self
            .durability_failed
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let can_mark = {
                let v = self.view.lock().unwrap();
                !v.root.clean_shutdown
                    && v.intents.is_empty()
                    && v.root.sweeping.is_none()
                    && !v.leases.values().any(|l| !l.expiring.is_empty())
            };
            if can_mark {
                self.change(|v, retry| {
                    if retry && v.root.clean_shutdown {
                        return Ok(());
                    }
                    if v.intents.is_empty()
                        && v.root.sweeping.is_none()
                        && !v.leases.values().any(|l| !l.expiring.is_empty())
                    {
                        v.root.clean_shutdown = true;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
    pub fn set_shutdown(&self, flag: Arc<std::sync::atomic::AtomicBool>) {
        *self.shutdown.lock().unwrap() = Some(flag);
    }

    fn is_shutting_down(&self) -> bool {
        self.shutdown
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    }

    fn sleep_backoff(&self, duration: std::time::Duration) -> bool {
        let step = std::time::Duration::from_millis(25);
        let mut remaining = duration;
        while !remaining.is_zero() {
            if self.is_shutting_down() {
                return false;
            }
            let chunk = remaining.min(step);
            std::thread::sleep(chunk);
            remaining = remaining.saturating_sub(chunk);
        }
        !self.is_shutting_down()
    }

    fn is_transient_store_err(err: &exn::Exn<EngineError>) -> bool {
        if crate::find_error::<postberg_iceberg::DurabilityFailure>(err).is_some()
            || crate::find_error::<postberg_iceberg::PreconditionConflict>(err).is_some()
        {
            return false;
        }
        if crate::find_error::<postberg_iceberg::AimdError>(err).is_some() {
            return true;
        }
        let msg = err.to_string().to_ascii_lowercase();
        let fatal = [
            "writer fenced",
            "checkpoint regressed",
            "invalid checkpoint",
            "corrupt checkpoint",
            "oversized",
            "memory budget",
            "insufficient cold recovery",
            "immutable object changed",
            "missing object",
        ];
        if fatal.iter().any(|needle| msg.contains(needle)) {
            return false;
        }
        [
            "error sending request",
            "connection reset",
            "connection refused",
            "timed out",
            "timeout",
            "broken pipe",
            "unexpected eof",
            "service unavailable",
            "throttled",
            "503",
            "502",
            "504",
            "500",
            "transient",
        ]
        .iter()
        .any(|needle| msg.contains(needle))
    }

    fn retry_transient<T>(&self, mut op: impl FnMut() -> Result<T>) -> Result<T> {
        let start = std::time::Instant::now();
        let max_total = std::time::Duration::from_secs(15);
        let mut delay = std::time::Duration::from_millis(100);
        let max_delay = std::time::Duration::from_secs(2);
        let mut attempt = 0usize;
        loop {
            match op() {
                Ok(val) => return Ok(val),
                Err(err) => {
                    if !Self::is_transient_store_err(&err)
                        || attempt >= 10
                        || start.elapsed() >= max_total
                        || self.is_shutting_down()
                    {
                        return Err(err);
                    }
                    let wait = delay.min(max_total.saturating_sub(start.elapsed()));
                    if wait.is_zero() || !self.sleep_backoff(wait) {
                        return Err(err);
                    }
                    delay = (delay.saturating_mul(2)).min(max_delay);
                    attempt += 1;
                }
            }
        }
    }

    pub fn root(&self) -> CheckpointRoot {
        self.view.lock().unwrap().root.clone()
    }
    pub fn table(&self, key: &str) -> Option<TableCheckpoint> {
        // Keep the stored table unchanged so idle advances reuse its shard.
        let view = self.view.lock().unwrap();
        view.tables.get(key).map(|t| view.root.effective_table(t))
    }
    pub fn registered_table_keys(&self) -> std::collections::BTreeSet<String> {
        self.view.lock().unwrap().tables.keys().cloned().collect()
    }

    // Group concurrently submitted transitions into a single conditional
    // root PUT. Never hold the view lock during object I/O.
    pub(crate) fn change(
        &self,
        apply: impl Fn(&mut View, bool) -> Result<()> + Send + 'static,
    ) -> Result<CheckpointRoot> {
        self.change_with_donor(apply, None)
    }
    fn change_with_donor(
        &self,
        apply: impl Fn(&mut View, bool) -> Result<()> + Send + 'static,
        donor: Option<Arc<Mutex<Credits>>>,
    ) -> Result<CheckpointRoot> {
        let (tx, rx) = mpsc::channel();
        self.queue
            .lock()
            .unwrap()
            .push((Box::new(apply), tx, donor));
        {
            let _guard = self.writer.lock().unwrap();
            if let Ok(result) = rx.try_recv() {
                return result;
            }
            // A small coalescing window saves whole network round trips
            // when many publication workers reach the same phase together.
            if self.store.root().starts_with("s3://") && self.view.lock().unwrap().tables.len() > 1
            {
                std::thread::sleep(std::time::Duration::from_millis(8));
            }
            let batch = std::mem::take(&mut *self.queue.lock().unwrap());
            if !batch.is_empty() {
                let result = if self
                    .durability_failed
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    Err(failure(postberg_iceberg::DurabilityFailure))
                } else {
                    self.cas(&batch)
                };
                if result.as_ref().is_err_and(|e| {
                    crate::find_error::<postberg_iceberg::DurabilityFailure>(e).is_some()
                }) {
                    self.durability_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                for (_, tx, _) in batch {
                    let _ = tx.send(result.as_ref().cloned().map_err(|e| {
                        if crate::find_error::<postberg_iceberg::DurabilityFailure>(e).is_some() {
                            failure(postberg_iceberg::DurabilityFailure)
                        } else {
                            exn::Exn::new(EngineError::new(e.to_string()))
                        }
                    }));
                }
            }
        }
        rx.recv().map_err(failure)?
    }
    fn cas(&self, batch: &[Pending]) -> Result<CheckpointRoot> {
        let mut old = self.view.lock().unwrap().clone();
        let key = format!("{}/root.json", self.store.root());
        let donor = batch.iter().find_map(|(_, _, d)| d.as_ref());
        for attempt in 0..16 {
            let mut next = old.clone();
            for (change, _, _) in batch {
                change(&mut next, attempt > 0)?;
            }
            for (key, &(snapshot, recovery)) in self.recovered.lock().unwrap().iter() {
                if let Some(t) = next.tables.get_mut(key)
                    && t.last_snapshot_id == snapshot
                {
                    t.recovery = Some(recovery);
                }
            }
            next.pin_generations()?;
            // Completing an already durable intent cannot require new
            // admission. This also lets legacy recovery finish before all
            // coordinators have been measured.
            if next.root.checkpointed_lsn > old.root.checkpointed_lsn
                || next.intents.keys().any(|id| !old.intents.contains_key(id))
                || next.leases.keys().any(|id| !old.leases.contains_key(id))
                || next.tables.len() > old.tables.len()
            {
                next.check_recovery(self.source_bytes)?;
            }
            if next.root.checkpointed_lsn > old.root.checkpointed_lsn
                || !next.intents.is_empty()
                || next.root.sweeping.is_some()
            {
                next.root.clean_shutdown = false;
            }
            next.root.checkpoint_version += 1;
            next.root.transition_id = uuid();
            self.retry_transient(|| {
                next.save_with_donor(&*self.store, &old, donor.map(Arc::as_ref))
            })?;
            if attempt > 0
                && next.root.table_manifest_sha256 == old.root.table_manifest_sha256
                && next.root.lease_manifest_sha256 == old.root.lease_manifest_sha256
                && next.root.intent_manifest_sha256 == old.root.intent_manifest_sha256
                && next.root.checkpointed_lsn == old.root.checkpointed_lsn
                && next.root.idle_covered_through_lsn == old.root.idle_covered_through_lsn
                && next.root.sweeping == old.root.sweeping
                && next.root.gc_epoch == old.root.gc_epoch
                && next.root.clean_shutdown == old.root.clean_shutdown
            {
                // The successor survived a superseding CAS. The readback
                // itself is sufficient proof, even if PUT is now unavailable.
                *self.view.lock().unwrap() = old.clone();
                return Ok(old.root);
            }
            let bytes = next.root.encode()?;
            let result = self.store.put_if_match(&key, bytes, &old.etag);
            #[cfg(debug_assertions)]
            let result = if result.is_ok()
                && next.root.checkpointed_lsn > old.root.checkpointed_lsn
                && old.root.checkpointed_lsn > 0
                && std::env::var_os("POSTBERG_TEST_LOST_ROOT").is_some()
            {
                eprintln!(
                    "injected lost successful root CAS at {}",
                    next.root.checkpointed_lsn
                );
                Err(exn::Exn::new(postberg_iceberg::IcebergError::new(
                    "lost successful root response",
                )))
            } else {
                result
            };
            match result {
                Ok(tag) => next.etag = tag,
                Err(err)
                    if postberg_iceberg::find_error::<postberg_iceberg::DurabilityFailure>(
                        &err,
                    )
                    .is_some() =>
                {
                    return Err(from_exn(err));
                }
                Err(err) => {
                    let Some(fresh) = self.retry_transient(|| View::read(&*self.store))? else {
                        return Err(from_exn(err));
                    };
                    ensure!(
                        fresh.root.writer_epoch == old.root.writer_epoch
                            && fresh.root.writer_instance_id == old.root.writer_instance_id
                            && fresh.root.slot_incarnation_sha256
                                == old.root.slot_incarnation_sha256,
                        EngineError::new("writer fenced")
                    );
                    ensure!(
                        fresh.root.checkpoint_version >= old.root.checkpoint_version
                            && fresh.root.checkpointed_lsn >= old.root.checkpointed_lsn
                            && fresh.root.idle_covered_through_lsn
                                >= old.root.idle_covered_through_lsn,
                        EngineError::new("checkpoint regressed")
                    );
                    if next.root.gc_epoch != old.root.gc_epoch
                        && next.root.gc_acquisition.is_some()
                        && fresh.root.gc_acquisition == next.root.gc_acquisition
                        && fresh.root.gc_epoch == next.root.gc_epoch
                    {
                        // Preserve the exact sweep-start root even when a
                        // later transition has already retired its leases.
                        *self.view.lock().unwrap() = fresh;
                        return Ok(next.root);
                    }
                    if fresh.root.transition_digest != next.root.transition_digest
                        || fresh.root.transition_id != next.root.transition_id
                    {
                        // Each operation checks both its idempotency key and
                        // its predecessor again against the superseding view.
                        old = fresh;
                        continue;
                    }
                    next = fresh;
                }
            }
            let root = next.root.clone();
            *self.view.lock().unwrap() = next;
            return Ok(root);
        }
        bail!(EngineError::new("checkpoint CAS unresolved"))
    }
    pub fn register(&self, binding: Binding) -> Result<()> {
        ensure!(
            binding.target_ref == "main",
            EngineError::new("only main is supported")
        );
        if let Some(t) = self.table(&binding.key()) {
            ensure!(
                t.binding == binding
                    && t.participates()
                    && !matches!(t.generation, Some(Generation::Frozen { .. })),
                EngineError::new("replication binding changed or frozen")
            );
            return Ok(());
        }
        self.change(move |v, _| {
            // A new binding must never inherit a cut it did not participate in.
            ensure!(
                (v.root.checkpointed_lsn == 0
                    && !v
                        .tables
                        .values()
                        .any(|t| t.binding.source_relation_incarnation.table_oid
                            == binding.source_relation_incarnation.table_oid
                            && t.generation.is_some()))
                    || v.tables.contains_key(&binding.key()),
                EngineError::new("cannot extend checkpoint membership after bootstrap")
            );
            let t = v
                .tables
                .entry(binding.key())
                .or_insert_with(|| TableCheckpoint::empty(binding.clone()));
            ensure!(t.binding == binding, EngineError::new("binding collision"));
            Ok(())
        })?;
        Ok(())
    }
    /// Linearization barrier for the retention owner. The returned root
    /// pins the exact immutable manifests present at sweep start.
    pub fn advance_gc_epoch(&self) -> Result<CheckpointRoot> {
        self.epoch(false)
    }
    fn epoch(&self, sweep: bool) -> Result<CheckpointRoot> {
        let expected = self.root().gc_epoch;
        let token = uuid();
        self.change(move |v, _| {
            if v.root.gc_acquisition.as_ref() == Some(&token) {
                return Ok(());
            }
            ensure!(
                v.root.sweeping.is_none(),
                EngineError::new("another GC is active")
            );
            if sweep {
                v.root.sweeping = Some(token.clone());
            }
            v.root.gc_acquisition = Some(token.clone());
            ensure!(
                v.root.gc_epoch == expected,
                EngineError::new("GC epoch changed")
            );
            v.root.gc_epoch = expected
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("GC epoch exhausted"))?;
            Ok(())
        })
    }
    pub fn lease(&self, binding: &Binding, prefix: String) -> Result<String> {
        self.staging(binding, prefix, None, None, true)
    }
    pub(crate) fn staging(
        &self,
        binding: &Binding,
        prefix: String,
        input_snapshot: Option<u64>,
        policy: Option<Retention>,
        exclusive_local: bool,
    ) -> Result<String> {
        let _prune = self.prune_guard.read().unwrap();
        let staged_at_ms = now_ms()?;
        let protection_deadline_ms = match policy {
            Some(
                policy @ Retention::Catalog {
                    stage_to_outcome_ms,
                    ..
                },
            ) => {
                policy
                    .acquire(&Value::Null, 0, staged_at_ms)
                    .map_err(from_exn)?;
                staged_at_ms
                    .checked_add(stage_to_outcome_ms)
                    .ok_or_raise(|| EngineError::new("deadline overflow"))?
            }
            Some(Retention::Postberg { .. }) => u64::MAX,
            None => {
                ensure!(
                    exclusive_local,
                    EngineError::new("unproven remote retention ownership for managed staging")
                );
                u64::MAX
            }
        };
        let id = uuid();
        let token = id.clone();
        // Immutable proof in the protected checkpoint store, retained even
        // after the lease retires. A UUID in a table listing proves nothing.
        immutable(
            &*self.store,
            &self.allocation_path(&token),
            binding.table_uuid.as_bytes().to_vec(),
        )?;
        let binding = binding.clone();
        self.change(move |v, _| {
            ensure!(
                v.tables
                    .get(&binding.key())
                    .is_some_and(|t| t.binding == binding),
                EngineError::new("unknown binding")
            );
            if let Some(id) = input_snapshot {
                v.check_pin(&binding, id)?;
            }
            v.leases.entry(token.clone()).or_insert_with(|| Lease {
                staged_at_ms,
                protection_deadline_ms,
                expiring: vec![],
                binding: binding.clone(),
                gc_epoch: v.root.gc_epoch,
                input_snapshot,
                reader: None,
                retired: None,
                data_prefix: format!("{prefix}/data/postberg/{token}-"),
                metadata_prefix: format!("{prefix}/metadata/postberg/{token}-"),
                pending: None,
            });
            Ok(())
        })?;
        Ok(id)
    }
    fn allocation_path(&self, token: &str) -> String {
        format!("{}/allocations/{token}", self.store.root())
    }
    pub(crate) fn abandon(&self, lease: String) -> Result<()> {
        self.change(move |v, _| {
            ensure!(
                !v.intents.contains_key(&lease),
                EngineError::new("cannot release a prepared intent")
            );
            v.retire(&lease);
            Ok(())
        })?;
        Ok(())
    }
    pub fn cancellation_through(&self) -> u64 {
        self.view
            .lock()
            .unwrap()
            .tables
            .values()
            .map(|t| t.cancellation_through)
            .max()
            .unwrap_or(0)
    }
    pub fn checkpoint_only(
        &self,
        lsn: u64,
        participants: BTreeMap<String, u64>,
    ) -> Result<CheckpointRoot> {
        self.checkpoint_certified(lsn, participants, vec![])
    }
    // A table may install repeatedly while another table pins the
    // global cut. Link only unresolved generations. The covering CAS
    // retains the entire chain and the next group starts a new one.
    fn append_proofs(
        &self,
        table: &TableCheckpoint,
        proofs: &[&CancellationCertificate],
    ) -> Result<Hash> {
        let previous = if table.cancellation_through > 0 {
            Some(
                table
                    .cancellation_manifest
                    .ok_or_raise(|| EngineError::new("missing outstanding proofs"))?,
            )
        } else {
            None
        };
        save(
            &*self.store,
            "cancellations",
            &ProofPage { previous, proofs },
        )
    }
    pub fn checkpoint_certified(
        &self,
        lsn: u64,
        participants: BTreeMap<String, u64>,
        certs: Vec<CancellationCertificate>,
    ) -> Result<CheckpointRoot> {
        let _prune = self.prune_guard.read().unwrap();
        let mut grouped = BTreeMap::<_, Vec<_>>::new();
        for cert in &certs {
            grouped
                .entry(cert.table_binding_id.clone())
                .or_default()
                .push(cert);
        }
        let mut manifests = BTreeMap::new();
        for (key, group) in grouped {
            let t = self
                .table(&key)
                .ok_or_raise(|| EngineError::new("missing cancellation participant"))?;
            // The caller submits only outstanding intervals. Never silently
            // discard part of a proof on the basis of an advanced floor.
            ensure!(
                group.iter().all(|cert| cert.min_lsn > t.covered_through_lsn
                    && cert.valid_range()
                    && cert.max_lsn <= lsn
                    && cert.generation == (t.schema_generation, t.reset_generation)),
                EngineError::new("invalid cancellation generation or coverage")
            );
            let hash = self.append_proofs(&t, &group)?;
            manifests.insert(key, (t, hash));
        }
        self.change(move |v, retry| {
            // A lost response can be followed by an unrelated root change.
            // A proof-free cut has no manifest identity. Accept coverage
            // only on fenced readback, never for a stale initial request.
            if (!manifests.is_empty() || (retry && certs.is_empty()))
                && !participants.is_empty()
                && v.root.checkpointed_lsn >= lsn
                && participants.len() == v.tables.values().filter(|t| t.participates()).count()
                && manifests.iter().all(|(key, (prior, hash))| {
                    v.tables.get(key).is_some_and(|t| {
                        t.cancellation_manifest == Some(*hash)
                            && participants.get(key) == Some(&prior.last_published_batch_id)
                    })
                })
                && v.tables
                    .iter()
                    .filter(|(_, t)| t.participates())
                    .all(|(key, t)| {
                        // A later table installation can advance a participant
                        // after the proof CAS. No participant may have regressed.
                        participants
                            .get(key)
                            .is_some_and(|&id| id <= t.last_published_batch_id)
                            && v.root.coverage(t) >= lsn
                    })
            {
                return Ok(());
            }
            ensure!(
                v.intents.is_empty()
                    && lsn >= v.root.checkpointed_lsn
                    && participants.len() == v.tables.values().filter(|t| t.participates()).count()
                    && !participants.is_empty(),
                EngineError::new("invalid checkpoint frontier or participant set")
            );
            for (key, t) in &mut v.tables {
                if !t.participates() {
                    continue;
                }
                if t.partial_coverage.as_ref().is_some_and(|p| !p.complete)
                    || matches!(
                        t.generation,
                        Some(
                            Generation::Serving { .. }
                                | Generation::Building { .. }
                                | Generation::Draining { .. }
                                | Generation::CatchingUp { .. }
                        )
                    )
                {
                    ensure!(
                        lsn <= t.required_lsn(),
                        EngineError::new("feedback exceeds pinned generation")
                    );
                }
                ensure!(
                    lsn >= t.cancellation_through,
                    EngineError::new("checkpoint would split a cancellation group")
                );
                if let Some((prior, hash)) = manifests.get(key) {
                    ensure!(
                        prior == &v.root.effective_table(t),
                        EngineError::new("cancellation predecessor changed")
                    );
                    t.cancellation_manifest = Some(*hash);
                }
                t.cancellation_through = 0;
                ensure!(
                    participants.get(key) == Some(&t.last_published_batch_id),
                    EngineError::new("checkpoint predecessor changed")
                );
            }
            // The complete participant set was checked above. Publish its
            // common floor atomically with proof links and the global cut.
            v.root.idle_covered_through_lsn = lsn;
            v.root.checkpointed_lsn = lsn;
            Ok(())
        })
    }
    fn intent_path(&self, id: &str) -> String {
        format!("{}/intents/{id}.json", self.store.root())
    }

    pub fn prepare(&self, batch: Proposal, next: &State, body: Value) -> Result<Prepared> {
        self.prepare_with(batch, next, || Ok(body))
    }

    pub(crate) fn prepare_with(
        &self,
        batch: Proposal,
        next: &State,
        stage: impl FnOnce() -> Result<Value>,
    ) -> Result<Prepared> {
        self.prepare_inner(batch, next, stage, None)
    }
    pub(crate) fn prepare_with_coverage_fn(
        &self,
        batch: Proposal,
        next: &State,
        stage: impl FnOnce() -> Result<Value>,
        coverage: Option<PartialCoverage>,
    ) -> Result<Prepared> {
        self.prepare_inner(batch, next, stage, coverage)
    }
    /// Include the durable prefix in the same hashed successor as its rows.
    pub fn prepare_with_coverage(
        &self,
        batch: Proposal,
        next: &State,
        body: Value,
        coverage: PartialCoverage,
    ) -> Result<Prepared> {
        self.prepare_inner(batch, next, || Ok(body), Some(coverage))
    }
    fn prepare_inner(
        &self,
        batch: Proposal,
        next: &State,
        stage: impl FnOnce() -> Result<Value>,
        coverage: Option<PartialCoverage>,
    ) -> Result<Prepared> {
        let _prune = self.prune_guard.read().unwrap();
        let mut t = self
            .table(&batch.key)
            .ok_or_raise(|| EngineError::new("unregistered table"))?;
        ensure!(
            t.last_snapshot_id == batch.parent
                && t.last_published_batch_id == batch.predecessor
                && batch.successor > batch.predecessor,
            EngineError::new("stale publication predecessor")
        );
        ensure!(t.permits(next.lsn), EngineError::new("generation fenced"));
        let generation = t.generation.clone();
        let partial = t.partial_coverage.clone();
        ensure!(
            partial
                .as_ref()
                .is_none_or(|p| next.lsn >= p.committed_cut_lsn),
            EngineError::new("publication before durable cut")
        );
        let root = self.root();
        let start = t.covered_through_lsn;
        ensure!(
            next.lsn >= t.last_data_lsn,
            EngineError::new("publication regression")
        );
        t.last_snapshot_id = next.id;
        t.last_published_batch_id = batch.successor;
        t.last_data_lsn = next.lsn;
        t.covered_through_lsn = start.max(next.lsn);
        let predecessor_generation = (t.schema_generation, t.reset_generation);
        t.schema_generation = next.epoch;
        t.reset_generation = next.reset_generation;
        if let Some(p) = coverage {
            p.validate_successor(&t)?;
            ensure!(
                p.committed_cut_lsn == next.lsn,
                EngineError::new("coverage must match publication")
            );
            t.partial_coverage = Some(p);
        } else if let Some(p) = &mut t.partial_coverage {
            if p.complete {
                p.committed_cut_lsn = t.covered_through_lsn;
                p.reset_generation = t.reset_generation;
            } else {
                ensure!(
                    p.reset_generation == t.reset_generation,
                    EngineError::new("reset requires new prefix")
                );
            }
        }
        if !batch.cancellations.is_empty() {
            ensure!(
                batch
                    .cancellations
                    .iter()
                    .all(|c| c.table_binding_id == batch.key
                        && c.min_lsn > root.checkpointed_lsn
                        && c.max_lsn <= next.lsn
                        && c.valid_range()
                        && (c.generation == (next.epoch, next.reset_generation)
                            // A pre-TRUNCATE or pre-DDL drain may still be pinned by
                            // another table. Bind its original proof to the
                            // immediate predecessor, never relabel it.
                            || (c.generation == predecessor_generation
                                && (predecessor_generation.1.checked_add(1)
                                    == Some(next.reset_generation)
                                    || (next.epoch > predecessor_generation.0
                                        && predecessor_generation.1 == next.reset_generation))
                                && c.min_lsn > start
                                && c.max_lsn < next.lsn))),
                EngineError::new("invalid cancellation boundary")
            );
            t.cancellation_manifest =
                Some(self.append_proofs(&t, &batch.cancellations.iter().collect::<Vec<_>>())?);
            t.cancellation_through = t.cancellation_through.max(next.lsn);
        }
        // Appending a segment does not change the ID namespace.
        // Only fenced reconciliation switches dictionary generation.
        let base = t.dictionary.is_none() || batch.successor % 32 == 1 || t.recovery.is_none();
        t.external_anchor = None;
        let mut staged = vec![];
        let mut files = BTreeMap::new();
        for (&id, f) in &next.files {
            if base || f.snapshot == next.id {
                files.insert(f.path.clone(), (id, f.lsn));
            }
            if f.snapshot == next.id {
                staged.push(f.path.clone());
            }
            if let Some(d) = &f.delete
                && d.snapshot == next.id
            {
                staged.push(d.path.clone());
            }
        }
        staged.extend(
            next.additional_positions
                .values()
                .flatten()
                .filter(|d| d.snapshot == next.id)
                .map(|d| d.path.clone()),
        );
        t.live_set = Some(live_set(next)?);
        let dict = Dictionary {
            pk_codec_version: postberg_index::PK_CODEC_VERSION,
            binding: Some((t.binding.table_uuid.clone(), t.dict_generation)),
            ranges: next
                .stats
                .iter()
                .filter(|(id, st)| {
                    base || next.files[id].snapshot == next.id
                        || st.tier == postberg_iceberg::Tier::L1
                })
                .map(|(id, st)| {
                    (
                        *id,
                        (st.tier, hex::encode(&st.min_pk), hex::encode(&st.max_pk)),
                    )
                })
                .collect(),
            previous: if base { None } else { t.dictionary },
            files,
            high_water: next.next_file,
        };
        // The dictionary and manifests depend on the same immutable
        // successor. Join both durable writes before registering PREPARED.
        let mut body = std::thread::scope(|scope| -> Result<Value> {
            let dictionary = scope.spawn(|| save_sized(&*self.store, "dict", &dict));
            let request = stage();
            let (hash, len) = dictionary
                .join()
                .map_err(|_| exn::Exn::new(EngineError::new("dictionary writer failed")))??;
            t.dictionary = Some(hash);
            let prior = if base {
                0
            } else {
                t.recovery
                    .map_or(object_limit("dict"), |r| r.dictionary_page)
            };
            t.recovery = Some(TableRecovery {
                resident: crate::Coordinator::resident_bytes(next),
                dictionary_page: prior.max(len),
            });
            request
        })?;
        ensure!(
            body["requirements"][0]["uuid"] == t.binding.table_uuid,
            EngineError::new("catalog identity changed")
        );

        let snap = body["updates"]
            .as_array_mut()
            .ok_or_raise(|| EngineError::new("missing updates"))?
            .iter_mut()
            .find(|u| u["action"] == "add-snapshot")
            .ok_or_raise(|| EngineError::new("missing snapshot"))?
            .get_mut("snapshot")
            .ok_or_raise(|| EngineError::new("missing snapshot"))?;
        let list = snap["manifest-list"]
            .as_str()
            .ok_or_raise(|| EngineError::new("missing manifest list"))?;
        staged.push(list.into());
        if let Some(paths) = snap["summary"]
            .as_object_mut()
            .ok_or_raise(|| EngineError::new("missing summary"))?
            .remove("postberg.staged-manifests")
        {
            staged.extend(
                serde_json::from_str::<Vec<String>>(
                    paths
                        .as_str()
                        .ok_or_raise(|| EngineError::new("invalid staged paths"))?,
                )
                .map_err(failure)?,
            );
        }
        if let Some(path) = snap["summary"]["postberg.state"].as_str() {
            staged.push(path.into());
        }
        staged.sort();
        staged.dedup();
        let hash = digest(
            &serde_json::to_vec(&(
                &batch,
                &t,
                &root.slot_incarnation_sha256,
                root.writer_epoch,
                &root.writer_instance_id,
                &staged,
                &snap,
            ))
            .map_err(failure)?,
        );
        t.successor_transition_digest = hash;
        snap["summary"]["postberg.intent_id"] = Value::String(batch.lease.clone());
        snap["summary"]["postberg.intent_digest"] = Value::String(hex::encode(hash));
        let expiring = body["updates"]
            .as_array()
            .ok_or_raise(|| EngineError::new("missing updates"))?
            .iter()
            .filter(|u| u["action"] == "remove-snapshots")
            .map(|u| serde_json::from_value::<Vec<u64>>(u["snapshot-ids"].clone()).map_err(failure))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let lease = self
            .view
            .lock()
            .unwrap()
            .leases
            .get(&batch.lease)
            .ok_or_raise(|| EngineError::new("lost staging lease"))?
            .clone();
        let p = Prepared {
            staged_at_ms: lease.staged_at_ms,
            protection_deadline_ms: lease.protection_deadline_ms,
            _decoded: Default::default(),
            intent_id: batch.lease,
            writer_instance_id: root.writer_instance_id,
            writer_epoch: root.writer_epoch,
            source_lineage: root.slot_incarnation_sha256,
            expected_parent_snapshot_id: (batch.parent != 0)
                .then(|| i64::try_from(batch.parent).map_err(failure))
                .transpose()?,
            proposed_snapshot_id: next.id,
            predecessor_batch_id: batch.predecessor,
            successor_batch_id: batch.successor,
            exact_replayable_commit_request: body,
            successor_transition_digest: hash,
            successor: t,
            table_coverage_interval: (start, start.max(next.lsn)),
            covered_commit_seqs: batch.commits,
            cancellation_certs: batch.cancellations,
            staged_object_uris: staged,
        };
        let id = p.intent_id.clone();
        let objects = p.staged_object_uris.clone();
        let bytes = serde_json::to_vec(&p).map_err(failure)?;
        ensure!(
            bytes.len() <= object_limit("prepared"),
            EngineError::new("oversized prepared intent")
        );
        let pending = (
            p.successor
                .recovery
                .ok_or_raise(|| EngineError::new("missing recovery estimate"))?,
            bytes.len(),
        );
        let sha = immutable(&*self.store, &self.intent_path(&id), bytes)?;
        self.change(move |v, _| {
            let lease = v
                .leases
                .get(&id)
                .ok_or_raise(|| EngineError::new("lost staging lease"))?;
            ensure!(
                objects.iter().all(|uri| uri.starts_with(&lease.data_prefix)
                    || uri.starts_with(&lease.metadata_prefix)),
                EngineError::new("object outside staging lease")
            );
            ensure!(
                lease.reader.is_none()
                    && lease.retired.is_none()
                    && lease.binding.key() == batch.key
                    && lease.gc_epoch <= v.root.gc_epoch,
                EngineError::new("invalid staging lease")
            );
            ensure!(
                v.tables
                    .get(&batch.key)
                    .is_some_and(|t| t.last_published_batch_id == batch.predecessor
                        && t.last_snapshot_id == batch.parent
                        && t.generation == generation
                        && t.partial_coverage == partial),
                EngineError::new("prepared predecessor mismatch")
            );
            ensure!(
                !v.intents
                    .keys()
                    .any(|k| k != &id && v.leases[k].binding == lease.binding),
                EngineError::new("another intent is pending")
            );
            ensure!(
                v.intents.insert(id.clone(), sha).is_none_or(|h| h == sha),
                EngineError::new("intent changed")
            );
            ensure!(
                !v.leases
                    .values()
                    .any(|l| l.binding.table_uuid == lease.binding.table_uuid
                        && l.retired.is_none()
                        && l.reader
                            .or(l.input_snapshot)
                            .is_some_and(|n| expiring.contains(&n))),
                EngineError::new("snapshot pinned during expiration selection")
            );
            let lease = v.leases.get_mut(&id).unwrap();
            lease.expiring.clone_from(&expiring);
            lease.pending = Some(pending);
            Ok(())
        })?;
        Ok(p)
    }
    /// Replace a conclusively rejected request without releasing its
    /// uploaded data or resetting the earliest staging time.
    pub(crate) fn retry_allocation(&self, p: &Prepared, meta: &Value) -> Result<String> {
        let _prune = self.prune_guard.read().unwrap();
        ensure!(
            p.allocation_lost(meta),
            EngineError::new("allocation conflict unproven")
        );
        let old = p.intent_id.clone();
        let hash = digest(&serde_json::to_vec(p).map_err(failure)?);
        let id = uuid();
        let token = id.clone();
        immutable(
            &*self.store,
            &self.allocation_path(&token),
            p.successor.binding.table_uuid.as_bytes().to_vec(),
        )?;
        self.change(move |v, retry| {
            if retry && v.leases.contains_key(&token) {
                return Ok(());
            }
            ensure!(
                v.intents.remove(&old) == Some(hash),
                EngineError::new("lost rejected intent")
            );
            let mut lease = v
                .leases
                .get(&old)
                .ok_or_raise(|| EngineError::new("missing rejected lease"))?
                .clone();
            lease.metadata_prefix = format!(
                "{}{token}-",
                lease
                    .metadata_prefix
                    .strip_suffix(&format!("{old}-"))
                    .ok_or_raise(|| EngineError::new("invalid metadata prefix"))?
            );
            lease.pending = None;
            lease.expiring.clear();
            v.retire(&old);
            v.leases.insert(token.clone(), lease);
            Ok(())
        })?;
        Ok(id)
    }
    pub fn lease_pinned(&self, id: &str) -> bool {
        self.view
            .lock()
            .unwrap()
            .leases
            .get(id)
            .is_some_and(|l| l.retired.is_none())
    }
    pub fn pending(&self, binding: &Binding) -> Result<Option<Prepared>> {
        let v = self.view.lock().unwrap();
        for (id, sha) in &v.intents {
            let lease = v
                .leases
                .get(id)
                .ok_or_raise(|| EngineError::new("intent without lease"))?;
            if &lease.binding == binding && !id.starts_with("promotion-") {
                let mut decoded = Credits::default();
                let mut p: Prepared = checked(
                    &*self.store,
                    &self.intent_path(id),
                    "prepared",
                    sha,
                    &mut decoded,
                )?;
                p._decoded = Arc::new(decoded);
                ensure!(
                    p.intent_id == *id
                        && p.successor.binding == *binding
                        && p.source_lineage == v.root.slot_incarnation_sha256,
                    EngineError::new("intent binding changed")
                );
                return Ok(Some(p));
            }
        }
        Ok(None)
    }
    pub fn finish(&self, p: &Prepared, outcome: Outcome) -> Result<()> {
        ensure!(
            outcome != Outcome::Unknown,
            EngineError::new("UNKNOWN catalog outcome, keeping intent pinned")
        );
        let p = p.clone();
        let sha = digest(&serde_json::to_vec(&p).map_err(failure)?);
        self.change(move |v, _| {
            let t = v
                .tables
                .get_mut(&p.successor.binding.key())
                .ok_or_raise(|| EngineError::new("missing table"))?;
            ensure!(
                t.binding == p.successor.binding,
                EngineError::new("binding changed")
            );
            if outcome == Outcome::Committed
                && t.last_published_batch_id == p.successor_batch_id
                && t.successor_transition_digest == p.successor_transition_digest
            {
                return Ok(());
            }
            ensure!(
                t.last_published_batch_id == p.predecessor_batch_id
                    && (t.last_snapshot_id != 0).then_some(t.last_snapshot_id as i64)
                        == p.expected_parent_snapshot_id,
                EngineError::new("predecessor mismatch")
            );
            if outcome == Outcome::Rejected && !v.intents.contains_key(&p.intent_id) {
                return Ok(());
            }
            ensure!(
                v.intents.remove(&p.intent_id) == Some(sha),
                EngineError::new("missing or changed intent")
            );
            let coverage = t.covered_through_lsn;
            v.retire(&p.intent_id);
            if outcome == Outcome::Committed {
                let t = v.tables.get_mut(&p.successor.binding.key()).unwrap();
                *t = p.successor.clone();
                t.covered_through_lsn = t.covered_through_lsn.max(coverage);
            }
            Ok(())
        })?;
        Ok(())
    }
    pub(crate) fn dict_load_bytes(t: &TableCheckpoint) -> usize {
        let resident = t
            .recovery
            .map_or(postberg_iceberg::DESCRIPTOR_LIMIT, |r| r.resident);
        if t.dictionary.is_none() {
            return postberg_iceberg::DESCRIPTOR_LIMIT + resident;
        }
        let limit = t
            .recovery
            .map_or(object_limit("dict"), |r| r.dictionary_page)
            .min(object_limit("dict"));
        postberg_iceberg::DESCRIPTOR_LIMIT + resident + 2 * limit + 1 + decoded_bytes("dict", limit)
    }
    pub fn restore_dictionary(&self, t: &TableCheckpoint, s: &mut State) -> Result<()> {
        self.restore_dictionary_prepaid(t, s, None)
    }
    pub(crate) fn restore_dictionary_prepaid(
        &self,
        t: &TableCheckpoint,
        s: &mut State,
        prepaid: Option<usize>,
    ) -> Result<()> {
        ensure!(
            s.id == t.last_snapshot_id
                && s.lsn == t.last_data_lsn
                && s.epoch == t.schema_generation
                && s.reset_generation == t.reset_generation,
            EngineError::new("unproven catalog head")
        );
        ensure!(
            t.live_set == Some(live_set(s)?),
            EngineError::new("incomplete protected live set")
        );
        let paths_bytes: usize = s.files.values().map(|f| f.path.len() + 512).sum();
        let (_paths, mut remaining_prepaid) = if let Some(budget) = prepaid {
            let rem = budget.checked_sub(paths_bytes).ok_or_raise(|| {
                EngineError::new("dictionary path map exceeds admitted reconciliation budget")
            })?;
            (Credits::default(), Some(rem))
        } else {
            (Credits::reserve(paths_bytes)?, None)
        };
        let limit = t
            .recovery
            .map_or(object_limit("dict"), |r| r.dictionary_page);
        let load_page = |hash: Hash,
                         rem_opt: Option<usize>|
         -> Result<(Dictionary, usize, Credits)> {
            let key = path(&*self.store, "dict", &hash);
            if let Some(rem) = rem_opt {
                ensure!(
                    limit <= object_limit("dict"),
                    EngineError::new("oversized dict checkpoint")
                );
                let wire_need = 2 * limit + 1;
                ensure!(
                    wire_need <= rem,
                    EngineError::new("dictionary wire read exceeds admitted reconciliation budget")
                );
                let bytes = self.store.get_bounded(&key, limit).map_err(from_exn)?;
                ensure!(
                    digest(&bytes) == hash,
                    EngineError::new(format!("corrupt checkpoint object {key}"))
                );
                let dec_need = decoded_bytes("dict", bytes.len());
                ensure!(
                    wire_need.saturating_add(dec_need) <= rem,
                    EngineError::new("dictionary decode exceeds admitted reconciliation budget")
                );
                Ok((
                    serde_json::from_slice(&bytes).map_err(failure)?,
                    bytes.len(),
                    Credits::default(),
                ))
            } else {
                let mut page = Credits::default();
                let (dict, len) =
                    checked_sized(&*self.store, &key, "dict", &hash, &mut page, limit)?;
                Ok((dict, len, page))
            }
        };

        // Pass 1: resolve live path -> (id, lsn) while dropping historical PK
        // ranges page-by-page so retired ranges never accumulate across chains.
        let mut h = t.dictionary;
        let mut largest_page = 0;
        let mut files: BTreeMap<_, _> = s.files.values().map(|f| (f.path.clone(), None)).collect();
        let mut high = u32::MAX;
        let mut visited = Vec::new();
        let mut single_ranges = None;
        for depth in 0..32 {
            let Some(hash) = h else { break };
            let (d, len, page_guard) = load_page(hash, remaining_prepaid)?;
            ensure!(
                d.pk_codec_version == postberg_index::PK_CODEC_VERSION,
                EngineError::new("unsupported PK codec")
            );
            if let Some((uuid, generation)) = d.binding {
                ensure!(
                    uuid == t.binding.table_uuid && generation == t.dict_generation,
                    EngineError::new("dictionary binding mismatch")
                );
            }
            ensure!(
                d.high_water <= high,
                EngineError::new("dictionary high water regression")
            );
            high = d.high_water;
            largest_page = largest_page.max(len);
            if depth == 0 {
                s.next_file = d.high_water;
            }
            for (path, pair) in d.files {
                if let Some(entry) = files.get_mut(&path) {
                    ensure!(
                        entry.replace(pair).is_none(),
                        EngineError::new("duplicate live dictionary entry")
                    );
                }
            }
            visited.push(hash);
            h = d.previous;
            if depth == 0 && h.is_none() {
                single_ranges = Some((d.ranges, page_guard));
            }
        }
        ensure!(h.is_none(), EngineError::new("dictionary chain too long"));

        let mut live_ids = std::collections::BTreeSet::new();
        for pair in files.values() {
            let (id, _) = pair.ok_or_raise(|| EngineError::new("unknown physical file"))?;
            ensure!(
                id != 0 && id <= s.next_file && live_ids.insert(id),
                EngineError::new("file ID collision")
            );
        }

        // Pass 2: retain PK ranges exclusively for live file IDs and charge
        // their retained memory independently of temporary page decoding.
        let mut retained_ranges = Credits::default();
        let mut ranges: BTreeMap<u32, (postberg_iceberg::Tier, Vec<u8>, Vec<u8>)> = BTreeMap::new();
        let absorb_ranges =
            |page_ranges: BTreeMap<u32, (postberg_iceberg::Tier, String, String)>,
             ranges: &mut BTreeMap<u32, (postberg_iceberg::Tier, Vec<u8>, Vec<u8>)>,
             retained_ranges: &mut Credits,
             rem_opt: &mut Option<usize>|
             -> Result<()> {
                for (id, (tier, min_hex, max_hex)) in page_ranges {
                    if !live_ids.contains(&id) || ranges.contains_key(&id) {
                        continue;
                    }
                    let min = hex::decode(min_hex).map_err(failure)?;
                    let max = hex::decode(max_hex).map_err(failure)?;
                    let charge = min.len().saturating_add(max.len()).saturating_add(64);
                    if let Some(rem) = rem_opt.as_mut() {
                        *rem = rem.checked_sub(charge).ok_or_raise(|| {
                            EngineError::new("retained live ranges exceed admitted budget")
                        })?;
                    } else {
                        retained_ranges.grow(charge)?;
                    }
                    ranges.insert(id, (tier, min, max));
                }
                Ok(())
            };
        if let Some((page_ranges, _single_guard)) = single_ranges {
            absorb_ranges(
                page_ranges,
                &mut ranges,
                &mut retained_ranges,
                &mut remaining_prepaid,
            )?;
        } else if !live_ids.is_empty() {
            for hash in visited {
                if ranges.len() == live_ids.len() {
                    break;
                }
                let (d, _, _page_guard) = load_page(hash, remaining_prepaid)?;
                absorb_ranges(
                    d.ranges,
                    &mut ranges,
                    &mut retained_ranges,
                    &mut remaining_prepaid,
                )?;
            }
        }

        let mut stats = std::mem::take(&mut s.stats);
        for (raw, mut f) in std::mem::take(&mut s.files) {
            let (id, lsn) = files
                .remove(&f.path)
                .flatten()
                .ok_or_raise(|| EngineError::new("unknown physical file"))?;
            let mut st = stats.remove(&raw).unwrap_or_default();
            if let Some((tier, min, max)) = ranges.remove(&id) {
                st.tier = tier;
                st.min_pk = min;
                st.max_pk = max;
            }
            s.stats.insert(id, st);
            f.lsn = lsn;
            ensure!(
                id != 0 && id <= s.next_file && s.files.insert(id, f).is_none(),
                EngineError::new("file ID collision")
            );
        }
        let measured = TableRecovery {
            resident: crate::Coordinator::resident_bytes(s),
            dictionary_page: largest_page,
        };
        if let Some(estimate) = t.recovery {
            ensure!(
                estimate == measured,
                EngineError::new("table recovery estimate mismatch")
            );
        } else if s.id != 0 {
            self.recovered
                .lock()
                .unwrap()
                .insert(t.binding.key(), (s.id, measured));
        }
        Ok(())
    }
}
fn live_set(s: &State) -> Result<Hash> {
    let mut files: Vec<_> = s.files.values().collect();
    files.sort_unstable_by_key(|f| &f.path);
    let mut hash = Sha256::new();
    for f in files {
        if let Some(extra) = s.additional_positions.get(&f.path) {
            hash.update(serde_json::to_vec(extra).map_err(failure)?);
        }
        hash.update(
            serde_json::to_vec(&(
                &f.path,
                f.size,
                f.count,
                f.snapshot,
                f.sequence,
                f.file_sequence_number,
                f.first_row,
                &f.delete,
            ))
            .map_err(failure)?,
        );
    }
    Ok(hash.finalize().into())
}
fn legacy_codec() -> u32 {
    1
}
#[derive(Serialize, Deserialize)]
struct Dictionary {
    #[serde(default = "legacy_codec")]
    pk_codec_version: u32,
    #[serde(default)]
    binding: Option<(String, u64)>,
    #[serde(default)]
    ranges: BTreeMap<u32, (postberg_iceberg::Tier, String, String)>,
    previous: Option<Hash>,
    files: BTreeMap<String, (u32, u64)>,
    high_water: u32,
}
#[derive(Serialize, Clone)]
pub struct Proposal {
    pub key: String,
    pub lease: String,
    pub parent: u64,
    pub predecessor: u64,
    pub successor: u64,
    pub commits: Vec<u64>,
    pub cancellations: Vec<CancellationCertificate>,
}

#[derive(Serialize, Deserialize)]
struct Anchor {
    binding: Binding,
    snapshot: Hash,
    relation: Value,
    slot: String,
}
impl Checkpoint {
    /// Explicit operator trust contract, independent of retention ownership.
    pub fn trust_external_replacements(&self) {
        self.trusted
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn trusted(&self) -> bool {
        self.trusted.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn anchor_context(
        &self,
        t: &TableCheckpoint,
        snap: &Value,
    ) -> Result<Option<(Value, String)>> {
        let Some(hash) = t.external_anchor else {
            return Ok(None);
        };
        let anchor: Anchor = load(&*self.store, "anchor", &hash, &mut Credits::default())?;
        ensure!(
            anchor.binding == t.binding
                && anchor.snapshot == digest(&serde_json::to_vec(snap).map_err(failure)?),
            EngineError::new("external anchor mismatch")
        );
        Ok(Some((anchor.relation, anchor.slot)))
    }
    pub(crate) fn durable_own(&self, b: &Binding, snap: &Value) -> Result<Option<Prepared>> {
        let Some(id) = snap["summary"]["postberg.intent_id"].as_str() else {
            return Ok(None);
        };
        Uuid::parse_str(id).map_err(failure)?;
        let bytes = self
            .store
            .get_bounded(&self.intent_path(id), object_limit("prepared"))
            .map_err(from_exn)?;
        let p: Prepared = serde_json::from_slice(&bytes).map_err(failure)?;
        let proposed = p.exact_replayable_commit_request["updates"]
            .as_array()
            .and_then(|v| v.iter().find_map(|u| u.get("snapshot")))
            .ok_or_raise(|| EngineError::new("missing own proposal"))?;
        ensure!(
            p.intent_id == id
                && p.source_lineage == self.root().slot_incarnation_sha256
                && p.successor.binding == *b
                && postberg_iceberg::matches_proposal(snap, proposed)
                && snap["summary"]["postberg.intent_digest"]
                    == hex::encode(p.successor_transition_digest),
            EngineError::new("invalid own commit proof")
        );
        Ok(Some(p))
    }
    pub(crate) fn adopt_table_dir_budget(&self) -> usize {
        self.view
            .lock()
            .unwrap()
            .table_credits
            .bytes()
            .saturating_add(decoded_bytes("tables", 4096))
    }
    pub(crate) fn adopt_with_credits(
        &self,
        prior: &TableCheckpoint,
        state: &State,
        snap: &Value,
        mut donor: Option<&mut Credits>,
    ) -> Result<TableCheckpoint> {
        let mut t = prior.clone();
        t.dict_generation = t
            .dict_generation
            .checked_add(1)
            .ok_or_raise(|| EngineError::new("dictionary exhausted"))?;
        t.last_snapshot_id = state.id;
        t.live_set = Some(live_set(state)?);
        let dict = Dictionary {
            pk_codec_version: postberg_index::PK_CODEC_VERSION,
            previous: None,
            high_water: state.next_file,
            binding: Some((t.binding.table_uuid.clone(), t.dict_generation)),
            files: state
                .files
                .iter()
                .map(|(&id, f)| (f.path.clone(), (id, f.lsn)))
                .collect(),
            ranges: state
                .stats
                .iter()
                .map(|(&id, st)| {
                    (
                        id,
                        (st.tier, hex::encode(&st.min_pk), hex::encode(&st.max_pk)),
                    )
                })
                .collect(),
        };
        let _prune = self.prune_guard.read().unwrap();
        let (hash, len) = save_sized(&*self.store, "dict", &dict)?;
        t.dictionary = Some(hash);
        t.recovery = Some(TableRecovery {
            resident: crate::Coordinator::resident_bytes(state),
            dictionary_page: len,
        });
        t.external_anchor = Some(save(
            &*self.store,
            "anchor",
            &Anchor {
                binding: t.binding.clone(),
                snapshot: digest(&serde_json::to_vec(snap).map_err(failure)?),
                relation: state.relation.clone(),
                slot: state.slot.clone(),
            },
        )?);
        let expected = prior.clone();
        let next = t.clone();
        let source = self.source_bytes;
        let shared_donor = donor
            .as_deref_mut()
            .map(|d| Arc::new(Mutex::new(std::mem::take(d))));
        let res = self.change_with_donor(
            move |v, _| {
                let key = expected.binding.key();
                let current = v
                    .tables
                    .get(&key)
                    .ok_or_raise(|| EngineError::new("missing table"))?;
                if current == &next {
                    return Ok(());
                }
                ensure!(
                    current.participates()
                        && !matches!(current.generation, Some(Generation::Frozen { .. }))
                        && v.root.effective_table(current) == expected
                        && !v
                            .intents
                            .keys()
                            .any(|id| v.leases[id].binding == expected.binding),
                    EngineError::new("stale reconciliation predecessor")
                );
                v.tables.insert(key, next.clone());
                v.check_recovery(source)
            },
            shared_donor.clone(),
        );
        if let (Some(d), Some(arc)) = (donor, shared_donor) {
            *d = std::mem::take(&mut *arc.lock().unwrap());
        }
        res?;
        Ok(t)
    }
}

impl View {
    pub(crate) fn busy(&self, key: &str) -> bool {
        self.intents
            .keys()
            .any(|id| self.leases[id].binding.key() == key)
    }
    pub(crate) fn generation_leased(&self, key: &str) -> bool {
        self.leases.iter().any(|(id, l)| {
            l.binding.key() == key && l.retired.is_none() && !id.starts_with("generation-")
        })
    }
    fn pin_generations(&mut self) -> Result<()> {
        for (key, t) in &self.tables {
            if t.generation.is_none() {
                continue;
            }
            let id = format!("generation-{key}");
            let snapshot = (t.last_snapshot_id != 0).then_some(t.last_snapshot_id);
            if self
                .leases
                .get(&id)
                .is_some_and(|l| l.input_snapshot == snapshot)
            {
                continue;
            }
            if let Some(s) = snapshot {
                self.check_pin(&t.binding, s)?;
            }
            self.leases.insert(
                id.clone(),
                Lease {
                    staged_at_ms: 0,
                    protection_deadline_ms: u64::MAX,
                    expiring: vec![],
                    gc_epoch: self.root.gc_epoch,
                    binding: t.binding.clone(),
                    input_snapshot: snapshot,
                    reader: None,
                    retired: None,
                    data_prefix: format!("pin/{id}"),
                    metadata_prefix: format!("pin/{id}"),
                    pending: None,
                },
            );
        }
        Ok(())
    }
}

impl Checkpoint {
    /// Keep the ordinary PREPARED envelope for immutable-object verification and
    /// sweep traversal. Promotion IDs never enter the Iceberg POST replay path.
    pub(crate) fn persist_promotion(
        &self,
        a: TableCheckpoint,
        b: TableCheckpoint,
        p: Promotion,
    ) -> Result<String> {
        let _prune = self.prune_guard.read().unwrap();
        let id = format!("promotion-{}", uuid());
        let root = self.root();
        let body = serde_json::json!({"PROMOTION_PREPARED":p});
        let prepared = Prepared {
            _decoded: Default::default(),
            staged_at_ms: 0,
            protection_deadline_ms: u64::MAX,
            intent_id: id.clone(),
            writer_instance_id: root.writer_instance_id,
            writer_epoch: root.writer_epoch,
            source_lineage: root.slot_incarnation_sha256,
            expected_parent_snapshot_id: Some(a.last_snapshot_id.try_into().map_err(failure)?),
            proposed_snapshot_id: b.last_snapshot_id,
            predecessor_batch_id: a.last_published_batch_id,
            successor_batch_id: b.last_published_batch_id,
            successor_transition_digest: digest(&serde_json::to_vec(&body).map_err(failure)?),
            exact_replayable_commit_request: body,
            successor: b.clone(),
            table_coverage_interval: (p.k, p.k),
            covered_commit_seqs: vec![],
            cancellation_certs: vec![],
            staged_object_uris: vec![],
        };
        let bytes = serde_json::to_vec(&prepared).map_err(failure)?;
        ensure!(
            bytes.len() <= object_limit("prepared"),
            EngineError::new("promotion too large")
        );
        let sha = immutable(&*self.store, &self.intent_path(&id), bytes)?;
        let token = id.clone();
        self.change(move |v, retry| {
            if retry && v.intents.get(&token) == Some(&sha) {
                return Ok(());
            }
            for t in [&a, &b] {
                let key = t.binding.key();
                ensure!(
                    !v.busy(&key)
                        && v.tables
                            .get(&key)
                            .map(|current| v.root.effective_table(current))
                            .as_ref()
                            == Some(t),
                    EngineError::new("promotion predecessor changed")
                );
                v.tables.get_mut(&key).unwrap().generation = Some(Generation::Frozen {
                    intent: token.clone(),
                    k: p.k,
                    primary: t == &a,
                });
            }
            let lease = v
                .leases
                .get(&format!("generation-{}", b.binding.key()))
                .ok_or_raise(|| EngineError::new("missing shadow lease"))?
                .clone();
            v.leases.insert(token.clone(), lease);
            v.intents.insert(token.clone(), sha);
            Ok(())
        })?;
        Ok(id)
    }
    pub fn load_promotion(&self, id: &str) -> Result<(Promotion, Hash)> {
        ensure!(
            id.starts_with("promotion-"),
            EngineError::new("not a promotion")
        );
        let (sha, lineage) = {
            let v = self.view.lock().unwrap();
            (
                *v.intents
                    .get(id)
                    .ok_or_raise(|| EngineError::new("missing promotion"))?,
                v.root.slot_incarnation_sha256,
            )
        };
        let intent: Prepared = checked(
            &*self.store,
            &self.intent_path(id),
            "prepared",
            &sha,
            &mut Credits::default(),
        )?;
        ensure!(
            intent.intent_id == id && intent.source_lineage == lineage,
            EngineError::new("invalid promotion")
        );
        Ok((
            serde_json::from_value(
                intent.exact_replayable_commit_request["PROMOTION_PREPARED"].clone(),
            )
            .map_err(failure)?,
            sha,
        ))
    }
    pub(crate) fn activate_guarded(
        &self,
        target: &dyn ActivationTarget,
        p: &Promotion,
    ) -> Result<Activation> {
        let open = self.admission.read().unwrap();
        ensure!(*open, EngineError::new("publisher drained"));
        let result = target.activate(p);
        if !matches!(result, Ok(Activation::Activated)) {
            self.uncertain
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;
    use postberg_iceberg::ETag;
    use postberg_iceberg::MemoryStore;
    use serde_json::json;

    use super::*;

    // 1: lose a successful response before an unrelated CAS. 2/3: competing
    // CAS on an unrelated / same predecessor before our PUT is admitted.
    #[derive(Default)]
    struct FaultStore {
        inner: MemoryStore,
        fault: AtomicU8,
    }
    impl Store for FaultStore {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn get(&self, path: &str) -> postberg_iceberg::Result<Bytes> {
            self.inner.get(path)
        }
        fn get_with_etag(
            &self,
            path: &str,
            limit: usize,
        ) -> postberg_iceberg::Result<Option<(Bytes, ETag)>> {
            if self.fault.load(Ordering::SeqCst) == 8 {
                return Err(exn::Exn::new(postberg_iceberg::DurabilityFailure).raise(
                    postberg_iceberg::IcebergError::new(
                        postberg_iceberg::DurabilityFailure.to_string(),
                    ),
                ));
            }
            self.inner.get_with_etag(path, limit)
        }
        fn put(&self, path: &str, b: Vec<u8>) -> postberg_iceberg::Result<()> {
            self.inner.put(path, b)
        }
        fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> postberg_iceberg::Result<ETag> {
            let tag = self.inner.put_if_none_match(path, b)?;
            if self
                .fault
                .compare_exchange(6, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Err(exn::Exn::new(postberg_iceberg::DurabilityFailure).raise(
                    postberg_iceberg::IcebergError::new(
                        postberg_iceberg::DurabilityFailure.to_string(),
                    ),
                ));
            }
            if self
                .fault
                .compare_exchange(4, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                bail!(postberg_iceberg::IcebergError::new(
                    "lost immutable PUT response"
                ));
            }
            Ok(tag)
        }
        fn delete(&self, path: &str) -> postberg_iceberg::Result<()> {
            self.inner.delete(path)
        }
        fn list_prefix(&self, prefix: &str) -> postberg_iceberg::Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
        fn put_if_match(
            &self,
            path: &str,
            b: Vec<u8>,
            tag: &str,
        ) -> postberg_iceberg::Result<ETag> {
            let fault = self.fault.swap(0, Ordering::SeqCst);
            if fault == 0 {
                return self.inner.put_if_match(path, b, tag);
            }
            if fault == 5 {
                self.inner.put_if_match(path, b, tag)?;
                return Err(exn::Exn::new(postberg_iceberg::DurabilityFailure).raise(
                    postberg_iceberg::IcebergError::new(
                        postberg_iceberg::DurabilityFailure.to_string(),
                    ),
                ));
            }
            if matches!(fault, 1 | 7) {
                self.inner.put_if_match(path, b, tag)?;
            }
            let old = View::read(&self.inner)
                .map_err(crate::error::to_iceberg)?
                .unwrap();
            let mut fresh = old.clone();
            if fault == 7 {
                fresh.root.gc_epoch += 1;
            } else {
                let target = if fault == 3 { "1:1" } else { "2:1" };
                fresh
                    .tables
                    .get_mut(target)
                    .unwrap()
                    .last_published_batch_id = 9;
            }
            fresh.root.checkpoint_version += 1;
            fresh.root.transition_id = uuid();
            fresh
                .save(&self.inner, &old)
                .map_err(crate::error::to_iceberg)?;
            self.inner.put_if_match(
                path,
                fresh.root.encode().map_err(crate::error::to_iceberg)?,
                &old.etag,
            )?;
            bail!(postberg_iceberg::IcebergError::new("lost S3 response"))
        }
    }
    #[test]
    fn aggregate_headroom_survives_every_cold_reopen() -> Result<()> {
        use postberg_iceberg::LocalFsCatalog;
        use postberg_index::InMemoryPkIndex;
        use postberg_pg::Column;
        use postberg_pg::PgValue;
        use postberg_pg::Relation;

        use crate::Coordinator;
        use crate::Crash;
        // Exercise the actual shared allocator in isolation from parallel tests.
        if std::env::var_os("POSTBERG_HEADROOM_CHILD").is_none() {
            let status = std::process::Command::new(std::env::current_exe().map_err(failure)?)
                .args([
                    "--exact",
                    "checkpoint::tests::aggregate_headroom_survives_every_cold_reopen",
                ])
                .env("POSTBERG_HEADROOM_CHILD", "1")
                .status()
                .map_err(failure)?;
            ensure!(
                status.success(),
                EngineError::new("cold reopen subprocess failed")
            );
            return Ok(());
        }
        let dir = tempfile::tempdir().map_err(failure)?;
        let store = Arc::new(MemoryStore::default());
        let mut source = slot();
        source.tables = (1..=3).map(|id| (format!("t{id}"), id)).collect();
        let pinned = postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES as usize + source.contract_bytes();
        let ceiling = pinned
            + crate::memory_budget().catalog
            + crate::memory_budget().recovery
            + postberg_iceberg::DESCRIPTOR_LIMIT
            + wire_bytes("dict")
            + (715 << 10);
        crate::publication::TEST_CEILING.store(ceiling, Ordering::Relaxed);
        let _source = Credits::reserve(pinned)?;
        let open = |epoch| -> Result<_> {
            let cp = Checkpoint::acquire_after_drain(store.clone(), &source, epoch)?;
            let mut tables = Vec::new();
            for (name, &id) in &source.tables {
                let mut b = binding(id);
                b.table_uuid.clear();
                let relation = Relation {
                    id,
                    name: name.clone(),
                    namespace: "public".into(),
                    identity: b'd',
                    columns: vec![Column {
                        name: "id".into(),
                        oid: 23,
                        typmod: -1,
                        key: true,
                        id: 1,
                        attnum: 0,
                        initial_default: None,
                    }],
                    attnum_field_ids: Default::default(),
                    relfilenode: None,
                    pk_attnums: Vec::new(),
                };
                tables.push(Coordinator::open_managed(
                    Arc::new(LocalFsCatalog::new(dir.path().join(name)).map_err(from_exn)?),
                    Arc::new(InMemoryPkIndex::default()),
                    Some(relation),
                    "slot",
                    3,
                    cp.clone(),
                    b,
                )?);
            }
            Ok((cp, tables))
        };
        let (mut cp, mut tables) = open(1)?;
        for c in &mut tables {
            c.flush(1, Crash::None)?;
        }
        let mut counts = [0; 3];
        for step in 0..128 {
            let i = step % tables.len();
            let c = &mut tables[i];
            let parent = c.state().id;
            let end = step as u64 + 2;
            c.insert(vec![PgValue::I32(step as i32)])?;
            let rejected = match c.flush(end, Crash::None) {
                Ok(()) => {
                    counts[i] += 1;
                    cp.checkpoint_only(
                        end,
                        tables
                            .iter()
                            .map(|t| (t.binding_id(), t.published_batch_id()))
                            .collect(),
                    )?;
                    false
                }
                Err(err) => {
                    ensure!(
                        err.to_string().contains("cold recovery headroom"),
                        EngineError::new(format!("{err}"))
                    );
                    assert!(counts.iter().all(|n| *n > 0), "{counts:?}");
                    assert_eq!(cp.table(&c.binding_id()).unwrap().last_snapshot_id, parent);
                    assert!(cp.view.lock().unwrap().intents.is_empty());
                    true
                }
            };
            if step == 0 {
                // Simulate an upgrade. Recover the estimates from protected
                // dictionary pages before admitting the next successor.
                cp.change(|v, _| {
                    for t in v.tables.values_mut() {
                        t.recovery = None;
                    }
                    Ok(())
                })?;
            }
            let frontier = cp.root().checkpointed_lsn;
            drop(tables);
            drop(cp);
            (cp, tables) = open(end)?;
            assert_eq!(cp.root().checkpointed_lsn, frontier);
            for (t, count) in tables.iter().zip(counts) {
                assert_eq!(t.state().files.len(), count);
                assert_eq!(t.live()?.len(), count);
            }
            if rejected {
                assert!(
                    cp.view
                        .lock()
                        .unwrap()
                        .tables
                        .values()
                        .all(|t| t.recovery.is_some())
                );
                assert_eq!(tables[i].state().id, parent);
                assert_eq!(frontier, end - 1);
                return Ok(());
            }
        }
        bail!(EngineError::new("expected aggregate recovery rejection"))
    }

    #[test]
    fn dictionary_recovery_reserves_before_read_and_keeps_only_live_paths() -> Result<()> {
        // Exhaust the process-wide budget in isolation from other Rust tests.
        if std::env::var_os("POSTBERG_DICTIONARY_CHILD").is_none() {
            let status = std::process::Command::new(std::env::current_exe().map_err(failure)?)
                .args(["--exact", "checkpoint::tests::dictionary_recovery_reserves_before_read_and_keeps_only_live_paths"])
                .env("POSTBERG_DICTIONARY_CHILD","1").status().map_err(failure)?;
            ensure!(
                status.success(),
                EngineError::new("dictionary recovery subprocess failed")
            );
            return Ok(());
        }
        let store = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(1))?;
        let mut table = cp.table("1:1").unwrap();
        let mut state = State::default();
        state.files.insert(
            1,
            postberg_iceberg::DataFile {
                path: "live".into(),
                count: 1,
                size: 8,
                first_row: None,
                snapshot: 1,
                sequence: 1,
                file_sequence_number: Some(1),
                lsn: 0,
                delete: None,
            },
        );
        table.live_set = Some(live_set(&state)?);
        for generation in 0..32 {
            let mut files = BTreeMap::new();
            for id in 0..512 {
                files.insert(
                    format!("retired-{generation}-{id}"),
                    (generation * 512 + id + 100, 1),
                );
            }
            if generation == 0 {
                files.insert("live".into(), (7, 42));
            }
            table.dictionary = Some(save(
                &*store,
                "dict",
                &Dictionary {
                    pk_codec_version: postberg_index::PK_CODEC_VERSION,
                    binding: None,
                    ranges: BTreeMap::new(),
                    previous: table.dictionary,
                    files,
                    high_water: (generation + 1) * 512 + 100,
                },
            )?);
        }
        let pressure = Credits::reserve(Credits::ceiling() - (8 << 20))?;
        let err = cp.restore_dictionary(&table, &mut state).unwrap_err();
        assert!(err.to_string().contains("memory budget exhausted"));
        assert_eq!(state.next_file, 0);
        drop(pressure);
        cp.restore_dictionary(&table, &mut state)?;
        assert_eq!(state.next_file, 16484);
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.files[&7].lsn, 42);
        Ok(())
    }

    #[test]
    fn protected_reads_bound_wire_and_hold_decoded_credits() -> Result<()> {
        let store = MemoryStore::default();
        store
            .put("memory://store/root.json", vec![b' '; 4096])
            .map_err(from_exn)?;
        assert!(
            View::read(&store)
                .err()
                .unwrap()
                .to_string()
                .contains("oversized")
        );
        let key = "memory://store/slot/oversized";
        store
            .put(key, vec![0; object_limit("slot") + 1])
            .map_err(from_exn)?;
        let mut credits = Credits::default();
        assert!(
            checked::<SlotIncarnation>(&store, key, "slot", &[0; 32], &mut credits)
                .unwrap_err()
                .to_string()
                .contains("oversized")
        );
        assert!(credits.is_empty());
        let hash = save(&store, "slot", &slot())?;
        let loaded: SlotIncarnation = load(&store, "slot", &hash, &mut credits)?;
        assert!(!credits.is_empty());
        assert_eq!(loaded, slot());
        Ok(())
    }
    #[test]
    fn ambiguous_immutable_create_requires_identical_bytes() -> Result<()> {
        let store = FaultStore::default();
        store.fault.store(4, Ordering::SeqCst);
        let key = "memory://store/leases/test.bin";
        assert_eq!(immutable(&store, key, vec![1])?, digest(&[1]));
        assert!(immutable(&store, key, vec![2]).is_err());
        // A later identical create must pass a fresh durability barrier.
        store.fault.store(8, Ordering::SeqCst);
        let err = immutable(&store, key, vec![1]).unwrap_err();
        assert!(crate::find_error::<postberg_iceberg::DurabilityFailure>(&err).is_some());
        store.fault.store(0, Ordering::SeqCst);
        assert_eq!(immutable(&store, key, vec![1])?, digest(&[1]));
        store.fault.store(6, Ordering::SeqCst);
        let err = immutable(&store, "memory://store/leases/failed.bin", vec![1]).unwrap_err();
        assert!(crate::find_error::<postberg_iceberg::DurabilityFailure>(&err).is_some());
        Ok(())
    }

    fn slot() -> SlotIncarnation {
        SlotIncarnation {
            slot_name: "slot".into(),
            creation_consistent_point_lsn: 1,
            created_at: 1,
            source_system_id: "pg".into(),
            database_oid: 2,
            plugin: "pgoutput".into(),
            publication_name: "pub".into(),
            publication_epoch: 1,
            timeline_id: 1,
            timeline_divergence_lsn: None,
            tables: Default::default(),
            attributes: Default::default(),
        }
    }
    #[test]
    fn claim_bounds_every_object_including_final_lsn() -> Result<()> {
        let store = MemoryStore::default();
        let mut value = slot();
        value.creation_consistent_point_lsn = 0;
        assert!(value.claim(&store, 1, false, 128).is_err());
        assert!(
            store
                .list_prefix(store.root())
                .map_err(from_exn)?
                .is_empty()
        );
        value.attributes.insert("items".into(), "x".repeat(1 << 20));
        assert!(
            value
                .claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)
                .is_err()
        );
        assert!(
            store
                .list_prefix(store.root())
                .map_err(from_exn)?
                .is_empty()
        );
        value.attributes.clear();
        let slack = object_limit("slot") - serde_json::to_vec(&value).map_err(failure)?.len();
        value.publication_name.push_str(&"x".repeat(slack));
        assert_eq!(
            serde_json::to_vec(&value).map_err(failure)?.len(),
            object_limit("slot")
        );
        assert!(
            value
                .claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)
                .is_err()
        );
        assert!(
            store
                .list_prefix(store.root())
                .map_err(from_exn)?
                .is_empty()
        );
        value.publication_name = "pub".into();
        for i in 0..200 {
            value
                .attributes
                .insert(format!("table{i}"), format!("{i}{}", "x".repeat(6000)));
        }
        value.claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)?;
        value.claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)?;
        value.creation_consistent_point_lsn = u64::MAX;
        let hash = SlotRecord::save(&store, &value)?;
        assert_eq!(SlotRecord::load(&store, &hash, None)?, value);
        let key = store
            .list_prefix("memory://store/attributes/")
            .map_err(from_exn)?
            .pop()
            .unwrap();
        store.put(&key, b"null".to_vec()).map_err(from_exn)?;
        assert!(SlotRecord::load(&store, &hash, None).is_err());
        Ok(())
    }
    #[test]
    fn claim_requires_room_for_directory_and_largest_shard_together() -> Result<()> {
        // Isolate pressure on the process-wide pool from parallel tests.
        if std::env::var_os("POSTBERG_CLAIM_CHILD").is_none() {
            let status = std::process::Command::new(std::env::current_exe().map_err(failure)?)
                .args(["--exact", "checkpoint::tests::claim_requires_room_for_directory_and_largest_shard_together"])
                .env("POSTBERG_CLAIM_CHILD", "1")
                .status()
                .map_err(failure)?;
            ensure!(
                status.success(),
                EngineError::new("claim admission subprocess failed")
            );
            return Ok(());
        }
        let store = MemoryStore::default();
        let mut live = slot();
        live.creation_consistent_point_lsn = 0;
        live.attributes
            .insert("wide".into(), "x".repeat((1 << 20) - 2));
        for i in 0..200 {
            live.attributes.insert(format!("t{i}"), "a".into());
        }
        // 18 MiB for the largest shard's wire and decode, plus enough
        // for the initial view but too little for the retained directory.
        let pressure = Credits::reserve(Credits::ceiling() - (18 << 20) - (128 << 10))?;
        let error = live
            .claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)
            .unwrap_err();
        assert!(error.to_string().contains("memory budget exhausted"));
        assert!(
            store
                .list_prefix(store.root())
                .map_err(from_exn)?
                .is_empty()
        );
        drop(pressure);
        live.claim(&store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)
    }
    #[test]
    fn sharded_recovery_exceeds_old_aggregate_budget() -> Result<()> {
        let _frame = Credits::reserve(postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES as usize)?;
        let store = Arc::new(MemoryStore::default());
        let mut live = slot();
        live.creation_consistent_point_lsn = 0;
        let size = object_limit("attributes");
        for i in 0..129 {
            let name = format!("table{i}");
            live.tables.insert(name.clone(), i + 1);
            live.attributes
                .insert(name, format!("{i:03}{}", "x".repeat(size - 5)));
        }
        assert!(live.attributes.len() * (4096 + 16 * size) > 2usize << 30);
        live.claim(&*store, 1, false, postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)?;
        live.creation_consistent_point_lsn = 10;
        drop(Checkpoint::acquire_after_drain(store.clone(), &live, 1)?);
        live.created_at = 0;
        live.creation_consistent_point_lsn = 0;
        let observed = SlotObservation {
            confirmed: 10,
            restart: Some(10),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        assert!(Checkpoint::verify_slot(
            &*store,
            Some(&observed),
            &mut live
        )?);
        assert_eq!(
            (live.created_at, live.creation_consistent_point_lsn),
            (1, 10)
        );
        let cp = Checkpoint::acquire_after_drain(store.clone(), &live, 2)?;
        live.attributes.get_mut("table0").unwrap().push('!');
        assert!(Checkpoint::verify_slot(&*store, Some(&observed), &mut live).is_err());
        assert!(Checkpoint::acquire_after_drain(store.clone(), &live, 3).is_err());
        assert_eq!(cp.root().writer_epoch, 2);
        Ok(())
    }

    fn binding(oid: u32) -> Binding {
        Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: "pg".into(),
                database_oid: 2,
                table_oid: oid,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "rest".into(),
            table_uuid: oid.to_string(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        }
    }
    #[test]
    fn dictionary_preserves_opaque_keys_and_fences_generation() -> Result<()> {
        let store = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(1))?;
        let mut t = cp.table("1:1").unwrap();
        let mut s = State::default();
        let mut files = BTreeMap::new();
        for (raw, id, name) in [(1, 9, "a//b"), (2, 4, "a/b")] {
            let path = format!("s3://bucket/t/data/{name}.parquet");
            files.insert(path.clone(), (id, 100));
            s.files.insert(
                raw,
                postberg_iceberg::DataFile {
                    path,
                    size: 1,
                    count: 1,
                    snapshot: 1,
                    sequence: 1,
                    file_sequence_number: Some(1),
                    first_row: None,
                    lsn: 0,
                    delete: None,
                },
            );
        }
        t.live_set = Some(live_set(&s)?);
        t.dictionary = Some(save(
            &*store,
            "dict",
            &Dictionary {
                pk_codec_version: postberg_index::PK_CODEC_VERSION,
                previous: None,
                binding: Some((t.binding.table_uuid.clone(), 0)),
                high_water: u32::MAX,
                files,
                ranges: BTreeMap::new(),
            },
        )?);
        cp.restore_dictionary(&t, &mut s)?;
        assert!(s.files[&9].path.contains("a//b"));
        assert!(s.files[&4].path.contains("a/b"));
        let f = s.files[&4].clone();
        assert!(crate::attach(&mut s, f, 120).is_err());
        t.dict_generation = 1;
        assert!(cp.restore_dictionary(&t, &mut s).is_err());
        t.dict_generation = 0;
        t.binding.table_uuid = "other".into();
        assert!(cp.restore_dictionary(&t, &mut s).is_err());
        Ok(())
    }
    #[test]
    fn visible_but_unsynced_root_cannot_install() -> Result<()> {
        let store = Arc::new(FaultStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(1))?;
        store.fault.store(5, Ordering::SeqCst);
        assert!(cp.checkpoint_only(12, [("1:1".into(), 0)].into()).is_err());
        assert_eq!(cp.root().checkpointed_lsn, 0);
        assert_eq!(View::read(&store.inner)?.unwrap().root.checkpointed_lsn, 12);
        assert!(cp.checkpoint_only(12, [("1:1".into(), 0)].into()).is_err());
        Ok(())
    }
    #[test]
    fn idle_cut_survives_lost_response_and_participant_advance() -> Result<()> {
        let store = Arc::new(FaultStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(1))?;
        cp.register(binding(2))?;
        let participants = || [("1:1".into(), 0), ("2:1".into(), 0)].into();
        let version = cp.root().checkpoint_version;
        store.fault.store(1, Ordering::SeqCst);
        let root = cp.checkpoint_only(20, participants())?;
        assert_eq!(root.checkpoint_version, version + 2);
        assert_eq!(root.checkpointed_lsn, 20);
        assert_eq!(cp.table("2:1").unwrap().last_published_batch_id, 9);
        for key in ["1:1", "2:1"] {
            assert_eq!(cp.table(key).unwrap().covered_through_lsn, 20);
        }
        assert!(cp.checkpoint_only(19, participants()).is_err());
        assert!(cp.checkpoint_only(21, participants()).is_err());
        Ok(())
    }

    #[test]
    fn transient_s3_outage_retries_and_aborts_promptly_on_shutdown() -> Result<()> {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;

        struct OutageStore {
            inner: MemoryStore,
            fail_reads: AtomicUsize,
            fail_puts: AtomicUsize,
        }
        impl Store for OutageStore {
            fn root(&self) -> &str {
                self.inner.root()
            }
            fn get(&self, path: &str) -> postberg_iceberg::Result<Bytes> {
                self.inner.get(path)
            }
            fn get_with_etag(
                &self,
                path: &str,
                limit: usize,
            ) -> postberg_iceberg::Result<Option<(Bytes, ETag)>> {
                let left = self.fail_reads.load(Ordering::SeqCst);
                if left > 0
                    && self
                        .fail_reads
                        .compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    bail!(postberg_iceberg::IcebergError::new(
                        "error sending request for url (http://127.0.0.1/root.json)"
                    ));
                }
                self.inner.get_with_etag(path, limit)
            }
            fn put(&self, path: &str, b: Vec<u8>) -> postberg_iceberg::Result<()> {
                self.inner.put(path, b)
            }
            fn put_if_match(
                &self,
                path: &str,
                b: Vec<u8>,
                tag: &str,
            ) -> postberg_iceberg::Result<ETag> {
                let left = self.fail_puts.load(Ordering::SeqCst);
                if left > 0
                    && self
                        .fail_puts
                        .compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    bail!(postberg_iceberg::IcebergError::new(
                        "error sending request for url (http://127.0.0.1/root.json)"
                    ));
                }
                self.inner.put_if_match(path, b, tag)
            }
            fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> postberg_iceberg::Result<ETag> {
                self.inner.put_if_none_match(path, b)
            }
            fn list_prefix(&self, prefix: &str) -> postberg_iceberg::Result<Vec<String>> {
                self.inner.list_prefix(prefix)
            }
            fn delete(&self, path: &str) -> postberg_iceberg::Result<()> {
                self.inner.delete(path)
            }
        }

        let store = Arc::new(OutageStore {
            inner: MemoryStore::default(),
            fail_reads: AtomicUsize::new(0),
            fail_puts: AtomicUsize::new(0),
        });
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(1))?;

        // Simulate a brief S3 outage where initial PUT fails and 2 readbacks fail before recovery.
        store.fail_puts.store(1, Ordering::SeqCst);
        store.fail_reads.store(2, Ordering::SeqCst);
        let root = cp.checkpoint_only(10, [("1:1".into(), 0)].into())?;
        assert_eq!(root.checkpointed_lsn, 10);
        assert_eq!(store.fail_puts.load(Ordering::SeqCst), 0);
        assert_eq!(store.fail_reads.load(Ordering::SeqCst), 0);

        // When shutdown is active, transient outage retry aborts immediately without sleeping.
        let shutdown = Arc::new(AtomicBool::new(true));
        cp.set_shutdown(shutdown);
        store.fail_puts.store(1, Ordering::SeqCst);
        store.fail_reads.store(5, Ordering::SeqCst);
        let start = std::time::Instant::now();
        assert!(cp.checkpoint_only(20, [("1:1".into(), 0)].into()).is_err());
        assert!(
            start.elapsed() < std::time::Duration::from_millis(200),
            "shutdown must abort checkpoint retry backoff immediately"
        );
        Ok(())
    }
    #[test]
    fn cancellation_only_survives_lost_response_and_unrelated_supersession() -> Result<()> {
        for fault in [1, 7] {
            let store = Arc::new(FaultStore::default());
            let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
            cp.register(binding(1))?;
            cp.register(binding(2))?;
            let version = cp.root().checkpoint_version;
            let proof = CancellationCertificate {
                table_binding_id: binding(1).key(),
                generation: (0, 0),
                key_ops_digest: [42; 32],
                cancelled_count: 1,
                contributing_commit_seqs: vec![1, 2],
                min_lsn: 10,
                max_lsn: 20,
            };
            let expected = cp.append_proofs(&cp.table("1:1").unwrap(), &[&proof])?;
            store.fault.store(fault, Ordering::SeqCst);
            let root = cp.checkpoint_certified(
                20,
                [("1:1".into(), 0), ("2:1".into(), 0)].into(),
                vec![proof],
            )?;
            assert_eq!(root.checkpoint_version, version + 2);
            assert_eq!(root.gc_epoch, u64::from(fault == 7));
            assert_eq!(
                cp.table("2:1").unwrap().last_published_batch_id,
                if fault == 1 { 9 } else { 0 }
            );
            assert_eq!(root.checkpointed_lsn, 20);
            assert_eq!(
                cp.table("1:1").unwrap().cancellation_manifest,
                Some(expected)
            );
            assert_eq!(cp.table("2:1").unwrap().covered_through_lsn, 20);
        }
        Ok(())
    }
    #[test]
    fn supersession_rebase_and_writer_fence() -> Result<()> {
        for fault in 1..=3 {
            let store = Arc::new(FaultStore::default());
            let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
            let dir = tempfile::tempdir().map_err(failure)?;
            let cat = postberg_iceberg::LocalFsCatalog::new(dir.path()).map_err(from_exn)?;
            let mut state = State {
                version: 2,
                schema: json!({"schema-id":0,"fields":[]}),
                ..Default::default()
            };
            cat.prepare(&state).map_err(from_exn)?;
            let meta = cat.metadata().map_err(from_exn)?;
            let mut table = binding(1);
            table.table_uuid = meta["table-uuid"].as_str().unwrap().to_owned();
            cp.register(table.clone())?;
            cp.register(binding(2))?;
            let lease = cp.lease(&table, cat.store().root().to_owned())?;
            state = state.successor();
            state.staging_id = Some(lease.clone());
            state.lsn = 10;
            let request =
                postberg_iceberg::commit_request(&*cat.store(), &meta, 0, &state, "append")
                    .map_err(from_exn)?;
            let p = cp.prepare(
                Proposal {
                    lease,
                    key: table.key(),
                    parent: 0,
                    predecessor: 0,
                    successor: 1,
                    commits: vec![1],
                    cancellations: vec![],
                },
                &state,
                request,
            )?;
            let outcome = cp.post(&p, &cat)?;
            assert_eq!(outcome, Outcome::Committed);
            assert_eq!(
                p.classify(&cat.metadata().map_err(from_exn)?),
                Outcome::Committed
            );
            store.fault.store(fault, Ordering::SeqCst);
            let result = cp.finish(&p, outcome);
            if fault == 3 {
                assert!(result.is_err());
                continue;
            }
            result?;
            assert_eq!(cp.table("2:1").unwrap().last_published_batch_id, 9);
            assert_eq!(
                cp.table("1:1").unwrap().successor_transition_digest,
                p.successor_transition_digest
            );
            let successor = Checkpoint::acquire_after_drain(store.clone(), &slot(), 2)?;
            assert!(cp.lease(&table, "table".into()).is_err());
            assert!(
                successor
                    .register(Binding {
                        target_ref: "dev".into(),
                        ..binding(1)
                    })
                    .is_err()
            );
            assert!(Checkpoint::acquire_after_drain(store, &slot(), 2).is_err());
        }
        Ok(())
    }
    #[test]
    fn gc_acquisition_survives_lost_response_and_supersession() -> Result<()> {
        let store = Arc::new(FaultStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        cp.register(binding(2))?;
        store.fault.store(1, Ordering::SeqCst);
        let root = cp.advance_gc_epoch()?;
        assert_eq!(root.gc_epoch, 1);
        assert!(root.gc_acquisition.is_some());
        assert_eq!(root.checkpoint_version + 1, cp.root().checkpoint_version);
        assert_eq!(cp.advance_gc_epoch()?.gc_epoch, 2);
        Ok(())
    }
    #[test]
    fn saved_view_credits_match_cold_reload() -> Result<()> {
        let store = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        let charges = |v: &View| {
            [
                v._decoded.bytes(),
                v.table_credits.bytes(),
                v.intent_credits.bytes(),
                v.lease_credits.bytes(),
            ]
        };
        let check = || -> Result<()> {
            let cold = View::read(&*store)?.unwrap();
            assert_eq!(charges(&cp.view.lock().unwrap()), charges(&cold));
            Ok(())
        };
        check()?;
        for oid in 1..=34 {
            cp.register(binding(oid))?;
            if matches!(oid, 1 | 32..=34) {
                check()?;
            }
        }
        let lease = cp.lease(&binding(1), "table".into())?;
        check()?;
        cp.abandon(lease)?;
        check()
    }
    #[test]
    fn fixed_root_and_shard_integrity() -> Result<()> {
        let store = Arc::new(MemoryStore::new("x".repeat(768)));
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        for oid in 1..=202 {
            cp.register(binding(oid))?;
        }
        let root = cp.root();
        assert!(serde_json::to_vec(&root).map_err(failure)?.len() < 4096);
        let v = View::read(&*store)?.unwrap();
        assert_eq!(v.tables.len(), 202);
        store
            .put(
                &path(&*store, "tables", &root.table_manifest_sha256),
                vec![0],
            )
            .map_err(from_exn)?;
        assert!(View::read(&*store).is_err());
        Ok(())
    }
}
