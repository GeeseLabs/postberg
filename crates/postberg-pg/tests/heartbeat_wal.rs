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

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use exn::ResultExt;
use postberg_pg::*;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::DuplexStream;
use tokio::io::duplex;
use tokio::time::timeout;

fn run(test: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .or_raise(|| PgError::new("build tokio runtime"))?
        .block_on(async {
            timeout(Duration::from_secs(10), test)
                .await
                .or_raise(|| PgError::new("test timed out"))?
        })
}

async fn status(server: &mut DuplexStream, expected: u64) -> Result<()> {
    let mut frame = [0; 39];
    server
        .read_exact(&mut frame)
        .await
        .or_raise(|| PgError::new("read status frame"))?;
    assert_eq!(&frame[..6], b"d\0\0\0\x26r");
    for position in [6, 14, 22] {
        assert_eq!(&frame[position..position + 8], &expected.to_be_bytes());
    }
    assert_eq!(frame[38], 0);
    Ok(())
}

#[test]
fn stalled_consumer_and_requested_keepalive_only_report_checkpoint() -> Result<()> {
    run(async {
        let (client, mut server) = duplex(256);
        let (read, write) = tokio::io::split(client);
        let mut reader = PayloadReader::new(read, DEFAULT_MAX_WIRE_FRAME_BYTES)?;
        let checkpoint = Arc::new(AtomicU64::new(40));
        let mut hb = HeartbeatWriter::default().spawn(Feedback::new(write), checkpoint.clone())?;
        server
            .write_all(b"d\0\0\0\x16k")
            .await
            .or_raise(|| PgError::new("write keepalive header"))?;
        server
            .write_u64(9999)
            .await
            .or_raise(|| PgError::new("write keepalive lsn"))?;
        server
            .write_u64(0)
            .await
            .or_raise(|| PgError::new("write keepalive ts"))?;
        server
            .write_u8(1)
            .await
            .or_raise(|| PgError::new("write keepalive reply"))?;
        // Leave the entire incoming keepalive unread while two timers fire.
        let start = tokio::time::Instant::now();
        status(&mut server, 40).await?;
        status(&mut server, 40).await?;
        assert_eq!(start.elapsed(), Duration::from_secs(4));
        assert!(reader.next_payload().await?.is_none());
        publish_checkpoint(&checkpoint, 42)?;
        assert!(publish_checkpoint(&checkpoint, 41).is_err());
        timeout(Duration::from_millis(50), hb.wake())
            .await
            .or_raise(|| PgError::new("wake timed out"))??;
        status(&mut server, 42).await?;
        checkpoint.store(39, Ordering::Release);
        assert!(
            hb.wake()
                .await
                .unwrap_err()
                .to_string()
                .contains("regressed")
        );
        drop(reader);
        assert_eq!(
            server
                .read(&mut [0])
                .await
                .or_raise(|| PgError::new("read EOF"))?,
            0
        );
        Ok(())
    })
}

#[test]
fn partial_write_timeout_and_disconnect_are_terminal() -> Result<()> {
    run(async {
        let (client, mut server) = duplex(4);
        let mut hb = HeartbeatWriter {
            interval: Duration::from_secs(5),
            write_timeout: Duration::from_millis(100),
        }
        .spawn(Feedback::new(client), Arc::default())?;
        let error = timeout(Duration::from_millis(150), hb.wake())
            .await
            .or_raise(|| PgError::new("wake outer timeout"))?
            .unwrap_err();
        assert!(error.to_string().contains("timed out"));
        assert!(hb.check().is_err());
        let mut partial = Vec::new();
        assert_eq!(
            server
                .read_to_end(&mut partial)
                .await
                .or_raise(|| PgError::new("read partial frame"))?,
            4
        );
        let (client, server) = duplex(128);
        drop(server);
        let hb = HeartbeatWriter::default().spawn(Feedback::new(client), Arc::default())?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(hb.check().is_err());
        Ok(())
    })
}

#[test]
fn gib_header_rejected_without_body() -> Result<()> {
    run(async {
        let (client, mut server) = duplex(8);
        let mut reader = PayloadReader::new(client, DEFAULT_MAX_WIRE_FRAME_BYTES)?;
        server
            .write_all(b"d\x40\0\0\0")
            .await
            .or_raise(|| PgError::new("write oversize header"))?;
        let err = reader.next_payload().await.unwrap_err();
        assert!(err.to_string().contains("max_wire_frame_bytes"));
        Ok(())
    })
}

fn sample(current_lsn: u64, physical_free_bytes: Option<u64>) -> WalSample {
    WalSample {
        current_lsn,
        physical_free_bytes,
        slot: SlotObservation {
            confirmed: 90,
            restart: Some(10),
            wal_status: Some("reserved".into()),
            safe_wal_size: None,
            invalidation_reason: None,
        },
        xmin: None,
        catalog_xmin: Some(33),
        oldest_active_seconds: None,
        oldest_prepared_seconds: Some(300),
    }
}

#[test]
fn unlimited_slot_still_runs_out_of_physical_storage() -> Result<()> {
    let mut monitor = WalMonitor::default();
    let now = Instant::now();
    let first = monitor.observe(now, sample(100, Some(10_000)))?;
    assert_eq!(first.tte, None);
    assert_eq!(first.poll_interval(), Duration::from_secs(5));
    let busy = monitor.observe(now + Duration::from_secs(5), sample(150, Some(9000)))?;
    assert_eq!((busy.retained_bytes, busy.confirmed_lag_bytes), (140, 60));
    assert_eq!(busy.slot_limit_tte, None);
    assert_eq!(busy.tte, Some(Duration::from_secs(900)));
    assert_eq!(busy.level, WalLagLevel::Elevated);
    assert_eq!(busy.poll_interval(), Duration::from_secs(2));
    let idle = monitor.observe(now + Duration::from_secs(7), sample(150, Some(3000)))?;
    assert_eq!(idle.peak_bytes_per_second, 10);
    assert_eq!(idle.level, WalLagLevel::Critical);
    let full = WalMonitor::default().observe(now, sample(100, Some(0)))?;
    assert_eq!(full.level, WalLagLevel::Critical);
    Ok(())
}

#[test]
fn smaller_slot_budget_wins_and_gaps_fail_closed() -> Result<()> {
    let mut monitor = WalMonitor::default();
    let now = Instant::now();
    monitor.observe(now, sample(100, Some(10000)))?;
    let mut next = sample(105, Some(10000));
    next.slot.safe_wal_size = Some(50);
    let snap = monitor.observe(now + Duration::from_secs(1), next.clone())?;
    assert_eq!(snap.tte, Some(Duration::from_secs(10)));
    assert_eq!(snap.level, WalLagLevel::Critical);
    next.slot.safe_wal_size = None;
    for state in ["lost", "unreserved", "reserved"] {
        next.slot.wal_status = Some(state.into());
        next.slot.invalidation_reason = (state == "reserved").then(|| "wal_removed".into());
        assert!(
            monitor
                .observe(now + Duration::from_secs(2), next.clone())
                .is_err()
        );
    }
    assert!(
        monitor
            .observe(now + Duration::from_secs(2), sample(104, Some(10000)))
            .is_err()
    );
    Ok(())
}

#[test]
fn peak_wal_rate_decays_after_window_and_missing_db_probe_stays_normal() -> Result<()> {
    let mut monitor = WalMonitor::default().with_peak_window(Duration::from_secs(60))?;
    let now = Instant::now();
    // Without a DB volume probe and with NULL safe_wal_size, no fake spool TTE is fabricated.
    let s0 = monitor.observe(now, sample(100, None))?;
    assert_eq!(s0.physical_disk_tte, None);
    assert_eq!(s0.tte, None);
    assert_eq!(s0.level, WalLagLevel::Normal);

    // A short WAL burst pushes physical_disk_tte into Critical.
    let burst = monitor.observe(
        now + Duration::from_secs(1),
        sample(100 + 1000, Some(100_000)),
    )?;
    assert_eq!(burst.peak_bytes_per_second, 1000);
    assert_eq!(burst.level, WalLagLevel::Critical);

    // After the peak window elapses at calm WAL rate, the old burst expires and level recovers.
    let calm = monitor.observe(
        now + Duration::from_secs(62),
        sample(100 + 1000 + 61, Some(100_000)),
    )?;
    assert_eq!(calm.peak_bytes_per_second, 1);
    assert_eq!(calm.level, WalLagLevel::Normal);
    Ok(())
}
