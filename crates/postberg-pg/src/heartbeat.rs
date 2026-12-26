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

//! Single owner of the replication socket's write half.
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use exn::Exn;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio::time::timeout;
use tokio::time::timeout_at;

use crate::Feedback;
use crate::PgDisconnectKind;
use crate::PgError;
use crate::Result;
use crate::is_transient_io_error_kind;

#[derive(Debug, Clone)]
struct HeartbeatFailure {
    message: String,
    sqlstate: Option<String>,
    disconnect: Option<PgDisconnectKind>,
}

impl HeartbeatFailure {
    fn from_exn(err: &exn::Exn<PgError>) -> Self {
        let mut sqlstate = None;
        let mut disconnect = None;
        let mut stack = vec![err.frame()];
        while let Some(frame) = stack.pop() {
            if let Some(pg) = frame.error().downcast_ref::<PgError>() {
                if sqlstate.is_none() {
                    sqlstate = pg.sqlstate().map(str::to_owned);
                }
                if disconnect.is_none() {
                    disconnect = pg.disconnect_kind();
                }
            } else if let Some(io_err) = frame.error().downcast_ref::<std::io::Error>()
                && disconnect.is_none()
                && is_transient_io_error_kind(io_err.kind())
            {
                disconnect = Some(PgDisconnectKind::Io(io_err.kind()));
            }
            stack.extend(frame.children());
        }
        Self {
            message: format!("replication heartbeat failed: {err}"),
            sqlstate,
            disconnect,
        }
    }

    fn to_pg_error(&self) -> PgError {
        let mut pg = PgError::new(self.message.clone());
        if let Some(code) = &self.sqlstate {
            pg = pg.with_sqlstate(code.clone());
        }
        if let Some(kind) = self.disconnect {
            pg = pg.with_disconnect(kind);
        }
        pg
    }
}

/// Call only after a successful, fenced checkpoint CAS. Repeating the same
/// checkpoint is harmless. A backwards transition must stop replication.
pub fn publish_checkpoint(checkpointed_lsn: &AtomicU64, lsn: u64) -> Result<()> {
    checkpointed_lsn
        .try_update(Ordering::Release, Ordering::Relaxed, |previous| {
            (lsn >= previous).then_some(lsn)
        })
        .map_err(|previous| {
            Exn::new(PgError::new(format!(
                "checkpoint regressed from {previous} to {lsn}"
            )))
        })?;
    Ok(())
}

pub struct HeartbeatWriter {
    pub interval: Duration,
    pub write_timeout: Duration,
}

impl Default for HeartbeatWriter {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(2),
            write_timeout: Duration::from_secs(2),
        }
    }
}

impl HeartbeatWriter {
    /// Spawn on the socket runtime. Keep blocking workers off that runtime.
    pub fn spawn(
        self,
        mut feedback: Feedback,
        checkpointed_lsn: Arc<AtomicU64>,
    ) -> Result<HeartbeatHandle> {
        ensure!(
            !self.interval.is_zero() && !self.write_timeout.is_zero(),
            PgError::new("zero heartbeat interval or timeout")
        );
        let (wake, mut requests) = mpsc::channel::<oneshot::Sender<()>>(1);
        let failure = Arc::new(OnceLock::new());
        let report = failure.clone();
        let mut last = checkpointed_lsn.load(Ordering::Acquire);
        let task = tokio::runtime::Handle::try_current()
            .or_raise(|| PgError::new("missing tokio runtime for heartbeat writer"))?
            .spawn(async move {
                let mut deadline = Instant::now() + self.interval;
                loop {
                    let request = match timeout_at(deadline, requests.recv()).await {
                        Ok(None) => return,
                        Ok(Some(reply)) => Some(reply),
                        Err(_) => None,
                    };
                    // Count write latency against the interval, avoiding drift on slow sockets.
                    deadline = Instant::now() + self.interval;
                    let lsn = checkpointed_lsn.load(Ordering::Acquire);
                    let result: Result<()> = async {
                        ensure!(
                            lsn >= last,
                            PgError::new(format!("checkpoint regressed from {last} to {lsn}"))
                        );
                        timeout(self.write_timeout, feedback.acknowledge(lsn))
                            .await
                            .or_raise(|| {
                                PgError::new("heartbeat write timed out")
                                    .with_disconnect(PgDisconnectKind::HeartbeatTimeout)
                            })??;
                        Ok(())
                    }
                    .await;
                    if let Err(e) = result {
                        // A partial frame cannot be retried. Drop this connection.
                        let _ = report.set(HeartbeatFailure::from_exn(&e));
                        return;
                    }
                    last = lsn;
                    if let Some(reply) = request {
                        let _ = reply.send(());
                    }
                }
            });
        Ok(HeartbeatHandle {
            wake,
            task,
            failure,
        })
    }
}

/// Drop together with the reader on failure. Reconnect with a fresh writer.
pub struct HeartbeatHandle {
    wake: mpsc::Sender<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    failure: Arc<OnceLock<HeartbeatFailure>>,
}

impl HeartbeatHandle {
    pub fn check(&self) -> Result<()> {
        if let Some(error) = self.failure.get() {
            bail!(error.to_pg_error());
        }
        ensure!(
            !self.task.is_finished(),
            PgError::new("heartbeat stopped").with_disconnect(PgDisconnectKind::HeartbeatStopped)
        );
        Ok(())
    }

    /// Immediately answer a keepalive. Return only after the status was flushed.
    pub async fn wake(&mut self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        if self.wake.send(reply).await.is_err() || done.await.is_err() {
            self.check()?;
            bail!(
                PgError::new("heartbeat disconnected")
                    .with_disconnect(PgDisconnectKind::HeartbeatDisconnected)
            );
        }
        Ok(())
    }
}

impl Drop for HeartbeatHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}
