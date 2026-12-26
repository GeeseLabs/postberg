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

use std::error::Error as _;
use std::fmt;
use std::io;

/// Typed classification for transient PostgreSQL transport or heartbeat disconnects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgDisconnectKind {
    ConnectionClosed,
    UnexpectedEof,
    Io(io::ErrorKind),
    HeartbeatStopped,
    HeartbeatDisconnected,
    HeartbeatTimeout,
}

/// Returns `true` when an [`io::ErrorKind`] represents a transient socket disconnect.
pub fn is_transient_io_error_kind(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionRefused
    )
}

/// Returns `true` when a PostgreSQL `SQLSTATE` code indicates a transient server
/// shutdown, startup, or connection drop eligible for bounded reconnect.
pub fn is_transient_sqlstate(code: &str) -> bool {
    matches!(
        code,
        "57P01" // admin_shutdown
            | "57P02" // crash_shutdown
            | "57P03" // cannot_connect_now
            | "08000" // connection_exception
            | "08003" // connection_does_not_exist
            | "08006" // connection_failure
    )
}

/// Error type for PostgreSQL replication, protocol, and backfill operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgError {
    message: String,
    sqlstate: Option<String>,
    disconnect: Option<PgDisconnectKind>,
}

impl PgError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            sqlstate: None,
            disconnect: None,
        }
    }

    pub fn with_sqlstate(mut self, sqlstate: impl Into<String>) -> Self {
        self.sqlstate = Some(sqlstate.into());
        self
    }

    pub fn with_disconnect(mut self, kind: PgDisconnectKind) -> Self {
        self.disconnect = Some(kind);
        self
    }

    pub fn sqlstate(&self) -> Option<&str> {
        self.sqlstate.as_deref()
    }

    pub fn disconnect_kind(&self) -> Option<PgDisconnectKind> {
        self.disconnect
    }

    /// Returns `true` iff this error carries a typed transient disconnect kind or a
    /// PostgreSQL shutdown/connection `SQLSTATE`.
    pub fn is_transient_disconnect(&self) -> bool {
        self.disconnect.is_some() || self.sqlstate.as_deref().is_some_and(is_transient_sqlstate)
    }

    /// Construct a typed [`PgError`] preserving the SQLSTATE, closed-connection flag,
    /// and underlying transient [`io::ErrorKind`] from a [`tokio_postgres::Error`].
    pub fn from_tokio_postgres(err: &tokio_postgres::Error, context: impl Into<String>) -> Self {
        let mut pg = Self::new(context);
        if let Some(code) = err.code() {
            // When PostgreSQL returned an explicit SQLSTATE (e.g. 28P01 auth failure or
            // 57P01 admin shutdown), classify solely by SQLSTATE rather than treating a
            // post-FATAL socket close as a generic transient disconnect.
            pg.sqlstate = Some(code.code().to_owned());
        } else if err.is_closed() {
            pg.disconnect = Some(PgDisconnectKind::ConnectionClosed);
        } else {
            let mut cur: Option<&(dyn std::error::Error + 'static)> = err.source();
            while let Some(source) = cur {
                if let Some(io_err) = source.downcast_ref::<io::Error>()
                    && is_transient_io_error_kind(io_err.kind())
                {
                    pg.disconnect = Some(PgDisconnectKind::Io(io_err.kind()));
                    break;
                }
                cur = source.source();
            }
        }
        pg
    }

    /// Parse a PostgreSQL wire-protocol `ErrorResponse` (`'E'`) payload, preserving the
    /// structured `'C'` (`SQLSTATE`) field alongside a human-readable message.
    pub fn from_wire_error_response(payload: &[u8]) -> Self {
        let mut sqlstate: Option<String> = None;
        let mut severity: Option<String> = None;
        let mut message: Option<String> = None;
        let mut detail: Option<String> = None;
        let mut cursor = payload;
        while let Some((&field_type, rest)) = cursor.split_first() {
            if field_type == 0 {
                break;
            }
            let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
            let value = String::from_utf8_lossy(&rest[..end]).into_owned();
            match field_type {
                b'C' => sqlstate = Some(value),
                b'S' | b'V' if severity.is_none() => severity = Some(value),
                b'M' => message = Some(value),
                b'D' => detail = Some(value),
                _ => {}
            }
            cursor = if end < rest.len() {
                &rest[end + 1..]
            } else {
                &[]
            };
        }
        let formatted = match (severity, message, detail, &sqlstate) {
            (Some(sev), Some(msg), Some(det), Some(code)) => {
                format!("PostgreSQL {sev} ({code}): {msg} ({det})")
            }
            (Some(sev), Some(msg), None, Some(code)) => {
                format!("PostgreSQL {sev} ({code}): {msg}")
            }
            (None, Some(msg), _, Some(code)) => format!("PostgreSQL ({code}): {msg}"),
            (_, Some(msg), _, None) => format!("PostgreSQL: {msg}"),
            _ => format!(
                "PostgreSQL: {}",
                String::from_utf8_lossy(payload).replace('\0', " ")
            ),
        };
        let mut pg = Self::new(formatted);
        pg.sqlstate = sqlstate;
        pg
    }
}

/// Wrap a [`tokio_postgres::Error`] into an `exn::Exn<PgError>` while preserving both
/// the original error frame and typed SQLSTATE / disconnect metadata on [`PgError`].
pub(crate) fn raise_tokio_postgres(
    err: tokio_postgres::Error,
    context: impl Into<String>,
) -> exn::Exn<PgError> {
    let pg = PgError::from_tokio_postgres(&err, context);
    exn::Exn::new(err).raise(pg)
}

impl fmt::Display for PgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PgError {}

/// Convenience result alias for `postberg-pg` operations.
pub type Result<T> = exn::Result<T, PgError>;
