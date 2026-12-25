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

use std::error::Error;
use std::fmt;

use exn::Exn;
use exn::Frame;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineError {
    message: String,
}

impl EngineError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for EngineError {}

pub type Result<T> = exn::Result<T, EngineError>;

/// Search the exception tree for a typed error frame.
pub fn find_error<T: Error + 'static>(err: &Exn<EngineError>) -> Option<&T> {
    fn visit<T: Error + 'static>(frame: &Frame) -> Option<&T> {
        frame
            .error()
            .downcast_ref()
            .or_else(|| frame.children().iter().find_map(visit))
    }
    visit(err.frame())
}

#[track_caller]
pub(crate) fn failure(error: impl Error + Send + Sync + 'static) -> Exn<EngineError> {
    let context = EngineError::new(error.to_string());
    Exn::new(error).raise(context)
}

#[track_caller]
pub(crate) fn from_exn<E: Error + Send + Sync + 'static>(err: Exn<E>) -> Exn<EngineError> {
    let context = EngineError::new(err.to_string());
    err.raise(context)
}

#[track_caller]
pub(crate) fn to_iceberg(err: Exn<EngineError>) -> Exn<postberg_iceberg::IcebergError> {
    let context = postberg_iceberg::IcebergError::new(err.to_string());
    err.raise(context)
}

#[track_caller]
pub(crate) fn to_index(err: Exn<EngineError>) -> Exn<postberg_index::IndexError> {
    let context = postberg_index::IndexError::new(err.to_string());
    err.raise(context)
}
