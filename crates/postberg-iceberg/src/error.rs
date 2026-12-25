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

use crate::AimdError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergError {
    message: String,
}

impl IcebergError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}
impl fmt::Display for IcebergError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl Error for IcebergError {}
pub type Result<T> = exn::Result<T, IcebergError>;

/// Look through all branches, including context added at transport boundaries.
pub fn find_error<T: Error + 'static>(err: &Exn<IcebergError>) -> Option<&T> {
    fn visit<T: Error + 'static>(frame: &Frame) -> Option<&T> {
        frame
            .error()
            .downcast_ref()
            .or_else(|| frame.children().iter().find_map(visit))
    }
    visit(err.frame())
}
pub fn find_aimd_error(err: &Exn<IcebergError>) -> Option<&AimdError> {
    find_error(err)
}

#[track_caller]
pub(crate) fn failure(error: impl Error + Send + Sync + 'static) -> Exn<IcebergError> {
    let context = IcebergError::new(error.to_string());
    Exn::new(error).raise(context)
}

/// Keep the transport cause below the retry/unknown-outcome classification.
#[track_caller]
pub(crate) fn transport_failure(kind: AimdError, source: reqwest::Error) -> Exn<IcebergError> {
    let context = IcebergError::new(kind.to_string());
    Exn::new(source).raise(kind).raise(context)
}
