// Copyright 2026 Postberg Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod error;
pub use error::*;
mod s3_cas;
pub use s3_cas::S3CasCatalog;
pub use s3_cas::S3CasConfig;
pub use s3_cas::encoded_namespace_path;
mod s3_tables;
pub use s3_tables::S3TablesCatalog;
pub use s3_tables::S3TablesConfig;
pub use s3_tables::bucket_region;
mod aimd;
pub use aimd::*;
mod aws;
mod credentials;
pub use credentials::AwsCredentials;
pub use credentials::AwsOptions;
mod catalog;
mod formats;
mod manifest;
mod store;
pub use catalog::*;
pub use formats::*;
pub use store::*;
mod raw;
mod retention;
pub use raw::*;
pub use retention::*;
