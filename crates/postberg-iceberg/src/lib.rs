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

pub use goose_iceberg_catalog::Catalog as GooseCatalog;
pub use goose_iceberg_catalog::CatalogError;
pub use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
pub use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
pub use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
pub use goose_iceberg_catalog::WriteOrigin;
pub use goose_iceberg_catalog::check_managed_write;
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
pub use s3_tables::s3_tables_create_table_payload;
mod cpu;
pub use cpu::effective_cpus;
mod aimd;
pub use aimd::*;
mod aws;
mod credentials;
pub use credentials::AwsCredentials;
pub use credentials::AwsOptions;
mod catalog;
mod formats;
mod health;
mod manifest;
mod store;
pub use catalog::*;
pub use formats::*;
pub use health::*;
pub use store::*;
mod raw;
mod rest;
mod retention;
pub use raw::*;
pub use rest::*;
pub use retention::*;
