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
use std::fs::File;
use std::fs::{self};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use bytes::Bytes;
use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use reqwest::Method;
use reqwest::blocking::Client;
use reqwest::blocking::Response;
use reqwest::redirect::Policy;
use serde::Deserialize;
use sha2::Digest;
use sha2::Sha256;

use crate::AimdError;
use crate::AwsCredentials;
use crate::AwsOptions;
use crate::IcebergError;
use crate::PermitPool;
use crate::RequestSemantics;
use crate::Result;
use crate::S3AimdLimiter;
use crate::aimd::parse_retry_after;
use crate::aws;

/// An opaque validator, including any quotes supplied by S3.
pub type ETag = String;
const MAX_LIST_PREFIX_BYTES: usize = 64 << 20;
#[derive(Debug)]
pub struct PreconditionConflict;
impl std::fmt::Display for PreconditionConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("object precondition conflict")
    }
}
impl std::error::Error for PreconditionConflict {}

fn tag(b: &[u8]) -> ETag {
    hex::encode(Sha256::digest(b))
}

pub struct MemoryStore {
    root: String,
    objects: Mutex<BTreeMap<String, Bytes>>,
}
impl MemoryStore {
    pub fn new(root: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            objects: Mutex::default(),
        }
    }
    fn conditional(&self, path: &str, bytes: Vec<u8>, expected: Option<&str>) -> Result<ETag> {
        let mut objects = self.objects.lock().unwrap();
        ensure!(
            objects.get(path).map(|b| tag(b)).as_deref() == expected,
            crate::error::failure(PreconditionConflict)
        );
        let etag = tag(&bytes);
        objects.insert(path.to_owned(), bytes.into());
        Ok(etag)
    }
}
impl Default for MemoryStore {
    fn default() -> Self {
        Self::new("memory://store")
    }
}
impl Store for MemoryStore {
    fn root(&self) -> &str {
        &self.root
    }
    fn get(&self, path: &str) -> Result<Bytes> {
        self.objects
            .lock()
            .unwrap()
            .get(path)
            .cloned()
            .ok_or_raise(|| IcebergError::new("missing object"))
    }
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, ETag)>> {
        self.objects
            .lock()
            .unwrap()
            .get(path)
            .map(|b| {
                ensure!(b.len() <= limit, IcebergError::new("oversized object"));
                Ok((b.clone(), tag(b)))
            })
            .transpose()
    }
    fn put(&self, path: &str, b: Vec<u8>) -> Result<()> {
        self.objects.lock().unwrap().insert(path.into(), b.into());
        Ok(())
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<ETag> {
        self.conditional(path, b, Some(etag))
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<ETag> {
        self.conditional(path, b, None)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
    fn delete(&self, path: &str) -> Result<()> {
        self.objects.lock().unwrap().remove(path);
        Ok(())
    }
    fn delete_if_match(&self, path: &str, etag: &str) -> Result<()> {
        let mut objects = self.objects.lock().unwrap();
        ensure!(
            objects.get(path).map(|b| tag(b)).as_deref() == Some(etag),
            crate::error::failure(PreconditionConflict)
        );
        objects.remove(path);
        Ok(())
    }
}

/// Match whole URI components without normalizing object keys.
pub fn owned_path(root: &str, path: &str) -> bool {
    path.strip_prefix(root)
        .and_then(|p| p.strip_prefix('/'))
        .is_some_and(|p| {
            !p.is_empty()
                && !p.split('/').any(|v| {
                    matches!(v, "." | "..") || (root.starts_with("file://") && v.is_empty())
                })
        })
}
pub trait Store: Send + Sync {
    fn root(&self) -> &str;
    fn get(&self, path: &str) -> Result<Bytes>;
    fn get_bounded(&self, path: &str, limit: usize) -> Result<Bytes> {
        let bytes = self.get(path)?;
        ensure!(
            bytes.len() <= limit,
            IcebergError::new(format!("oversized object: {path}"))
        );
        Ok(bytes)
    }
    /// Read directly from authoritative storage, bypassing any process-local cache.
    fn get_uncached(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.get_bounded(path, limit)
    }
    /// Read an immutable position-delete or deletion-vector object.
    fn get_delete(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.get_bounded(path, limit)
    }
    fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()>;
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, ETag)>>;
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<ETag>;
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<ETag>;
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
    /// Stream keys under `prefix` without requiring an unbounded in-memory
    /// listing vector.
    fn for_each_prefix(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(String) -> Result<()>,
    ) -> Result<()> {
        for path in self.list_prefix(prefix)? {
            visit(path)?;
        }
        Ok(())
    }
    fn delete(&self, path: &str) -> Result<()>;
    /// Atomically delete `path` only if its current ETag matches `etag`.
    fn delete_if_match(&self, _path: &str, _etag: &str) -> Result<()> {
        exn::bail!(IcebergError::new("conditional delete not supported"))
    }
    fn point(
        &self,
        path: &str,
        _size: u64,
        pos: u32,
        ids: &[i32],
    ) -> Result<arrow_array::RecordBatch> {
        crate::point_read(self.get(path)?, pos, ids)
    }
    fn range(&self, path: &str, offset: usize, len: usize, size: u64) -> Result<Bytes> {
        let bytes = self.get_bounded(
            path,
            usize::try_from(size).or_raise(|| IcebergError::new("integer out of range"))?,
        )?;
        ensure!(
            bytes.len() as u64 == size && offset <= bytes.len() && len <= bytes.len() - offset,
            IcebergError::new("short object")
        );
        Ok(bytes.slice(offset..offset + len))
    }
}
/// A visible local rename is not evidence of successful storage barriers.
#[derive(Debug)]
pub struct DurabilityFailure;
impl std::fmt::Display for DurabilityFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("local durability barrier failed")
    }
}
impl std::error::Error for DurabilityFailure {}

pub(crate) fn durable_directory(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir).or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    // Also cover directories left visible by an interrupted earlier attempt.
    let absolute = dir
        .canonicalize()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    for path in absolute.ancestors() {
        File::open(path)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
            .sync_all()
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    }
    Ok(())
}
pub(crate) fn atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    install_file(path, bytes)
        .or_raise(|| DurabilityFailure)
        .or_raise(|| IcebergError::new(DurabilityFailure.to_string()))
}
#[cfg(test)]
thread_local! {
    static FAIL_PARENT_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn sync_parent(path: &Path) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_raise(|| IcebergError::new("missing parent"))?;
    #[cfg(test)]
    ensure!(
        !FAIL_PARENT_SYNC.get(),
        IcebergError::new("injected directory sync failure")
    );
    File::open(dir)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
        .sync_all()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    Ok(())
}

fn install_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_raise(|| IcebergError::new("missing parent"))?;
    if !dir.exists() {
        durable_directory(dir)?;
    }
    let mut tmp = tempfile::NamedTempFile::new_in(dir)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    tmp.write_all(bytes)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    tmp.as_file()
        .sync_all()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    tmp.persist(path)
        .or_raise(|| IcebergError::new("file persistence failed"))?;
    sync_parent(path)
}
pub struct LocalStore(String);
impl LocalStore {
    pub fn new(dir: &Path) -> Result<Self> {
        durable_directory(dir)?;
        Ok(Self(format!(
            "file://{}",
            dir.canonicalize()
                .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                .display()
        )))
    }
    // Keep the sidecar inode stable across atomic replacement and deletion.
    fn lock(&self, path: &str) -> Result<(File, std::sync::MutexGuard<'static, ()>)> {
        use std::hash::Hash;
        use std::hash::Hasher;
        static SHARDS: [Mutex<()>; 256] = [const { Mutex::new(()) }; 256];
        let target = self.path(path)?;
        let name = target
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_raise(|| IcebergError::new("missing object name"))?;
        let sidecar = target.with_file_name(format!(".{name}.lock"));
        let parent = sidecar
            .parent()
            .ok_or_raise(|| IcebergError::new("missing parent"))?;
        if !parent.exists() {
            durable_directory(parent)?;
        }
        let mut hash = std::hash::DefaultHasher::new();
        sidecar.hash(&mut hash);
        let guard = SHARDS[hash.finish() as usize % SHARDS.len()]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(sidecar)
            .or_raise(|| IcebergError::new("cannot open object lock"))?;
        file.lock()
            .or_raise(|| IcebergError::new("cannot lock object"))?;
        Ok((file, guard))
    }
    fn conditional(&self, path: &str, b: Vec<u8>, expected: Option<&str>) -> Result<ETag> {
        let _guard = self.lock(path)?;
        ensure!(
            match expected {
                None => !self
                    .path(path)?
                    .try_exists()
                    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
                Some(expected) => {
                    // Compare without buffering even if a malformed prior
                    // object is much larger than the new value.
                    let mut hash = Sha256::new();
                    let mut file = match File::open(self.path(path)?) {
                        Ok(file) => file,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            return Err(crate::error::failure(PreconditionConflict));
                        }
                        Err(e) => return Err(crate::error::failure(e)),
                    };
                    let mut buf = [0; 8192];
                    loop {
                        let n = std::io::Read::read(&mut file, &mut buf)
                            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
                        if n == 0 {
                            break;
                        }
                        hash.update(&buf[..n]);
                    }
                    hex::encode(hash.finalize()) == expected
                }
            },
            crate::error::failure(PreconditionConflict)
        );
        atomic(self.path(path)?, &b)?;
        Ok(tag(&b))
    }
    fn path<'a>(&self, path: &'a str) -> Result<&'a Path> {
        ensure!(
            path.starts_with(&format!("{}/", self.0))
                && !path.split('/').any(|p| matches!(p, "." | "..")),
            IcebergError::new("outside table")
        );
        Ok(Path::new(&path[7..]))
    }
}
pub(crate) fn read_bounded(reader: impl std::io::Read, limit: usize) -> Result<Bytes> {
    use std::io::Read;
    let mut data = vec![];
    reader
        .take(limit as u64 + 1)
        .read_to_end(&mut data)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        data.len() <= limit,
        IcebergError::new("object exceeds read limit")
    );
    Ok(data.into())
}
impl Store for LocalStore {
    fn range(&self, path: &str, offset: usize, len: usize, size: u64) -> Result<Bytes> {
        use std::io::Read;
        use std::io::Seek;
        use std::io::SeekFrom;
        let mut file =
            File::open(self.path(path)?).or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        ensure!(
            file.metadata()
                .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                .len()
                == size,
            IcebergError::new("data length mismatch")
        );
        file.seek(SeekFrom::Start(offset as u64))
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        Ok(bytes.into())
    }
    fn get_bounded(&self, path: &str, limit: usize) -> Result<Bytes> {
        read_bounded(
            File::open(self.path(path)?).or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
            limit,
        )
    }
    fn root(&self) -> &str {
        &self.0
    }
    fn get(&self, path: &str) -> Result<Bytes> {
        Ok(fs::read(self.path(path)?)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
            .into())
    }
    fn put(&self, path: &str, b: Vec<u8>) -> Result<()> {
        let _guard = self.lock(path)?;
        atomic(self.path(path)?, &b)
    }
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, ETag)>> {
        match File::open(self.path(path)?) {
            Ok(file) => {
                let b = read_bounded(file, limit)?;
                // Re-establish the rename barrier even on a retry after a
                // previous process saw a sync error on this immutable key.
                sync_parent(self.path(path)?)
                    .or_raise(|| DurabilityFailure)
                    .or_raise(|| IcebergError::new(DurabilityFailure.to_string()))?;
                let etag = tag(&b);
                Ok(Some((b, etag)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(crate::error::failure(e)),
        }
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<ETag> {
        self.conditional(path, b, Some(etag))
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<ETag> {
        self.conditional(path, b, None)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut paths = vec![];
        let mut bytes = 0usize;
        self.for_each_prefix(prefix, &mut |key| {
            bytes = bytes
                .checked_add(key.len().saturating_add(size_of::<String>()))
                .filter(|&n| n <= MAX_LIST_PREFIX_BYTES)
                .ok_or_raise(|| IcebergError::new("prefix listing exceeds memory budget"))?;
            paths.push(key);
            Ok(())
        })?;
        paths.sort();
        Ok(paths)
    }
    fn for_each_prefix(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(String) -> Result<()>,
    ) -> Result<()> {
        self.path(prefix)?;
        let mut dirs = vec![Path::new(&self.0[7..]).to_owned()];
        while let Some(dir) = dirs.pop() {
            for item in fs::read_dir(dir).or_raise(|| IcebergError::new("Iceberg I/O failed"))? {
                let item = item.or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
                if item.file_name().as_encoded_bytes().starts_with(b".") {
                    continue;
                }
                if item
                    .file_type()
                    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                    .is_dir()
                {
                    dirs.push(item.path());
                } else if item
                    .file_type()
                    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                    .is_file()
                {
                    let key = format!("file://{}", item.path().display());
                    if key.starts_with(prefix) {
                        visit(key)?;
                    }
                }
            }
        }
        Ok(())
    }
    fn delete(&self, path: &str) -> Result<()> {
        let _guard = self.lock(path)?;
        match fs::remove_file(self.path(path)?) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => Ok(result.or_raise(|| IcebergError::new("Iceberg I/O failed"))?),
        }
    }
    fn delete_if_match(&self, path: &str, etag: &str) -> Result<()> {
        let _guard = self.lock(path)?;
        let p = self.path(path)?;
        let current = match fs::read(p) {
            Ok(bytes) => tag(&bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(crate::error::failure(PreconditionConflict));
            }
            Err(e) => return Err(crate::error::failure(e)),
        };
        ensure!(current == etag, crate::error::failure(PreconditionConflict));
        fs::remove_file(p).or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        sync_parent(p)
            .or_raise(|| DurabilityFailure)
            .or_raise(|| IcebergError::new(DurabilityFailure.to_string()))?;
        Ok(())
    }
    fn point(
        &self,
        path: &str,
        _size: u64,
        pos: u32,
        ids: &[i32],
    ) -> Result<arrow_array::RecordBatch> {
        crate::point_read(
            File::open(self.path(path)?).or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
            pos,
            ids,
        )
    }
}
/// S3 request addressing style for custom or AWS S3 endpoints.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S3UrlStyle {
    /// Virtual-host style for AWS regional endpoints; path style for custom endpoints.
    #[default]
    Auto,
    /// Always use path-style addressing (`<endpoint>/<bucket>/<key>`).
    Path,
    /// Always use virtual-host-style addressing (`<scheme>://<bucket>.<host>/<key>`).
    #[serde(alias = "virtual-host", alias = "vhost")]
    VirtualHost,
}

pub struct S3Session {
    pub endpoint: Option<String>,
    pub region: String,
    pub credentials: AwsCredentials,
}

impl S3Session {
    pub fn url_with_style(&self, bucket: &str, key: &str, style: S3UrlStyle) -> String {
        let regional = format!("https://s3.{}.amazonaws.com", self.region);
        let endpoint = self
            .endpoint
            .as_deref()
            .unwrap_or_default()
            .trim_end_matches('/');
        let is_aws_default =
            endpoint.is_empty() || endpoint == "https://s3.amazonaws.com" || endpoint == regional;
        let base = match style {
            S3UrlStyle::Auto => {
                if is_aws_default {
                    format!("https://{bucket}.s3.{}.amazonaws.com", self.region)
                } else {
                    format!("{endpoint}/{bucket}")
                }
            }
            S3UrlStyle::Path => {
                if endpoint.is_empty() {
                    format!("https://s3.{}.amazonaws.com/{bucket}", self.region)
                } else {
                    format!("{endpoint}/{bucket}")
                }
            }
            S3UrlStyle::VirtualHost => {
                if is_aws_default {
                    format!("https://{bucket}.s3.{}.amazonaws.com", self.region)
                } else if let Some((scheme, rest)) = endpoint.split_once("://") {
                    format!("{scheme}://{bucket}.{rest}")
                } else {
                    format!("https://{bucket}.{endpoint}")
                }
            }
        };
        let key = key
            .split('/')
            .map(aws::encode)
            .collect::<Vec<_>>()
            .join("/");
        format!("{base}/{key}")
    }
}

pub(crate) fn parse_s3_scheme_and_bucket(uri: &str) -> Result<(&'static str, &str)> {
    let trimmed = uri.trim().trim_end_matches('/');
    let (scheme, rest) = if let Some(rest) = trimmed.strip_prefix("s3://") {
        ("s3://", rest)
    } else if let Some(rest) = trimmed.strip_prefix("s3a://") {
        ("s3a://", rest)
    } else {
        exn::bail!(IcebergError::new("expected s3:// or s3a://"));
    };
    let bucket = rest.split('/').next().unwrap_or_default();
    ensure!(
        !bucket.is_empty()
            && bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b)),
        IcebergError::new("invalid S3 bucket")
    );
    Ok((scheme, bucket))
}

// Only clones of a store may share hits: independent sessions can use
// identical S3 paths on different endpoints. All compete for one budget.
const DELETE_CACHE_BYTES: usize = 4 << 20;
static DELETE_OBJECTS: Mutex<BTreeMap<(u64, String), Bytes>> = Mutex::new(BTreeMap::new());

struct DeleteNamespace(u64);
impl DeleteNamespace {
    fn new() -> Self {
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::Ordering;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
    fn get(&self, path: &str) -> Option<Bytes> {
        if !path.ends_with(".puffin") && !path.ends_with(".parquet") {
            return None;
        }
        DELETE_OBJECTS
            .lock()
            .unwrap()
            .get(&(self.0, path.into()))
            .cloned()
    }
    fn remove(&self, path: &str) {
        DELETE_OBJECTS
            .lock()
            .unwrap()
            .remove(&(self.0, path.into()));
    }
    fn insert(&self, path: &str, data: Bytes) {
        // Include keys and a per-entry allowance so tiny blobs are bounded too.
        let cost = |key: &str, body: &Bytes| key.len() + body.len() + 256;
        let incoming = cost(path, &data);
        if incoming > DELETE_CACHE_BYTES {
            return;
        }
        let mut cache = DELETE_OBJECTS.lock().unwrap();
        let used = cache
            .iter()
            .map(|((_, key), body)| cost(key, body))
            .sum::<usize>();
        if used + incoming > DELETE_CACHE_BYTES {
            cache.clear();
        }
        cache.insert((self.0, path.into()), data);
    }
}
impl Drop for DeleteNamespace {
    fn drop(&mut self) {
        DELETE_OBJECTS
            .lock()
            .unwrap()
            .retain(|(id, _), _| *id != self.0);
    }
}

#[derive(Clone)]
pub struct S3Store {
    vectors: Arc<DeleteNamespace>,
    scheme: &'static str,
    bucket: String,
    session: Arc<Mutex<Arc<S3Session>>>,
    refresh: Arc<dyn Fn() -> Result<S3Session> + Send + Sync>,
    client: Client,
    aimd: Arc<S3AimdLimiter>,
    default_pool: PermitPool,
    url_style: S3UrlStyle,
    refresh_uses_aimd: bool,
    root: String,
}

impl S3Store {
    pub fn new(endpoint: &str, region: &str, location: &str) -> Result<Self> {
        Self::from_options(
            (!endpoint.is_empty()).then_some(endpoint),
            (!region.is_empty()).then_some(region),
            None,
            location,
        )
    }

    /// Construct an S3 store from optional endpoint, region, and AWS profile settings.
    ///
    /// When `endpoint` is `None` or empty, requests target the regional AWS S3 endpoint.
    /// When `region` is `None` or empty, the region is resolved through the standard AWS
    /// environment/profile/IMDS chain.
    pub fn from_options(
        endpoint: Option<&str>,
        region: Option<&str>,
        profile: Option<&str>,
        location: &str,
    ) -> Result<Self> {
        Self::from_aws_options(
            endpoint,
            location,
            AwsOptions {
                region: region
                    .map(str::trim)
                    .filter(|r| !r.is_empty())
                    .map(str::to_owned),
                profile: profile
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(str::to_owned),
                ..Default::default()
            },
        )
    }

    /// Use a caller-scoped credential source without changing process environment.
    pub fn from_aws_options(
        endpoint: Option<&str>,
        location: &str,
        options: AwsOptions,
    ) -> Result<Self> {
        let endpoint = endpoint
            .map(str::trim)
            .filter(|e| !e.is_empty())
            .map(str::to_owned);
        let refresh = move || {
            let (region, credentials) = options.resolve()?;
            Ok(S3Session {
                endpoint: endpoint.clone(),
                region,
                credentials,
            })
        };
        Self::with_refresh(location, refresh()?, refresh)
    }

    pub fn with_refresh(
        location: &str,
        session: S3Session,
        refresh: impl Fn() -> Result<S3Session> + Send + Sync + 'static,
    ) -> Result<Self> {
        let root = location.trim().trim_end_matches('/').to_string();
        let (scheme, name) = parse_s3_scheme_and_bucket(&root)?;
        Ok(Self {
            vectors: Arc::new(DeleteNamespace::new()),
            scheme,
            bucket: name.into(),
            session: Arc::new(Mutex::new(Arc::new(session))),
            refresh: Arc::new(refresh),
            client: Client::builder()
                .redirect(Policy::none())
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?,
            aimd: Arc::new(S3AimdLimiter::default()),
            default_pool: PermitPool::DataPut,
            url_style: S3UrlStyle::Auto,
            refresh_uses_aimd: false,
            root,
        })
    }

    /// Override the S3 URL addressing style (`Auto`, `Path`, or `VirtualHost`).
    pub fn with_url_style(mut self, url_style: S3UrlStyle) -> Self {
        self.url_style = url_style;
        self
    }

    /// Attach a shared [`S3AimdLimiter`] to this store.
    pub fn with_aimd(mut self, aimd: Arc<S3AimdLimiter>) -> Self {
        self.aimd = aimd;
        self
    }

    /// Mark that the credential-refresh closure already runs under the same
    /// [`S3AimdLimiter`] `PermitPool::Control` budget so [`Self::session`] does
    /// not reentrantly acquire a second outer `Control` permit and self-deadlock
    /// when `control_initial_limit == 1` or under concurrent STS refreshes.
    pub(crate) fn with_aimd_managed_refresh(mut self) -> Self {
        self.refresh_uses_aimd = true;
        self
    }

    /// Override the default permit pool for ordinary reads/writes on this store
    /// (for example [`PermitPool::Control`] on a dedicated checkpoint store).
    pub fn with_default_pool(mut self, pool: PermitPool) -> Self {
        self.default_pool = pool;
        self
    }

    pub fn aimd(&self) -> &Arc<S3AimdLimiter> {
        &self.aimd
    }

    /// Perform an unconditional PUT on the isolated [`PermitPool::Control`]
    /// pool (e.g. nested/checkpoint objects) with idempotent retry.
    pub fn put_control(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        self.request(
            Method::PUT,
            path,
            Some(Bytes::from(bytes)),
            None,
            None,
            PermitPool::Control,
            RequestSemantics::Idempotent,
        )?;
        Ok(())
    }

    // A compaction worker may race ingestion. Refresh once per rejected session,
    // acquire a Control permit so DataPut throttling cannot starve refresh,
    // and release the lock before sending any object requests.
    fn session(
        &self,
        rejected: Option<&Arc<S3Session>>,
        deadline: Instant,
    ) -> Result<Arc<S3Session>> {
        let mut current = self.session.lock().unwrap();
        if current.credentials.expiring() || rejected.is_some_and(|old| Arc::ptr_eq(old, &current))
        {
            if self.refresh_uses_aimd {
                let refreshed = (self.refresh)()?;
                *current = Arc::new(refreshed);
            } else {
                let permit = self.aimd.acquire_with_deadline(
                    PermitPool::Control,
                    RequestSemantics::Idempotent,
                    deadline,
                )?;
                match (self.refresh)() {
                    Ok(refreshed) => {
                        permit.record_success();
                        *current = Arc::new(refreshed);
                    }
                    Err(err) => {
                        permit.release();
                        return Err(err);
                    }
                }
            }
        }
        Ok(current.clone())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal HTTP signing helper passes explicit request parameters without extra wrapper allocation"
    )]
    fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Bytes>,
        header: Option<(&str, &str)>,
        query: Option<&str>,
        pool: PermitPool,
        semantics: RequestSemantics,
    ) -> Result<Response> {
        ensure!(
            path.starts_with(&format!("{}/", self.root))
                && !path.split('/').any(|part| matches!(part, "." | "..")),
            IcebergError::new("outside table")
        );
        if method == Method::PUT {
            self.vectors.remove(path);
        }
        let bucket_prefix = format!("{}{}/", self.scheme, self.bucket);
        let key = path
            .strip_prefix(&bucket_prefix)
            .ok_or_raise(|| IcebergError::new("outside table"))?;
        let deadline = self.aimd.deadline();
        let mut session = self.session(None, deadline)?;
        let mut auth_refreshed = false;
        let mut attempt = 0usize;
        loop {
            let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
            let remaining = self.aimd.remaining(deadline);
            if remaining.is_zero() {
                permit.record_timeout();
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool,
                    semantics,
                    detail: format!("S3 {method} {path}"),
                }));
            }
            let mut url = session.url_with_style(
                &self.bucket,
                if query.is_some() { "" } else { key },
                self.url_style,
            );
            if let Some(q) = query {
                url.push('?');
                url.push_str(q);
            }
            let mut r = self.client.request(method.clone(), url).timeout(remaining);
            if let Some(bytes) = &body {
                r = r.body(bytes.clone());
            }
            if let Some((name, value)) = header {
                r = r.header(name, value);
            }
            let mut req = r
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
            aws::sign(&mut req, &session.credentials, &session.region, "s3")?;
            let response = match self.client.execute(req) {
                Ok(resp) => resp,
                Err(err) => {
                    if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                        permit.record_timeout();
                        return Err(crate::error::transport_failure(
                            AimdError::DeadlineExceeded {
                                pool,
                                semantics,
                                detail: format!("S3 {method} {path}: {err}"),
                            },
                            err,
                        ));
                    }
                    permit.release();
                    if semantics == RequestSemantics::UnknownOutcome {
                        return Err(crate::error::transport_failure(
                            AimdError::UnknownOutcome {
                                pool,
                                status: None,
                                detail: format!("S3 {method} {path}: {err}"),
                            },
                            err,
                        ));
                    }
                    if attempt < self.aimd.config().max_idempotent_retries {
                        let backoff = self.aimd.backoff_duration(attempt, None);
                        let remaining = self.aimd.remaining(deadline);
                        if remaining.is_zero() || backoff >= remaining {
                            self.aimd.record_timeout_counter(pool);
                            return Err(crate::error::transport_failure(
                                AimdError::DeadlineExceeded {
                                    pool,
                                    semantics,
                                    detail: format!("S3 {method} {path} transport retry: {err}"),
                                },
                                err,
                            ));
                        }
                        if !self.aimd.sleep_backoff(backoff) {
                            return Err(crate::error::failure(err));
                        }
                        attempt += 1;
                        continue;
                    }
                    return Err(crate::error::failure(err));
                }
            };
            let status = response.status();
            let code = status.as_u16();
            if S3AimdLimiter::is_throttle_status(code) {
                let retry_after = parse_retry_after(&response);
                drop(response);
                // Always release the permit before sleeping backoff (RFC §4.5).
                let backoff = permit.record_throttle(attempt, retry_after);
                if semantics == RequestSemantics::UnknownOutcome {
                    return Err(crate::error::failure(AimdError::UnknownOutcome {
                        pool,
                        status: Some(code),
                        detail: format!("S3 {method} {path} throttled with HTTP {code}"),
                    }));
                }
                if attempt >= self.aimd.config().max_idempotent_retries {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                let remaining = self.aimd.remaining(deadline);
                if remaining.is_zero() || backoff >= remaining {
                    self.aimd.record_timeout_counter(pool);
                    return Err(crate::error::failure(AimdError::DeadlineExceeded {
                        pool,
                        semantics,
                        detail: format!("S3 {method} {path} backoff after HTTP {code}"),
                    }));
                }
                if !self.aimd.sleep_backoff(backoff) {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                attempt += 1;
                continue;
            }
            if code == 403 && !auth_refreshed {
                drop(response);
                // Release the request permit before refreshing credentials on Control.
                permit.release();
                session = self.session(Some(&session), deadline)?;
                auth_refreshed = true;
                continue;
            }
            if matches!(code, 409 | 412)
                && matches!(method, Method::PUT | Method::DELETE)
                && matches!(header, Some(("if-match" | "if-none-match", _)))
            {
                permit.release();
                return Err(crate::error::failure(PreconditionConflict));
            }
            if code == 404
                && matches!(method, Method::PUT | Method::DELETE)
                && matches!(header, Some(("if-match", _)))
            {
                let body = read_bounded(response, 64 << 10).unwrap_or_default();
                permit.release();
                if body.is_empty()
                    || body
                        .windows(b"<Code>NoSuchKey</Code>".len())
                        .any(|w| w == b"<Code>NoSuchKey</Code>")
                {
                    return Err(crate::error::failure(PreconditionConflict));
                }
                exn::bail!(IcebergError::new(format!(
                    "S3 request for {path} failed: {status}"
                )));
            }
            let expected = match (&method, header) {
                (&Method::GET, Some(("range", _))) => 206,
                (&Method::DELETE, _) => 204,
                _ => 200,
            };
            if code == expected
                || (code == 404 && method == Method::GET && query.is_none())
                || (method == Method::DELETE && (code == 200 || (code == 404 && header.is_none())))
            {
                permit.record_success();
                return Ok(response);
            }
            permit.release();
            if semantics == RequestSemantics::UnknownOutcome && status.is_server_error() {
                return Err(crate::error::failure(AimdError::UnknownOutcome {
                    pool,
                    status: Some(code),
                    detail: format!("S3 request for {path} failed: {status}"),
                }));
            }
            exn::bail!(IcebergError::new(format!(
                "S3 request for {path} failed: {status}"
            )));
        }
    }
}

fn strong_tag(value: &str) -> Result<ETag> {
    let opaque = value
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or_raise(|| IcebergError::new("expected quoted strong S3 ETag"))?;
    ensure!(
        opaque
            .bytes()
            .all(|b| b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80),
        IcebergError::new("invalid strong S3 ETag")
    );
    Ok(value.to_owned())
}
fn etag(r: &Response) -> Result<ETag> {
    strong_tag(
        r.headers()
            .get("etag")
            .ok_or_raise(|| IcebergError::new("missing S3 ETag"))?
            .to_str()
            .or_raise(|| IcebergError::new("invalid header text"))?,
    )
}
fn decode_key(key: &str) -> Result<String> {
    let mut out = Vec::with_capacity(key.len());
    let mut bytes = key.as_bytes().iter().copied();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let pair = [
                bytes
                    .next()
                    .ok_or_raise(|| IcebergError::new("short escape"))?,
                bytes
                    .next()
                    .ok_or_raise(|| IcebergError::new("short escape"))?,
            ];
            out.push(
                u8::from_str_radix(
                    std::str::from_utf8(&pair).or_raise(|| IcebergError::new("invalid UTF-8"))?,
                    16,
                )
                .or_raise(|| IcebergError::new("invalid integer"))?,
            );
        } else {
            out.push(b)
        }
    }
    String::from_utf8(out).or_raise(|| IcebergError::new("invalid UTF-8"))
}

impl S3Store {
    fn read_object(&self, path: &str, limit: usize, delete: bool, cached: bool) -> Result<Bytes> {
        if cached && let Some(bytes) = self.vectors.get(path) {
            ensure!(
                bytes.len() <= limit,
                IcebergError::new("oversized cached object")
            );
            return Ok(bytes);
        }
        let response = self.request(
            Method::GET,
            path,
            None,
            None,
            None,
            self.default_pool,
            RequestSemantics::Idempotent,
        )?;
        if !cached && response.status() == 404 {
            self.vectors.remove(path);
        }
        let response = response
            .error_for_status()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
        ensure!(
            response.content_length().is_none_or(|n| n <= limit as u64),
            IcebergError::new("oversized S3 object")
        );
        let mut bytes = read_bounded(response, limit)?;
        // Share small immutable wire bodies across point reads and scans.
        // Never retain the read buffer's spare capacity or decoded masks.
        if delete && bytes.len() <= DELETE_CACHE_BYTES {
            bytes = Bytes::copy_from_slice(&bytes);
            self.vectors.insert(path, bytes.clone());
        }
        Ok(bytes)
    }
}
impl Store for S3Store {
    fn get_bounded(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.read_object(path, limit, false, true)
    }
    fn get_uncached(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.read_object(path, limit, false, false)
    }
    fn get_delete(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.read_object(path, limit, true, true)
    }
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, ETag)>> {
        let r = self.request(
            Method::GET,
            path,
            None,
            None,
            None,
            PermitPool::Control,
            RequestSemantics::Idempotent,
        )?;
        if r.status() == 404 {
            return Ok(None);
        }
        let tag = etag(&r)?;
        Ok(Some((read_bounded(r, limit)?, tag)))
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, expected: &str) -> Result<ETag> {
        strong_tag(expected)?;
        etag(&self.request(
            Method::PUT,
            path,
            Some(b.into()),
            Some(("if-match", expected)),
            None,
            PermitPool::Control,
            RequestSemantics::UnknownOutcome,
        )?)
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<ETag> {
        etag(&self.request(
            Method::PUT,
            path,
            Some(b.into()),
            Some(("if-none-match", "*")),
            None,
            PermitPool::Control,
            RequestSemantics::UnknownOutcome,
        )?)
    }
    fn delete(&self, path: &str) -> Result<()> {
        self.request(
            Method::DELETE,
            path,
            None,
            None,
            None,
            self.default_pool,
            RequestSemantics::Idempotent,
        )?;
        self.vectors.remove(path);
        Ok(())
    }
    fn delete_if_match(&self, path: &str, expected: &str) -> Result<()> {
        strong_tag(expected)?;
        self.request(
            Method::DELETE,
            path,
            None,
            Some(("if-match", expected)),
            None,
            PermitPool::Control,
            RequestSemantics::UnknownOutcome,
        )?;
        self.vectors.remove(path);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = vec![];
        let mut bytes = 0usize;
        self.for_each_prefix(prefix, &mut |path| {
            bytes = bytes
                .checked_add(path.len().saturating_add(size_of::<String>()))
                .filter(|&n| n <= MAX_LIST_PREFIX_BYTES)
                .ok_or_raise(|| IcebergError::new("S3 prefix listing exceeds memory budget"))?;
            out.push(path);
            Ok(())
        })?;
        Ok(out)
    }
    fn for_each_prefix(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(String) -> Result<()>,
    ) -> Result<()> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Page {
            #[serde(default)]
            contents: Vec<Object>,
            is_truncated: bool,
            next_continuation_token: Option<String>,
        }
        #[derive(Deserialize)]
        struct Object {
            #[serde(rename = "Key")]
            key: String,
        }
        let base = format!("{}{}/", self.scheme, self.bucket);
        let key = prefix
            .strip_prefix(&base)
            .ok_or_raise(|| IcebergError::new("wrong S3 bucket"))?;
        let mut seen = std::collections::BTreeSet::new();
        let mut token = String::new();
        loop {
            let query = format!(
                "encoding-type=url&list-type=2&prefix={}{}",
                aws::encode(key),
                token
            );
            let r = self.request(
                Method::GET,
                prefix,
                None,
                None,
                Some(&query),
                self.default_pool,
                RequestSemantics::Idempotent,
            )?;
            let page: Page = quick_xml::de::from_str(
                &r.text()
                    .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?,
            )
            .or_raise(|| IcebergError::new("invalid XML"))?;
            for item in page.contents {
                let decoded = decode_key(&item.key)?;
                ensure!(
                    decoded.starts_with(key),
                    IcebergError::new("S3 returned key outside prefix")
                );
                visit(format!("{base}{decoded}"))?;
            }
            if !page.is_truncated {
                return Ok(());
            }
            let next = format!(
                "&continuation-token={}",
                aws::encode(
                    &page
                        .next_continuation_token
                        .ok_or_raise(|| IcebergError::new("missing S3 continuation"))?
                )
            );
            ensure!(
                seen.insert(next.clone()),
                IcebergError::new("stalled S3 listing")
            );
            token = next;
        }
    }
    fn point(
        &self,
        path: &str,
        size: u64,
        pos: u32,
        ids: &[i32],
    ) -> Result<arrow_array::RecordBatch> {
        crate::point_read(
            RangeObject {
                store: self.clone(),
                path: path.into(),
                size,
            },
            pos,
            ids,
        )
    }
    fn root(&self) -> &str {
        &self.root
    }
    fn get(&self, path: &str) -> Result<Bytes> {
        if let Some(bytes) = self.vectors.get(path) {
            return Ok(bytes);
        }
        self.request(
            Method::GET,
            path,
            None,
            None,
            None,
            self.default_pool,
            RequestSemantics::Idempotent,
        )?
        .error_for_status()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
        .bytes()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))
    }
    fn range(&self, path: &str, offset: usize, len: usize, size: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        if let Some(b) = self.vectors.get(path) {
            ensure!(
                b.len() as u64 == size && offset <= b.len() && len <= b.len() - offset,
                IcebergError::new("short cached range")
            );
            return Ok(b.slice(offset..offset + len));
        }
        let end = offset
            .checked_add(len - 1)
            .ok_or_raise(|| IcebergError::new("range overflow"))?;
        ensure!(
            (end as u64) < size,
            IcebergError::new("range outside object")
        );
        let response = self.request(
            Method::GET,
            path,
            None,
            Some(("range", &format!("bytes={offset}-{end}"))),
            None,
            self.default_pool,
            RequestSemantics::Idempotent,
        )?;
        ensure!(
            response.status() == 206,
            IcebergError::new("range unsupported")
        );
        let expected = format!("bytes {offset}-{end}/{size}");
        let mut ranges = response.headers().get_all("content-range").iter();
        ensure!(
            ranges
                .next()
                .is_some_and(|v| v.as_bytes() == expected.as_bytes())
                && ranges.next().is_none(),
            IcebergError::new("invalid S3 Content-Range")
        );
        let data = read_bounded(response, len)?;
        ensure!(data.len() == len, IcebergError::new("short S3 range"));
        Ok(data)
    }
    fn put(&self, path: &str, b: Vec<u8>) -> Result<()> {
        let cacheable = path.ends_with(".puffin") && b.len() <= DELETE_CACHE_BYTES;
        // A short Vec may have arbitrarily large spare capacity.
        let data = if cacheable {
            Bytes::from(b.into_boxed_slice())
        } else {
            Bytes::from(b)
        };
        self.request(
            Method::PUT,
            path,
            Some(data.clone()),
            None,
            None,
            self.default_pool,
            RequestSemantics::Idempotent,
        )?;
        if cacheable {
            self.vectors.insert(path, data);
        }
        Ok(())
    }
}

#[test]
fn puffin_cache_is_bounded_across_destinations() -> Result<()> {
    let mut stores = Vec::new();
    let retained = || {
        DELETE_OBJECTS
            .lock()
            .unwrap()
            .values()
            .map(Bytes::len)
            .sum::<usize>()
    };
    for i in 0..64 {
        let store = S3Store::with_refresh(
            &format!("s3://test/table{i}"),
            S3Session {
                endpoint: None,
                region: "us-east-1".into(),
                credentials: AwsCredentials {
                    access_key_id: "a".into(),
                    secret_access_key: "s".into(),
                    session_token: None,
                    expiration_ms: None,
                },
            },
            || exn::bail!(IcebergError::new("unexpected refresh")),
        )?;
        let ext = if i % 2 == 0 { "puffin" } else { "parquet" };
        let path = format!("{}/mask.{ext}", store.root());
        store.vectors.insert(&path, vec![i; 128 << 10].into());
        assert_eq!(store.get(&path)?[0], i);
        assert!(retained() <= DELETE_CACHE_BYTES);
        stores.push(store);
    }
    assert!(
        stores[0]
            .vectors
            .get("s3://test/table0/mask.puffin")
            .is_none()
    );
    let last = stores.last().unwrap().clone();
    drop(stores);
    assert_eq!(retained(), 128 << 10);
    drop(last);
    assert_eq!(retained(), 0);
    Ok(())
}

#[test]
fn s3_addresses() {
    let mut session = S3Session {
        endpoint: None,
        region: "us-east-1".into(),
        credentials: AwsCredentials {
            access_key_id: String::new(),
            secret_access_key: String::new(),
            session_token: None,
            expiration_ms: None,
        },
    };
    assert_eq!(
        session.url_with_style("bucket", "data/a +%.parquet", S3UrlStyle::Auto),
        "https://bucket.s3.us-east-1.amazonaws.com/data/a%20%2B%25.parquet"
    );
    session.endpoint = Some("http://localhost:9000/".into());
    assert_eq!(
        session.url_with_style("bucket", "data/a", S3UrlStyle::Auto),
        "http://localhost:9000/bucket/data/a"
    );
    assert_eq!(
        session.url_with_style("bucket", "data/a", S3UrlStyle::VirtualHost),
        "http://bucket.localhost:9000/data/a"
    );
    session.endpoint = None;
    assert_eq!(
        session.url_with_style("bucket", "data/a", S3UrlStyle::Path),
        "https://s3.us-east-1.amazonaws.com/bucket/data/a"
    );
    assert_eq!(
        parse_s3_scheme_and_bucket("s3a://my-bucket/warehouse").unwrap(),
        ("s3a://", "my-bucket")
    );
}

/// Parquet can fetch the footer and projected column chunks independently.
#[derive(Clone)]
struct RangeObject {
    store: S3Store,
    path: String,
    size: u64,
}
impl parquet::file::reader::Length for RangeObject {
    fn len(&self) -> u64 {
        self.size
    }
}
struct OffsetReader(RangeObject, u64);
impl std::io::Read for OffsetReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = buf.len().min(self.0.size.saturating_sub(self.1) as usize);
        if n == 0 {
            return Ok(0);
        }
        let chunk = self
            .0
            .store
            .range(&self.0.path, self.1 as usize, n, self.0.size)
            .map_err(std::io::Error::other)?;
        buf[..n].copy_from_slice(&chunk);
        self.1 += n as u64;
        Ok(n)
    }
}
impl parquet::file::reader::ChunkReader for RangeObject {
    type T = std::io::BufReader<OffsetReader>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(std::io::BufReader::with_capacity(
            65536,
            OffsetReader(self.clone(), start),
        ))
    }
    fn get_bytes(&self, start: u64, len: usize) -> parquet::errors::Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.store
            .range(&self.path, start as usize, len, self.size)
            .map_err(|e| parquet::errors::ParquetError::External(e.into()))
    }
}

#[test]
fn visible_immutable_rename_requires_parent_sync_on_retry() -> Result<()> {
    let dir = tempfile::tempdir().or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let store = LocalStore::new(dir.path())?;
    let key = format!("{}/dict/delta.bin", store.root());
    FAIL_PARENT_SYNC.set(true);
    let err = store.put_if_none_match(&key, vec![42]).unwrap_err();
    assert!(crate::find_error::<DurabilityFailure>(&err).is_some());
    assert_eq!(
        fs::read(store.path(&key)?).or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
        [42]
    );
    drop(store);

    let retry = LocalStore::new(dir.path())?;
    let conflict = retry.put_if_none_match(&key, vec![42]).unwrap_err();
    assert!(crate::find_error::<PreconditionConflict>(&conflict).is_some());
    let err = retry.get_with_etag(&key, 1).unwrap_err();
    assert!(crate::find_error::<DurabilityFailure>(&err).is_some());
    FAIL_PARENT_SYNC.set(false);
    assert_eq!(retry.get_with_etag(&key, 1)?.unwrap().0.as_ref(), &[42]);
    Ok(())
}

#[test]
fn conditional_create_replace_list_and_delete() -> Result<()> {
    let dir = tempfile::tempdir().or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let stores: [&dyn Store; 2] = [&MemoryStore::default(), &LocalStore::new(dir.path())?];
    for store in stores {
        let prefix = format!("{}/checkpoint/", store.root());
        let key = format!("{prefix}root.json");
        assert!(store.get_with_etag(&key, 4095)?.is_none());
        let first = store.put_if_none_match(&key, vec![1])?;
        let conflict = store.put_if_none_match(&key, vec![2]).unwrap_err();
        assert!(crate::find_error::<PreconditionConflict>(&conflict).is_some());
        let second = store.put_if_match(&key, vec![2], &first)?;
        assert_ne!(first, second);
        assert!(
            crate::find_error::<PreconditionConflict>(
                &store.put_if_match(&key, vec![3], &first).unwrap_err()
            )
            .is_some()
        );
        assert_eq!(
            store.get_with_etag(&key, 4095)?,
            Some((Bytes::from_static(&[2]), second))
        );
        assert_eq!(store.list_prefix(&prefix)?, std::slice::from_ref(&key));
        store.delete(&key)?;
        assert!(store.list_prefix(&prefix)?.is_empty());
    }
    Ok(())
}

#[test]
fn strong_validators_and_single_decode() -> Result<()> {
    for tag in ["", "*", "W/\"weak\"", "etag", "a,b", "\"a"] {
        assert!(strong_tag(tag).is_err())
    }
    for tag in ["\"etag\"", "\"a,b\"", "\"\""] {
        assert_eq!(strong_tag(tag)?, tag)
    }
    assert_eq!(decode_key("x+%25%2F%01%2520")?, "x+%/\x01%20");
    assert!(decode_key("%ZZ").is_err());
    Ok(())
}

#[test]
fn local_cas_has_one_winner_and_keeps_sidecar() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let a = LocalStore::new(dir.path())?;
    let b = LocalStore::new(dir.path())?;
    let prefix = format!("{}/state/", a.root());
    let key = format!("{prefix}root.json");
    let tag = a.put_if_none_match(&key, vec![0])?;
    let barrier = std::sync::Barrier::new(2);
    let (x, y) = std::thread::scope(|s| {
        let worker = s.spawn(|| {
            barrier.wait();
            a.put_if_match(&key, vec![1], &tag)
        });
        barrier.wait();
        let y = b.put_if_match(&key, vec![2], &tag);
        (worker.join().unwrap(), y)
    });
    assert_ne!(x.is_ok(), y.is_ok());
    let conflict = x.err().or_else(|| y.err()).unwrap();
    assert!(crate::find_error::<PreconditionConflict>(&conflict).is_some());
    fs::write(dir.path().join("state/.tmp"), [0]).unwrap();
    assert_eq!(a.list_prefix(&prefix)?, std::slice::from_ref(&key));
    a.delete(&key)?;
    assert!(dir.path().join("state/.root.json.lock").is_file());
    assert!(a.list_prefix(&prefix)?.is_empty());
    Ok(())
}
