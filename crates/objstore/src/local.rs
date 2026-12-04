//! Directory-backed object store.
//!
//! # On-disk layout
//!
//! Every object is one file below `<root>/objects`. The key is split on `/`
//! and each component is percent-encoded, so a key can never escape the root
//! (`.`, `..`, `/`, `%`, `!` and other unsafe bytes all have distinct
//! encodings). Very long components are replaced by a 128-bit hash with a
//! reserved prefix; the original key is stored in the file header, so listing
//! still returns it.
//!
//! The file contains a small binary header (magic, write version, body length,
//! content hash and original key) followed by the body. Because the body and
//! metadata are one file, a rename is the only commit point.
//!
//! # Atomicity and the single-process limitation
//!
//! Normal writes and compare-and-swap writes build a complete temporary file,
//! `fsync` it, and atomically rename it over the destination. `put_if_absent`
//! uses an atomic create-if-absent hard link (the filesystem-level equivalent
//! of `O_CREAT|O_EXCL`), so a collision can never overwrite an existing file.
//!
//! Conditional writes are serialized by one mutex per canonical root, shared by
//! every [`LocalStore`] opened on that root in this process. There is **no
//! cross-process locking**: two processes opening the same directory can race
//! on `put_if_match`. Use one writer process per root, or use [`crate::S3Store`]
//! when cross-process compare-and-swap is required.
//!
//! Etags are derived from the persisted write version and content hash, so they
//! survive a restart and are stable while an object is unchanged.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
use async_trait::async_trait;

use crate::util::{content_hash, etag_for};

const MAGIC: &[u8; 8] = b"AGBOBJ01";
const FIXED_HEADER_LEN: usize = 44;
const MAX_HEADER_KEY_LEN: usize = 16 * 1024 * 1024;
const MAX_ENCODED_COMPONENT_LEN: usize = 200;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct Header {
    key: String,
    version: u64,
    data_len: u64,
    hash: u128,
    data_offset: u64,
}

impl Header {
    fn into_meta(self) -> ObjectMeta {
        ObjectMeta {
            key: self.key,
            size: self.data_len,
            etag: etag_for(self.version, self.hash),
        }
    }
}

/// A restartable, directory-backed store.
#[derive(Clone)]
pub struct LocalStore {
    root: PathBuf,
    lock: Arc<Mutex<()>>,
}

impl LocalStore {
    /// Opens (creating if necessary) a store rooted at `root`.
    pub fn open(root: impl AsRef<Path>) -> StoreResult<Self> {
        let requested = root.as_ref();
        fs::create_dir_all(requested).map_err(io_error)?;
        let root = fs::canonicalize(requested).map_err(io_error)?;
        fs::create_dir_all(root.join("objects")).map_err(io_error)?;
        fs::create_dir_all(root.join("tmp")).map_err(io_error)?;
        let lock = shared_root_lock(&root);
        Ok(Self { root, lock })
    }

    /// Returns the canonical root directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn lock(&self) -> MutexGuard<'_, ()> {
        match self.lock.lock() {
            Ok(guard) => guard,
            // A panic while holding the lock cannot leave the filesystem in a
            // half-written state (all commits are renames), so recovering the
            // guard is safe and avoids panicking the caller.
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn object_path(&self, key: &str) -> StoreResult<PathBuf> {
        if key.is_empty() {
            return Err(StoreError::Other("object key must not be empty".to_owned()));
        }

        let mut components: Vec<String> = key.split('/').map(encode_component).collect();
        if let Some(last) = components.last_mut() {
            last.push_str(".obj");
        }

        let mut path = self.root.join("objects");
        for component in components {
            // Encoded components contain no separators, so `push` cannot
            // discard the path prefix.
            path.push(component);
        }
        Ok(path)
    }

    fn write_temp(&self, bytes: &[u8]) -> StoreResult<PathBuf> {
        let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = self
            .root
            .join("tmp")
            .join(format!("{}-{nanos}-{nonce}.tmp", std::process::id()));

        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(io_error)?;

        let result = file.write_all(bytes).and_then(|()| file.sync_all());
        drop(file);
        if let Err(error) = result {
            let _ = fs::remove_file(&path);
            return Err(io_error(error));
        }
        Ok(path)
    }

    fn commit_replace(&self, temp: &Path, final_path: &Path) -> StoreResult<()> {
        if let Some(parent) = final_path.parent()
            && let Err(error) = fs::create_dir_all(parent)
        {
            let _ = fs::remove_file(temp);
            return Err(io_error(error));
        }
        if let Err(error) = fs::rename(temp, final_path) {
            let _ = fs::remove_file(temp);
            return Err(io_error(error));
        }
        sync_parent(final_path);
        Ok(())
    }

    fn commit_absent(&self, temp: &Path, final_path: &Path) -> StoreResult<bool> {
        if let Some(parent) = final_path.parent()
            && let Err(error) = fs::create_dir_all(parent)
        {
            let _ = fs::remove_file(temp);
            return Err(io_error(error));
        }
        match fs::hard_link(temp, final_path) {
            Ok(()) => {
                let _ = fs::remove_file(temp);
                sync_parent(final_path);
                Ok(true)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let _ = fs::remove_file(temp);
                Ok(false)
            }
            Err(error) => {
                let _ = fs::remove_file(temp);
                Err(io_error(error))
            }
        }
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        let _guard = self.lock();
        let path = self.object_path(key)?;
        let Some(header) = read_header(&path)? else {
            return Ok(None);
        };
        if header.key != key {
            return Err(collision_error(key, &header.key));
        }

        let mut file = File::open(&path).map_err(io_error)?;
        file.seek(SeekFrom::Start(header.data_offset))
            .map_err(io_error)?;
        let len = usize::try_from(header.data_len)
            .map_err(|_| corrupt_error(&path, "object length does not fit in memory"))?;
        let mut data = vec![0u8; len];
        file.read_exact(&mut data).map_err(io_error)?;

        Ok(Some(Object {
            meta: header.into_meta(),
            data,
        }))
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        if start > end {
            return Err(StoreError::Other(format!(
                "invalid range for {key}: start {start} > end {end}"
            )));
        }

        let _guard = self.lock();
        let path = self.object_path(key)?;
        let Some(header) = read_header(&path)? else {
            return Ok(None);
        };
        if header.key != key {
            return Err(collision_error(key, &header.key));
        }
        if start >= header.data_len {
            return Ok(Some(Vec::new()));
        }

        let end = end.min(header.data_len);
        let len = usize::try_from(end - start)
            .map_err(|_| corrupt_error(&path, "range length does not fit in memory"))?;
        let offset = header
            .data_offset
            .checked_add(start)
            .ok_or_else(|| corrupt_error(&path, "range offset overflow"))?;
        let mut file = File::open(&path).map_err(io_error)?;
        file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
        let mut data = vec![0u8; len];
        file.read_exact(&mut data).map_err(io_error)?;
        Ok(Some(data))
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        let _guard = self.lock();
        let path = self.object_path(key)?;

        if let Some(existing) = read_header(&path)? {
            if existing.key != key {
                return Err(collision_error(key, &existing.key));
            }
            return Ok(PutOutcome::PreconditionFailed);
        }

        let meta = meta_for(key, &data, 1);
        let bytes = encode_object(key, &data, 1);
        let temp = self.write_temp(&bytes)?;
        if self.commit_absent(&temp, &path)? {
            Ok(PutOutcome::Stored(meta))
        } else {
            Ok(PutOutcome::PreconditionFailed)
        }
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        let _guard = self.lock();
        let path = self.object_path(key)?;

        let Some(existing) = read_header(&path)? else {
            return Ok(PutOutcome::PreconditionFailed);
        };
        if existing.key != key {
            return Err(collision_error(key, &existing.key));
        }
        if etag_for(existing.version, existing.hash) != etag {
            return Ok(PutOutcome::PreconditionFailed);
        }

        let version = existing.version.saturating_add(1);
        let meta = meta_for(key, &data, version);
        let bytes = encode_object(key, &data, version);
        let temp = self.write_temp(&bytes)?;
        self.commit_replace(&temp, &path)?;
        Ok(PutOutcome::Stored(meta))
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        let _guard = self.lock();
        let path = self.object_path(key)?;

        let version = match read_header(&path)? {
            Some(existing) => {
                if existing.key != key {
                    return Err(collision_error(key, &existing.key));
                }
                existing.version.saturating_add(1)
            }
            None => 1,
        };

        let meta = meta_for(key, &data, version);
        let bytes = encode_object(key, &data, version);
        let temp = self.write_temp(&bytes)?;
        self.commit_replace(&temp, &path)?;
        Ok(meta)
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        let _guard = self.lock();
        let mut files = Vec::new();
        collect_object_files(&self.root.join("objects"), &mut files)?;

        let mut metas = Vec::with_capacity(files.len());
        for path in files {
            if let Some(header) = read_header(&path)?
                && header.key.starts_with(prefix)
            {
                metas.push(header.into_meta());
            }
        }
        // The trait leaves ordering unspecified, but a stable lexicographic
        // order is useful for replay and is what this adapter documents.
        metas.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(metas)
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        let _guard = self.lock();
        let path = self.object_path(key)?;
        match fs::remove_file(&path) {
            Ok(()) => {
                sync_parent(&path);
                Ok(())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_error(error)),
        }
    }
}

fn encode_object(key: &str, data: &[u8], version: u64) -> Vec<u8> {
    let key_bytes = key.as_bytes();
    let hash = content_hash(data);
    let mut bytes = Vec::with_capacity(FIXED_HEADER_LEN + key_bytes.len() + data.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&version.to_be_bytes());
    bytes.extend_from_slice(&(data.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&hash.to_be_bytes());
    bytes.extend_from_slice(&(key_bytes.len() as u32).to_be_bytes());
    bytes.extend_from_slice(key_bytes);
    bytes.extend_from_slice(data);
    bytes
}

fn meta_for(key: &str, data: &[u8], version: u64) -> ObjectMeta {
    ObjectMeta {
        key: key.to_owned(),
        size: data.len() as u64,
        etag: etag_for(version, content_hash(data)),
    }
}

fn read_header(path: &Path) -> StoreResult<Option<Header>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(error)),
    };

    let mut fixed = [0u8; FIXED_HEADER_LEN];
    if let Err(error) = file.read_exact(&mut fixed) {
        return Err(corrupt_error(path, &format!("truncated header: {error}")));
    }
    if &fixed[0..8] != MAGIC {
        return Err(corrupt_error(path, "bad magic"));
    }

    let version = u64::from_be_bytes(fixed[8..16].try_into().unwrap_or([0; 8]));
    let data_len = u64::from_be_bytes(fixed[16..24].try_into().unwrap_or([0; 8]));
    let hash = u128::from_be_bytes(fixed[24..40].try_into().unwrap_or([0; 16]));
    let key_len = u32::from_be_bytes(fixed[40..44].try_into().unwrap_or([0; 4])) as usize;
    if key_len > MAX_HEADER_KEY_LEN {
        return Err(corrupt_error(path, "unreasonable key length"));
    }

    let mut key_bytes = vec![0u8; key_len];
    file.read_exact(&mut key_bytes)
        .map_err(|error| corrupt_error(path, &format!("truncated key: {error}")))?;
    let key =
        String::from_utf8(key_bytes).map_err(|_| corrupt_error(path, "key is not valid UTF-8"))?;

    let data_offset = (FIXED_HEADER_LEN as u64)
        .checked_add(key_len as u64)
        .ok_or_else(|| corrupt_error(path, "header offset overflow"))?;
    let expected_len = data_offset
        .checked_add(data_len)
        .ok_or_else(|| corrupt_error(path, "object length overflow"))?;
    let actual_len = file.metadata().map_err(io_error)?.len();
    if actual_len < expected_len {
        return Err(corrupt_error(path, "file is shorter than its header"));
    }

    Ok(Some(Header {
        key,
        version,
        data_len,
        hash,
        data_offset,
    }))
}

fn collect_object_files(dir: &Path, out: &mut Vec<PathBuf>) -> StoreResult<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error(error)),
    };
    for entry in entries {
        let entry = entry.map_err(io_error)?;
        let file_type = entry.file_type().map_err(io_error)?;
        if file_type.is_dir() {
            collect_object_files(&entry.path(), out)?;
        } else if file_type.is_file() && entry.path().extension().is_some_and(|ext| ext == "obj") {
            out.push(entry.path());
        }
        // Symlinks are deliberately ignored so a link planted below `objects`
        // cannot make listing escape the root.
    }
    Ok(())
}

fn encode_component(component: &str) -> String {
    if component.is_empty() {
        // A non-empty reserved token keeps `a//b` distinct from `a/b`.
        return "!e".to_owned();
    }
    if component == "." {
        return "%2E".to_owned();
    }
    if component == ".." {
        return "%2E%2E".to_owned();
    }

    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(component.len());
    for byte in component.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'~' | b'.') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }

    if encoded.len() > MAX_ENCODED_COMPONENT_LEN {
        // The original key lives in the file header, so hashing here only
        // affects the path, never what `list` returns.
        format!("!h{:032x}", content_hash(component.as_bytes()))
    } else {
        encoded
    }
}

fn shared_root_lock(root: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>> = OnceLock::new();
    let locks = LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = match locks.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };

    if let Some(existing) = guard.get(root).and_then(Weak::upgrade) {
        return existing;
    }
    let lock = Arc::new(Mutex::new(()));
    guard.insert(root.to_path_buf(), Arc::downgrade(&lock));
    lock
}

#[cfg(unix)]
fn sync_parent(path: &Path) {
    if let Some(parent) = path.parent()
        && let Ok(dir) = File::open(parent)
    {
        let _ = dir.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_parent(_path: &Path) {}

fn io_error(error: std::io::Error) -> StoreError {
    StoreError::Io(error.to_string())
}

fn corrupt_error(path: &Path, detail: &str) -> StoreError {
    StoreError::Io(format!("corrupt object {}: {detail}", path.display()))
}

fn collision_error(requested: &str, stored: &str) -> StoreError {
    StoreError::Other(format!(
        "path collision: key {requested:?} maps to storage for key {stored:?}"
    ))
}
