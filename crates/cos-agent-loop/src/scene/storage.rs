//! Private, opt-in spool. Only the process holding an object lock may read it.
//! No manifest is needed on restart: all abandoned objects are disposable.
use super::{Charge, Failure};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, Weak},
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Failure>;
fn missing<T>(_: T) -> Failure {
    Failure::NeedsScene
}
fn directory(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    if let Err(err) = builder.create(path)
        && err.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(Failure::NeedsScene);
    }
    let meta = path.symlink_metadata().map_err(missing)?;
    if !meta.is_dir() {
        return Err(Failure::NeedsScene);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(Failure::NeedsScene);
        }
    }
    Ok(())
}

struct Garbage {
    path: PathBuf,
    _charge: Charge,
    retry: Instant,
    delay: Duration,
}
static GARBAGE: Mutex<Vec<Garbage>> = Mutex::new(Vec::new());
fn delete(path: &Path) -> bool {
    if let Some(parent) = path.parent()
        && parent.canonicalize().is_ok_and(|actual| actual != parent)
    {
        return false;
    }
    match fs::remove_file(path) {
        Ok(()) => true,
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}
fn retry(now: Instant) {
    GARBAGE.lock().unwrap().retain_mut(|entry| {
        if now < entry.retry {
            return true;
        }
        if delete(&entry.path) {
            return false;
        }
        entry.delay = (entry.delay * 2).min(Duration::from_secs(60));
        entry.retry = now + entry.delay;
        true
    });
}

fn hex(name: &str, len: usize) -> bool {
    name.len() == len && name.bytes().all(|b| b.is_ascii_hexdigit())
}
fn sweep(root: &Path) -> Result<()> {
    retry(Instant::now());
    // Serialize orphan inspection with the create-to-lock interval.
    let guard = gate(root)?;
    for dir in fs::read_dir(root).map_err(missing)?.flatten() {
        let shard = dir.file_name();
        let Some(prefix) = shard.to_str().filter(|s| hex(s, 2)) else {
            continue;
        };
        if !dir.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        for entry in fs::read_dir(dir.path()).map_err(missing)?.flatten() {
            let name = entry.file_name();
            let Some((id, "part" | "jpg")) = name
                .to_str()
                .and_then(|n| n.strip_prefix("cos-"))
                .and_then(|n| n.split_once('.'))
            else {
                continue;
            };
            if !hex(id, 32)
                || !id.starts_with(prefix)
                || !entry.file_type().is_ok_and(|t| t.is_file())
            {
                continue;
            }
            let path = entry.path();
            if GARBAGE.lock().unwrap().iter().any(|g| g.path == path) {
                continue;
            }
            let Ok(file) = File::open(&path) else {
                continue;
            };
            if file.try_lock().is_err() {
                continue;
            }
            let size = file.metadata().map_err(missing)?.len() as usize;
            drop(file);
            if !delete(&path) {
                defer(path, Charge::reserve(size)?)
            }
        }
    }
    drop(guard);
    Ok(())
}
fn gate(root: &Path) -> Result<File> {
    if root.canonicalize().map_err(missing)? != root {
        return Err(Failure::NeedsScene);
    }
    let path = root.join(".scene-lock");
    if path.is_symlink() {
        return Err(Failure::NeedsScene);
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(missing)?;
    file.lock().map_err(missing)?;
    Ok(file)
}
fn defer(path: PathBuf, charge: Charge) {
    GARBAGE.lock().unwrap().push(Garbage {
        path,
        _charge: charge,
        retry: Instant::now() + Duration::from_secs(1),
        delay: Duration::from_secs(1),
    })
}

/// Explicit permission to spool temporary images under a host-owned private data directory.
/// Construct on a blocking worker. Never pass model-supplied paths.
#[derive(Clone)]
pub struct FileStore(Arc<PathBuf>);
impl FileStore {
    /// Reconcile unfinished writes and orphan files. Active leases remain locked.
    pub fn open(data: &Path) -> Result<Self> {
        let attachments = data.canonicalize().map_err(missing)?.join("attachments");
        directory(&attachments)?;
        let root = Arc::new(attachments.join("scene"));
        directory(&root)?;
        sweep(&root)?;
        let weak = Arc::downgrade(&root);
        std::thread::Builder::new()
            .name("scene-cleanup".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    retry(Instant::now());
                    let Some(root) = weak.upgrade() else {
                        if GARBAGE.lock().unwrap().is_empty() {
                            break;
                        }
                        continue;
                    };
                    let _ = sweep(&root);
                }
            })
            .map_err(missing)?;
        Ok(Self(root))
    }
    /// Force an immediate managed-directory reconciliation.
    pub fn reconcile(&self) -> Result<()> {
        sweep(&self.0)
    }

    fn write(&self, id: &str, bytes: &[u8]) -> Result<Disk> {
        let _guard = gate(&self.0)?;
        let shard = self.0.join(&id[..2]);
        directory(&shard)?;
        let part = shard.join(format!("cos-{id}.part"));
        let final_path = part.with_extension("jpg");
        if final_path.try_exists().map_err(missing)? {
            return Err(Failure::NeedsScene);
        }
        let charge = Charge::reserve(bytes.len())?;
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&part).map_err(missing)?;
        let mut disk = Disk {
            file: Mutex::new(Some(file)),
            path: part,
            charge: Some(charge),
            _store: self.clone(),
        };
        let file = disk.file.get_mut().unwrap().as_mut().unwrap();
        file.try_lock().map_err(missing)?;
        file.write_all(bytes).map_err(missing)?;
        file.sync_all().map_err(missing)?;
        fs::rename(&disk.path, &final_path).map_err(missing)?;
        disk.path = final_path;
        Ok(disk)
    }
}

struct Disk {
    file: Mutex<Option<File>>,
    path: PathBuf,
    charge: Option<Charge>,
    _store: FileStore,
}
impl Drop for Disk {
    fn drop(&mut self) {
        drop(self.file.get_mut().unwrap().take());
        if !delete(&self.path) {
            defer(self.path.clone(), self.charge.take().unwrap())
        }
    }
}
struct Memory {
    bytes: Vec<u8>,
    _charge: Charge,
}
type DigestKey = [u8; 32];
static POOL: LazyLock<Mutex<HashMap<DigestKey, Weak<Memory>>>> = LazyLock::new(Default::default);
enum Body {
    Ram(Arc<Memory>),
    File(Disk),
}
pub(super) struct Object {
    body: Body,
    digest: DigestKey,
    size: usize,
}
impl Object {
    pub(super) fn new(bytes: Vec<u8>, id: &str, store: Option<&FileStore>) -> Result<Self> {
        let digest = Sha256::digest(&bytes).into();
        let size = bytes.len();
        let body = if let Some(store) = store {
            Body::File(store.write(id, &bytes)?)
        } else {
            let mut pool = POOL.lock().unwrap();
            pool.retain(|_, w| w.strong_count() != 0);
            if let Some(shared) = pool.get(&digest).and_then(Weak::upgrade) {
                Body::Ram(shared)
            } else {
                let shared = Arc::new(Memory {
                    _charge: Charge::reserve(bytes.capacity())?,
                    bytes,
                });
                pool.insert(digest, Arc::downgrade(&shared));
                Body::Ram(shared)
            }
        };
        Ok(Self { body, digest, size })
    }
    pub(super) fn data_url(&self) -> Result<String> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let mut owned = Vec::new();
        let bytes = match &self.body {
            Body::Ram(m) => &m.bytes,
            Body::File(d) => {
                let mut guard = d.file.lock().map_err(missing)?;
                let file = guard.as_mut().ok_or(Failure::NeedsScene)?;
                file.rewind().map_err(missing)?;
                owned.reserve_exact(self.size + 1);
                file.take(self.size as u64 + 1)
                    .read_to_end(&mut owned)
                    .map_err(missing)?;
                if owned.len() != self.size
                    || DigestKey::from(Sha256::digest(&owned)) != self.digest
                {
                    return Err(Failure::NeedsScene);
                }
                &owned
            }
        };
        let mut url = String::with_capacity(23 + bytes.len().div_ceil(3) * 4);
        url.push_str("data:image/jpeg;base64,");
        STANDARD.encode_string(bytes, &mut url);
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restart_preserves_locked_objects_and_unmanaged_files() {
        let data = tempfile::tempdir().unwrap();
        let store = FileStore::open(data.path()).unwrap();
        let id = "abababababababababababababababab";
        let obj = Arc::new(Object::new(vec![1, 2, 3], id, Some(&store)).unwrap());
        let dir = store.0.join("ab");
        let current = dir.join(format!("cos-{id}.jpg"));
        let orphan = dir.join("cos-ab000000000000000000000000000000.part");
        let old = orphan.with_extension("jpg");
        let user = dir.join("export.jpg");
        for path in [&user, &old, &orphan] {
            fs::write(path, "fixture").unwrap()
        }
        let read = obj.clone();
        drop(obj);
        let other = FileStore::open(data.path()).unwrap();
        assert!(!orphan.exists() && !old.exists() && current.exists() && user.exists());
        assert_eq!(read.data_url().unwrap(), "data:image/jpeg;base64,AQID");
        fs::write(&current, [1, 2, 4]).unwrap();
        assert_eq!(read.data_url(), Err(Failure::NeedsScene));
        drop(read);
        other.reconcile().unwrap();
        assert!(!current.exists() && user.exists());
    }

    #[test]
    fn failed_delete_is_charged_and_retried() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("blocked");
        fs::create_dir(&path).unwrap();
        assert!(!delete(&path));
        defer(path.clone(), Charge::reserve(123).unwrap());
        let now = Instant::now();
        retry(now + Duration::from_secs(2));
        assert!(
            GARBAGE
                .lock()
                .unwrap()
                .iter()
                .any(|g| g.path == path && g._charge.0 == 123)
        );
        fs::remove_dir(&path).unwrap();
        fs::write(&path, "fixture").unwrap();
        retry(now + Duration::from_secs(10));
        assert!(!path.exists());
        assert!(!GARBAGE.lock().unwrap().iter().any(|g| g.path == path));
    }

    #[test]
    fn shared_memory_charge_lives_until_last_reader() {
        let first = Object::new(vec![9; 100], "", None).unwrap();
        let second = Object::new(vec![9; 100], "", None).unwrap();
        let (Body::Ram(a), Body::Ram(b)) = (&first.body, &second.body) else {
            panic!()
        };
        assert!(Arc::ptr_eq(a, b));
        let weak = Arc::downgrade(a);
        drop(first);
        assert_eq!(weak.upgrade().unwrap()._charge.0, 100);
        drop(second);
        assert!(weak.upgrade().is_none());
        assert!(matches!(
            Charge::reserve((128 << 20) + 1),
            Err(Failure::Budget)
        ));
    }
}
