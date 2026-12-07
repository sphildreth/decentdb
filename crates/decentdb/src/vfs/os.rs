//! Operating-system backed VFS using positional I/O only.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use crate::error::{DbError, Result};

use super::{BootstrapSyncReservation, FileKind, OpenMode, Vfs, VfsFile, VfsFileLock};

#[derive(Debug, Default)]
pub(crate) struct OsVfs;

impl Vfs for OsVfs {
    fn open(&self, path: &Path, mode: OpenMode, kind: FileKind) -> Result<Arc<dyn VfsFile>> {
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        match mode {
            OpenMode::CreateNew => {
                options.create_new(true);
            }
            OpenMode::OpenExisting => {}
            OpenMode::OpenOrCreate => {
                options.create(true);
            }
        }

        let file = options.open(path).map_err(|source| {
            DbError::io(
                format!("open {} file at {}", kind.label(), path.display()),
                source,
            )
        })?;
        let (path_lock_key, path_lock) = path_lock(path)?;

        Ok(Arc::new(OsVfsFile {
            kind,
            path: path.to_path_buf(),
            file,
            path_lock_key,
            path_lock,
        }))
    }

    fn file_exists(&self, path: &Path) -> Result<bool> {
        Ok(path.exists())
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        std::fs::remove_file(path)
            .map_err(|source| DbError::io(format!("remove file {}", path.display()), source))
    }

    fn canonicalize_path(&self, path: &Path) -> Result<PathBuf> {
        if path.exists() {
            std::fs::canonicalize(path).map_err(|source| {
                DbError::io(format!("canonicalize path {}", path.display()), source)
            })
        } else if path.is_absolute() {
            Ok(path.to_path_buf())
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(path))
                .map_err(|source| DbError::io("resolve current working directory", source))
        }
    }

    fn supports_file_locks(&self) -> bool {
        true
    }

    fn concurrent_bootstrap_sync_reservation(
        &self,
    ) -> Option<Box<dyn BootstrapSyncReservation + '_>> {
        Some(Box::new(()))
    }
}

#[derive(Debug)]
struct OsVfsFile {
    kind: FileKind,
    path: PathBuf,
    file: File,
    path_lock_key: PathBuf,
    path_lock: Arc<RwLock<()>>,
}

impl VfsFile for OsVfsFile {
    fn kind(&self) -> FileKind {
        self.kind
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let _guard = self
            .path_lock
            .read()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        read_at(&self.file, offset, buf).map_err(|source| {
            DbError::io(
                format!("read {} file at {}", self.kind.label(), self.path.display()),
                source,
            )
        })
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        let _guard = self
            .path_lock
            .write()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        write_at(&self.file, offset, buf).map_err(|source| {
            DbError::io(
                format!(
                    "write {} file at {}",
                    self.kind.label(),
                    self.path.display()
                ),
                source,
            )
        })
    }

    fn write_all_at_many(&self, writes: &[(u64, &[u8])]) -> Result<()> {
        let _guard = self
            .path_lock
            .write()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        for (offset, buf) in writes {
            let mut cursor = 0;
            while cursor < buf.len() {
                let written = write_at(&self.file, *offset + cursor as u64, &buf[cursor..])
                    .map_err(|source| {
                        DbError::io(
                            format!(
                                "write {} file at {}",
                                self.kind.label(),
                                self.path.display()
                            ),
                            source,
                        )
                    })?;
                if written == 0 {
                    return Err(DbError::io(
                        format!(
                            "short write on {} at offset {}: expected {} bytes, got {cursor}",
                            self.path.display(),
                            *offset + cursor as u64,
                            buf.len()
                        ),
                        std::io::Error::new(std::io::ErrorKind::WriteZero, "short write"),
                    ));
                }
                cursor += written;
            }
        }
        Ok(())
    }

    fn advise_sequential(&self) -> Result<()> {
        advise_sequential(&self.file).map_err(|source| {
            DbError::io(
                format!(
                    "advise sequential access for {} file at {}",
                    self.kind.label(),
                    self.path.display()
                ),
                source,
            )
        })
    }

    fn sync_data(&self) -> Result<()> {
        let _guard = self
            .path_lock
            .write()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        self.file
            .sync_data()
            .map_err(|source| DbError::io(format!("sync data for {}", self.path.display()), source))
    }

    fn sync_metadata(&self) -> Result<()> {
        let _guard = self
            .path_lock
            .write()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        self.file.sync_all().map_err(|source| {
            DbError::io(format!("sync metadata for {}", self.path.display()), source)
        })
    }

    fn file_size(&self) -> Result<u64> {
        let _guard = self
            .path_lock
            .read()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        self.file
            .metadata()
            .map(|metadata| metadata.len())
            .map_err(|source| DbError::io(format!("stat file {}", self.path.display()), source))
    }

    fn set_len(&self, len: u64) -> Result<()> {
        let _guard = self
            .path_lock
            .write()
            .map_err(|_| DbError::internal("VFS path lock poisoned"))?;
        self.file
            .set_len(len)
            .map_err(|source| DbError::io(format!("resize file {}", self.path.display()), source))
    }

    fn try_lock_range(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> Result<Option<Box<dyn VfsFileLock>>> {
        try_lock_range(&self.file, &self.path, offset, len, exclusive)
    }
}

impl Drop for OsVfsFile {
    fn drop(&mut self) {
        let Ok(mut registry) = path_lock_registry().lock() else {
            return;
        };
        let should_remove = registry
            .get(&self.path_lock_key)
            .and_then(Weak::upgrade)
            .is_some_and(|lock| {
                Arc::ptr_eq(&lock, &self.path_lock) && Arc::strong_count(&lock) == 2
            });
        if should_remove {
            registry.remove(&self.path_lock_key);
            if registry.is_empty() {
                registry.shrink_to_fit();
            }
        }
    }
}

fn path_lock(path: &Path) -> Result<(PathBuf, Arc<RwLock<()>>)> {
    let key = path_lock_key(path)?;
    let mut registry = path_lock_registry()
        .lock()
        .map_err(|_| DbError::internal("VFS path lock registry poisoned"))?;
    if let Some(existing) = registry.get(&key).and_then(Weak::upgrade) {
        return Ok((key, existing));
    }

    registry.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(RwLock::new(()));
    registry.insert(key.clone(), Arc::downgrade(&lock));
    Ok((key, lock))
}

fn path_lock_registry() -> &'static Mutex<HashMap<PathBuf, Weak<RwLock<()>>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Weak<RwLock<()>>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn path_lock_key(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return std::fs::canonicalize(path).map_err(|source| {
            DbError::io(format!("canonicalize path {}", path.display()), source)
        });
    }
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(path))
        .map_err(|source| DbError::io("resolve current working directory", source))
}

#[cfg(unix)]
fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

#[cfg(unix)]
fn write_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::write_at(file, buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

#[cfg(windows)]
fn write_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_write(file, buf, offset)
}

#[cfg(target_os = "linux")]
fn advise_sequential(file: &File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::raw::{c_int, c_long};

    const POSIX_FADV_SEQUENTIAL: c_int = 2;

    unsafe extern "C" {
        fn posix_fadvise(fd: c_int, offset: c_long, len: c_long, advice: c_int) -> c_int;
    }

    // SAFETY: `file.as_raw_fd()` returns a valid borrowed descriptor for the
    // duration of this call, and the offset/length pair covers the whole file.
    let rc = unsafe { posix_fadvise(file.as_raw_fd(), 0, 0, POSIX_FADV_SEQUENTIAL) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::from_raw_os_error(rc))
    }
}

#[cfg(not(target_os = "linux"))]
fn advise_sequential(_file: &File) -> std::io::Result<()> {
    Ok(())
}

impl FileKind {
    fn label(self) -> &'static str {
        match self {
            Self::Database => "database",
            Self::Wal => "wal",
            Self::SyncJournal => "sync-journal",
            Self::Coordination => "coordination",
        }
    }
}

#[cfg(unix)]
#[derive(Debug)]
struct OsFileLock {
    fd: std::os::fd::RawFd,
    offset: u64,
    len: u64,
}

#[cfg(unix)]
impl VfsFileLock for OsFileLock {}

#[cfg(unix)]
impl Drop for OsFileLock {
    fn drop(&mut self) {
        let mut lock = libc::flock {
            l_type: libc::F_UNLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: self.offset as libc::off_t,
            l_len: self.len as libc::off_t,
            l_pid: 0,
        };
        // SAFETY: `fd` is borrowed from an open `OsVfsFile` that outlives all
        // guards created by DecentDB's coordination layer. Unlock failure on
        // drop cannot be reported, so it is intentionally ignored.
        let _ = unsafe { libc::fcntl(self.fd, libc::F_SETLK, &mut lock) };
    }
}

#[cfg(unix)]
fn try_lock_range(
    file: &File,
    path: &Path,
    offset: u64,
    len: u64,
    exclusive: bool,
) -> Result<Option<Box<dyn VfsFileLock>>> {
    use std::os::fd::AsRawFd;

    let fd = file.as_raw_fd();
    let lock_type = if exclusive {
        libc::F_WRLCK
    } else {
        libc::F_RDLCK
    };
    let mut lock = libc::flock {
        l_type: lock_type as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: offset as libc::off_t,
        l_len: len as libc::off_t,
        l_pid: 0,
    };
    // SAFETY: `fd` is valid for the duration of the call and `lock` points to
    // an initialized platform `flock` structure supplied by libc.
    let rc = unsafe { libc::fcntl(fd, libc::F_SETLK, &mut lock) };
    if rc == 0 {
        return Ok(Some(Box::new(OsFileLock { fd, offset, len })));
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(code) if code == libc::EACCES || code == libc::EAGAIN => Ok(None),
        _ => Err(DbError::io(
            format!(
                "lock byte range {offset}..{} for {}",
                offset.saturating_add(len),
                path.display()
            ),
            error,
        )),
    }
}

#[cfg(windows)]
#[derive(Debug)]
struct OsFileLock {
    handle: std::os::windows::io::RawHandle,
    offset: u64,
    len: u64,
}

// SAFETY: `OsFileLock` stores a borrowed Windows kernel file handle and byte
// range metadata. The guard never dereferences the raw handle; it only passes
// it back to `UnlockFileEx` when dropped. Windows file handles are valid to use
// from any thread while the owning `File` remains open, and DecentDB's
// coordination layer keeps the owning `OsVfsFile` alive for the guard lifetime.
#[cfg(windows)]
unsafe impl Send for OsFileLock {}

// SAFETY: Shared references to `OsFileLock` do not mutate Rust-managed state.
// Unlocking happens only through `Drop`, which requires unique ownership of the
// guard, and delegates synchronization to the operating system.
#[cfg(windows)]
unsafe impl Sync for OsFileLock {}

#[cfg(windows)]
impl VfsFileLock for OsFileLock {}

#[cfg(windows)]
impl Drop for OsFileLock {
    fn drop(&mut self) {
        use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
        use windows_sys::Win32::System::IO::OVERLAPPED;

        let mut overlapped = OVERLAPPED::default();
        overlapped.Anonymous.Anonymous.Offset = self.offset as u32;
        overlapped.Anonymous.Anonymous.OffsetHigh = (self.offset >> 32) as u32;
        // SAFETY: The handle is borrowed from the open file that created this
        // guard. Unlock failure on drop cannot be reported, so it is ignored.
        let _ = unsafe {
            UnlockFileEx(
                self.handle,
                0,
                self.len as u32,
                (self.len >> 32) as u32,
                &mut overlapped,
            )
        };
    }
}

#[cfg(windows)]
fn try_lock_range(
    file: &File,
    path: &Path,
    offset: u64,
    len: u64,
    exclusive: bool,
) -> Result<Option<Box<dyn VfsFileLock>>> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    use windows_sys::Win32::Storage::FileSystem::{
        LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let handle = file.as_raw_handle();
    let mut overlapped = OVERLAPPED::default();
    overlapped.Anonymous.Anonymous.Offset = offset as u32;
    overlapped.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
    let mut flags = LOCKFILE_FAIL_IMMEDIATELY;
    if exclusive {
        flags |= LOCKFILE_EXCLUSIVE_LOCK;
    }
    // SAFETY: `handle` is valid for the duration of this call and
    // `overlapped` describes the byte range to lock.
    let ok = unsafe {
        LockFileEx(
            handle,
            flags,
            0,
            len as u32,
            (len >> 32) as u32,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(Some(Box::new(OsFileLock {
            handle,
            offset,
            len,
        })));
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Ok(None)
    } else {
        Err(DbError::io(
            format!(
                "lock byte range {offset}..{} for {}",
                offset.saturating_add(len),
                path.display()
            ),
            error,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::vfs::{FileKind, OpenMode, Vfs, read_exact_at, write_all_at};

    use super::OsVfs;

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn concurrent_read_at_reads_expected_bytes() {
        let vfs = OsVfs;
        let path = unique_path("concurrent-read");
        let file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Database)
            .expect("create database file");
        let payload = vec![0xAB; 8192];
        write_all_at(file.as_ref(), 0, &payload).expect("seed file");

        let shared = Arc::clone(&file);
        let mut threads = Vec::new();
        for _ in 0..4 {
            let file = Arc::clone(&shared);
            threads.push(thread::spawn(move || {
                let mut buf = vec![0_u8; 4096];
                read_exact_at(file.as_ref(), 1024, &mut buf).expect("read slice");
                assert!(buf.iter().all(|byte| *byte == 0xAB));
            }));
        }

        for thread in threads {
            thread.join().expect("thread should succeed");
        }

        std::fs::remove_file(path).expect("cleanup file");
    }

    fn unique_path(label: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("monotonic wall clock")
            .as_nanos();
        let ordinal = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "decentdb-vfs-os-{label}-{}-{stamp}-{ordinal}.bin",
            std::process::id()
        ))
    }

    #[test]
    fn file_exists_and_remove_file_works() {
        let vfs = OsVfs;
        let path = unique_path("exists-remove");
        let _file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Database)
            .expect("create database file");
        assert!(vfs.file_exists(&path).expect("file_exists"));
        vfs.remove_file(&path).expect("remove file");
        assert!(!vfs.file_exists(&path).expect("file_exists after remove"));
    }

    #[test]
    fn byte_range_lock_can_be_acquired_and_reacquired_after_drop() {
        let vfs = OsVfs;
        let path = unique_path("byte-range-lock");
        let file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Coordination)
            .expect("create coordination file");

        let guard = file
            .try_lock_range(8, 1, true)
            .expect("try lock")
            .expect("lock acquired");
        drop(guard);
        let guard = file
            .try_lock_range(8, 1, true)
            .expect("try lock again")
            .expect("lock reacquired");
        drop(guard);

        vfs.remove_file(&path).expect("cleanup file");
    }

    #[test]
    fn canonicalize_path_variants() {
        let vfs = OsVfs;
        let path = unique_path("canonicalize1");
        let _file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Database)
            .expect("create database file");
        let canon = vfs.canonicalize_path(&path).expect("canonicalize existing");
        let expect = std::fs::canonicalize(&path).expect("std canonicalize");
        assert_eq!(canon, expect);

        // Absolute non-existent path should return the same absolute path
        let abs = std::env::temp_dir().join(format!(
            "abs-nonexistent-{}",
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let abs_ret = vfs
            .canonicalize_path(&abs)
            .expect("canonicalize absolute non-exist");
        assert_eq!(abs_ret, abs);

        // Relative path should be resolved against current_dir
        let rel = PathBuf::from("some-relative-path-for-test");
        let rel_ret = vfs.canonicalize_path(&rel).expect("canonicalize relative");
        let expected_rel = std::env::current_dir().expect("cwd").join(&rel);
        assert_eq!(rel_ret, expected_rel);
    }

    #[test]
    fn open_modes_behaviour() {
        let vfs = OsVfs;
        let path = unique_path("open-modes");

        // OpenExisting should fail on missing
        assert!(
            vfs.open(&path, OpenMode::OpenExisting, FileKind::Database)
                .is_err()
        );

        // OpenOrCreate should succeed
        let f = vfs
            .open(&path, OpenMode::OpenOrCreate, FileKind::Database)
            .expect("open or create");
        drop(f);

        // CreateNew should now fail because file exists
        assert!(
            vfs.open(&path, OpenMode::CreateNew, FileKind::Database)
                .is_err()
        );

        // Cleanup
        vfs.remove_file(&path).expect("remove file");
    }

    #[test]
    fn file_size_and_set_len_work() {
        let vfs = OsVfs;
        let path = unique_path("set-len");
        let file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Database)
            .expect("create file");

        let data = vec![0x11u8; 1024];
        write_all_at(file.as_ref(), 0, &data).expect("write data");
        assert_eq!(file.file_size().expect("size1"), 1024);

        file.set_len(2048).expect("extend");
        assert_eq!(file.file_size().expect("size2"), 2048);

        file.set_len(512).expect("shrink");
        assert_eq!(file.file_size().expect("size3"), 512);

        vfs.remove_file(&path).expect("cleanup");
    }

    #[test]
    fn advise_sequential_on_temp_file_succeeds() {
        let vfs = OsVfs;
        let path = unique_path("advise-sequential");
        let file = vfs
            .open(&path, OpenMode::CreateNew, FileKind::Database)
            .expect("create file");

        file.advise_sequential().expect("advise sequential");

        vfs.remove_file(&path).expect("cleanup");
    }
}
