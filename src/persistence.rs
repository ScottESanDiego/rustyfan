use std::{
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, BufWriter, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use nix::{
    errno::Errno,
    fcntl::{Flock, FlockArg, OFlag, open, openat, renameat},
    sys::stat::Mode,
    unistd::{Uid, UnlinkatFlags, unlinkat},
};
use serde::Serialize;

static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn open_destination(path: &Path) -> io::Result<(File, &OsStr)> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "Correlation path must name a file",
        )
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = open(
        parent,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    Ok((File::from(directory), name))
}

pub(crate) fn validate_correlation_parent(path: &Path) -> io::Result<()> {
    open_destination(path).map(|_| ())
}

fn acquire_lock(directory: &File, name: &OsStr, lock_dir: &Path) -> io::Result<Flock<File>> {
    let metadata = directory.metadata()?;
    // Hash the final component deterministically across processes. The directory
    // descriptor's device and inode identify the same parent through path aliases.
    let name_hash = name
        .as_encoded_bytes()
        .iter()
        .fold(0xcbf29ce484222325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
        });
    let lock_name = format!(
        "correlation-{:x}-{:x}-{name_hash:016x}.lock",
        metadata.dev(),
        metadata.ino(),
    );
    let lock_directory = open(
        lock_dir,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let lock_file = File::from(
        openat(
            lock_directory,
            lock_name.as_str(),
            OFlag::O_RDWR
                | OFlag::O_CREAT
                | OFlag::O_NONBLOCK
                | OFlag::O_CLOEXEC
                | OFlag::O_NOFOLLOW,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )
        .map_err(io::Error::from)?,
    );
    let metadata = lock_file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != Uid::effective().as_raw()
        || metadata.mode() & 0o022 != 0
        || metadata.nlink() != 1
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Unsafe correlation lock file",
        ));
    }

    Flock::lock(lock_file, FlockArg::LockExclusiveNonblock).map_err(|(_file, errno)| {
        if errno == Errno::EWOULDBLOCK {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "Another calibration save owns the correlation lock",
            )
        } else {
            io::Error::from(errno)
        }
    })
}

struct Stage<'directory> {
    directory: &'directory File,
    name: String,
    published: bool,
}

impl<'directory> Stage<'directory> {
    fn create(
        directory: &'directory File,
        destination: &OsStr,
        sequence: &AtomicU64,
    ) -> io::Result<(Self, File)> {
        loop {
            let attempt = sequence.fetch_add(1, Ordering::Relaxed);
            let name = format!(".rustyfan-{}-{attempt}.tmp", std::process::id());
            if OsStr::new(&name) == destination {
                continue;
            }
            match openat(
                directory,
                name.as_str(),
                OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            ) {
                Ok(file) => {
                    return Ok((
                        Self {
                            directory,
                            name,
                            published: false,
                        },
                        File::from(file),
                    ));
                }
                Err(Errno::EEXIST) => {}
                Err(error) => return Err(io::Error::from(error)),
            }
        }
    }

    fn publish(mut self, name: &OsStr) -> io::Result<()> {
        renameat(self.directory, self.name.as_str(), self.directory, name)
            .map_err(io::Error::from)?;
        self.published = true;
        Ok(())
    }
}

impl Drop for Stage<'_> {
    fn drop(&mut self) {
        if !self.published
            && let Err(error) = unlinkat(
                self.directory,
                self.name.as_str(),
                UnlinkatFlags::NoRemoveDir,
            )
            && error != Errno::ENOENT
        {
            tracing::warn!(name = %self.name, %error, "Could not remove staged correlation file");
        }
    }
}

fn open_previous(directory: &File, name: &OsStr) -> io::Result<Option<File>> {
    match openat(
        directory,
        name,
        OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(file) => {
            let file = File::from(file);
            if !file.metadata()?.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Existing correlation must be a regular file",
                ));
            }
            Ok(Some(file))
        }
        Err(Errno::ENOENT) => Ok(None),
        Err(error) => Err(io::Error::from(error)),
    }
}

fn check_running(running: &AtomicBool) -> io::Result<()> {
    if running.load(Ordering::Relaxed) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "Calibration stopped before correlation publication",
        ))
    }
}

pub(crate) fn save_correlation<T: Serialize + ?Sized>(
    data: &T,
    path: &Path,
    lock_dir: &Path,
    running: &AtomicBool,
) -> io::Result<()> {
    check_running(running)?;
    let (directory, name) = open_destination(path)?;
    let _lock = acquire_lock(&directory, name, lock_dir)?;
    let previous = open_previous(&directory, name)?;

    let (stage, data_file) = Stage::create(&directory, name, &STAGING_SEQUENCE)?;
    let mut writer = BufWriter::new(data_file);
    serde_json::to_writer_pretty(&mut writer, data)?;
    writer.flush()?;

    let backup = if let Some(mut previous) = previous {
        let permissions = previous.metadata()?.permissions();
        writer.get_ref().set_permissions(permissions.clone())?;
        let (backup, mut backup_file) = Stage::create(&directory, name, &STAGING_SEQUENCE)?;
        io::copy(&mut previous, &mut backup_file)?;
        backup_file.set_permissions(permissions)?;
        backup_file.sync_all()?;
        let mut backup_name = OsString::from(name);
        backup_name.push(".backup");
        Some((backup, backup_name))
    } else {
        None
    };
    writer.get_ref().sync_all()?;

    check_running(running)?;
    if let Some((backup, backup_name)) = backup {
        backup.publish(&backup_name)?;
    }
    stage.publish(name)?;
    directory.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serializer;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::PathBuf,
    };

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            loop {
                let sequence = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
                let path = std::env::temp_dir().join(format!(
                    "rustyfan-correlation-test-{}-{sequence}",
                    std::process::id(),
                ));
                match fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => panic!("Could not create fixture: {error}"),
                }
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    struct DuringSerialization<F>(F);

    impl<F: Fn()> Serialize for DuringSerialization<F> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            (self.0)();
            serializer.serialize_u8(42)
        }
    }

    #[test]
    fn replaces_json_and_keeps_the_immediately_previous_data() {
        let fixture = Fixture::new();
        let path = fixture.0.join("fan.curve.json");
        let backup = fixture.0.join("fan.curve.json.backup");
        let running = AtomicBool::new(true);
        validate_correlation_parent(&path).unwrap();

        for duty in [20_u8, 30, 40] {
            save_correlation(&duty, &path, &fixture.0, &running).unwrap();
        }

        assert_eq!(
            serde_json::from_reader::<_, u8>(File::open(path).unwrap()).unwrap(),
            40
        );
        assert_eq!(fs::read_to_string(backup).unwrap(), "30");
    }

    #[test]
    fn cancellation_leaves_previous_data_and_cleans_up_its_own_stages() {
        let fixture = Fixture::new();
        let path = fixture.0.join("curve.json");
        let backup = fixture.0.join("curve.json.backup");
        fs::write(&path, "[1]").unwrap();
        fs::write(&backup, "[0]").unwrap();
        let running = AtomicBool::new(true);
        let data = DuringSerialization(|| running.store(false, Ordering::Relaxed));

        let error = save_correlation(&data, &path, &fixture.0, &running).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(fs::read_to_string(path).unwrap(), "[1]");
        assert_eq!(fs::read_to_string(backup).unwrap(), "[0]");
        assert!(!fs::read_dir(&fixture.0).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .as_encoded_bytes()
                .ends_with(b".tmp")
        }));
    }

    #[test]
    fn aliases_contend_for_the_same_save_lock() {
        let fixture = Fixture::new();
        let directory = fixture.0.join("data");
        fs::create_dir(&directory).unwrap();
        let alias = fixture.0.join("alias");
        symlink(&directory, &alias).unwrap();
        let path = directory.join("curve.json");
        let alias_path = alias.join("curve.json");
        let running = AtomicBool::new(true);
        let data = DuringSerialization(|| {
            let error = save_correlation(&20, &alias_path, &fixture.0, &running).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        });

        save_correlation(&data, &path, &fixture.0, &running).unwrap();
        save_correlation(&24, &alias_path, &fixture.0, &running).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "24");
        assert_eq!(
            fs::read_to_string(directory.join("curve.json.backup")).unwrap(),
            "42"
        );
    }

    #[test]
    fn parent_descriptor_keeps_publication_on_the_original_directory() {
        let fixture = Fixture::new();
        let directory = fixture.0.join("data");
        fs::create_dir(&directory).unwrap();
        let path = directory.join("curve.json");
        fs::write(&path, "15").unwrap();
        let moved = fixture.0.join("moved");
        let running = AtomicBool::new(true);
        let data = DuringSerialization(|| {
            fs::rename(&directory, &moved).unwrap();
            fs::create_dir(&directory).unwrap();
            fs::write(&path, "99").unwrap();
        });

        save_correlation(&data, &path, &fixture.0, &running).unwrap();

        assert_eq!(fs::read_to_string(&path).unwrap(), "99");
        assert_eq!(fs::read_to_string(moved.join("curve.json")).unwrap(), "42");
        assert_eq!(
            fs::read_to_string(moved.join("curve.json.backup")).unwrap(),
            "15"
        );
    }

    #[test]
    fn leaves_crash_leftovers_and_replaces_only_the_destination_entry() {
        let fixture = Fixture::new();
        let path = fixture.0.join("curve.json");
        let target = fixture.0.join("target.json");
        fs::write(&target, "8").unwrap();
        symlink(&target, &path).unwrap();
        let leftover = fixture.0.join(".rustyfan-123-45.tmp");
        fs::write(&leftover, "leftover").unwrap();

        save_correlation(&10, &path, &fixture.0, &AtomicBool::new(true)).unwrap();

        assert_eq!(fs::read_to_string(leftover).unwrap(), "leftover");
        assert_eq!(fs::read_to_string(target).unwrap(), "8");
        assert_eq!(fs::read_to_string(path).unwrap(), "10");
        assert_eq!(
            fs::read_to_string(fixture.0.join("curve.json.backup")).unwrap(),
            "8"
        );
    }

    #[test]
    fn rejects_unsafe_lock_files_without_changing_the_destination() {
        let fixture = Fixture::new();
        let path = fixture.0.join("curve.json");
        let running = AtomicBool::new(true);
        save_correlation(&10, &path, &fixture.0, &running).unwrap();
        let lock = fs::read_dir(&fixture.0)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension() == Some(OsStr::new("lock")))
            .unwrap();

        fs::set_permissions(&lock, fs::Permissions::from_mode(0o660)).unwrap();
        assert_eq!(
            save_correlation(&20, &path, &fixture.0, &running)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        fs::set_permissions(&lock, fs::Permissions::from_mode(0o600)).unwrap();
        fs::hard_link(&lock, fixture.0.join("hard-link")).unwrap();
        assert_eq!(
            save_correlation(&20, &path, &fixture.0, &running)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        fs::remove_file(&lock).unwrap();
        symlink(&path, &lock).unwrap();
        assert!(save_correlation(&20, &path, &fixture.0, &running).is_err());
        assert_eq!(fs::read_to_string(path).unwrap(), "10");
    }

    #[test]
    fn rejects_an_absent_parent() {
        let fixture = Fixture::new();
        let path = fixture.0.join("missing/curve.json");
        assert_eq!(
            validate_correlation_parent(&path).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn stages_never_create_the_unpublished_destination() {
        let fixture = Fixture::new();
        let name = format!(".rustyfan-{}-0.tmp", std::process::id());
        let destination = fixture.0.join(&name);
        let (directory, name) = open_destination(&destination).unwrap();
        let sequence = AtomicU64::new(0);

        let (stage, _file) = Stage::create(&directory, name, &sequence).unwrap();

        assert_ne!(OsStr::new(&stage.name), name);
        assert_eq!(sequence.load(Ordering::Relaxed), 2);
        assert!(!destination.exists());
    }
}
