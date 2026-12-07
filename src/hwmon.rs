use nix::{
    errno::Errno,
    fcntl::{Flock, FlockArg, OFlag, open, openat, readlinkat},
    sys::stat::Mode,
    unistd::Uid,
};
use std::{
    ffi::OsStr,
    fs::{self, DirBuilder, File},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt, chown},
    },
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug, Clone)]
pub(crate) struct HwmonRoot {
    path: PathBuf,
}

#[derive(Debug, Clone)]
pub(crate) struct Device {
    directory: Arc<File>,
    path: PathBuf,
    name: String,
    identity: PathBuf,
    class_root: Arc<PathBuf>,
}

impl HwmonRoot {
    pub(crate) fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
        }
    }

    pub(crate) fn bind(&self, device: &str, expected: Option<&Path>) -> io::Result<Device> {
        let class_root = Arc::new(self.path.canonicalize()?);
        let mut found = None;
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            if !is_hwmon_entry(&entry.file_name()) {
                continue;
            }
            let path = entry.path();
            let directory = match open_directory(&path, OFlag::empty()) {
                Ok(directory) => directory,
                Err(error) if binding_invalid(&error) => continue,
                Err(error) => return Err(error),
            };
            let name = match read_attribute(&directory, "name") {
                Ok(name) => name,
                Err(error) if binding_invalid(&error) => continue,
                Err(error) => return Err(error),
            };
            if name.trim() != device {
                continue;
            }
            let identity = match device_identity(&directory, &class_root) {
                Ok(identity) => identity,
                Err(error) if expected.is_some() && binding_invalid(&error) => continue,
                Err(error) if expected.is_some() => return Err(error),
                Err(error) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unverified hwmon device '{device}' at {}: {error}",
                            path.display(),
                        ),
                    ));
                }
            };
            if expected.is_some_and(|expected| expected != identity) {
                continue;
            }
            if found.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("multiple hwmon directories found for device '{device}'"),
                ));
            }
            found = Some(Device {
                directory: Arc::new(directory),
                path,
                name: device.to_owned(),
                identity,
                class_root: Arc::clone(&class_root),
            });
        }

        found.ok_or_else(|| {
            let message = match expected {
                Some(expected) => format!(
                    "hwmon device '{device}' at {} is unavailable",
                    expected.display(),
                ),
                None => format!("no hwmon directory found for device '{device}'"),
            };
            io::Error::new(io::ErrorKind::NotFound, message)
        })
    }
}

impl Device {
    pub(crate) fn identity(&self) -> &Path {
        &self.identity
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn read(&self, attr: &str) -> io::Result<String> {
        read_attribute(&self.directory, attr)
    }

    pub(crate) fn write(&self, attr: &str, value: &str) -> io::Result<()> {
        if !self.identity_matches()? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "hwmon device identity changed",
            ));
        }
        open_attribute(&self.directory, attr, OFlag::O_WRONLY | OFlag::O_TRUNC)?
            .write_all(value.as_bytes())
    }

    pub(crate) fn current(&self) -> io::Result<bool> {
        absence_on_invalid_binding((|| {
            let bound = self.directory.metadata()?;
            let current = fs::metadata(&self.path)?;
            if bound.dev() != current.dev() || bound.ino() != current.ino() {
                return Ok(false);
            }
            self.identity_matches()
        })())
    }

    pub(crate) fn is_present(&self, attr: &str) -> io::Result<bool> {
        if !self.current()? {
            return Ok(false);
        }
        absence_on_invalid_binding(
            open_attribute(&self.directory, attr, OFlag::O_PATH)
                .and_then(|file| file.metadata())
                .map(|metadata| metadata.is_file()),
        )
    }

    fn identity_matches(&self) -> io::Result<bool> {
        Ok(self.read("name")?.trim() == self.name
            && device_identity(&self.directory, &self.class_root)? == self.identity)
    }
}

pub(crate) fn parse_spec(spec: &str) -> Result<(&str, &str), String> {
    let (device, attribute) = spec
        .split_once('/')
        .ok_or_else(|| format!("invalid spec '{spec}': expected '<device_name>/<filename>'"))?;
    if device.trim().is_empty() || device.contains('\0') || !valid_attribute(attribute) {
        return Err(format!(
            "invalid spec '{spec}': expected a device name and a single relative attribute name",
        ));
    }
    Ok((device, attribute))
}

fn valid_attribute(attr: &str) -> bool {
    !attr.is_empty() && attr != "." && attr != ".." && !attr.contains(['/', '\0'])
}

fn is_hwmon_entry(name: &OsStr) -> bool {
    name.to_str()
        .and_then(|name| name.strip_prefix("hwmon"))
        .is_some_and(|suffix| {
            !suffix.is_empty() && suffix.bytes().all(|digit| digit.is_ascii_digit())
        })
}

fn binding_invalid(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::InvalidData
    ) || error.raw_os_error().is_some_and(|code| {
        [
            Errno::ENODEV,
            Errno::ENXIO,
            Errno::ENOTDIR,
            Errno::ELOOP,
            Errno::EINVAL,
        ]
        .iter()
        .any(|errno| code == *errno as i32)
    })
}

fn absence_on_invalid_binding(result: io::Result<bool>) -> io::Result<bool> {
    match result {
        Err(error) if binding_invalid(&error) => Ok(false),
        result => result,
    }
}

fn open_directory(path: &Path, flags: OFlag) -> io::Result<File> {
    open(
        path,
        flags | OFlag::O_CLOEXEC | OFlag::O_DIRECTORY,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(io::Error::from)
}

fn open_attribute(directory: &File, attr: &str, flags: OFlag) -> io::Result<File> {
    if !valid_attribute(attr) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid hwmon attribute '{attr}'"),
        ));
    }
    openat(
        directory,
        attr,
        flags | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(io::Error::from)
}

fn read_attribute(directory: &File, attr: &str) -> io::Result<String> {
    let mut value = String::new();
    open_attribute(directory, attr, OFlag::O_RDONLY)?.read_to_string(&mut value)?;
    Ok(value)
}

fn proc_fd_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn descriptor_path(directory: &File) -> io::Result<PathBuf> {
    let path = fs::read_link(proc_fd_path(directory))?;
    if !path.is_absolute() || path.as_os_str().as_encoded_bytes().ends_with(b" (deleted)") {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "hwmon directory was removed",
        ));
    }
    Ok(path)
}

fn device_identity(directory: &File, class_root: &Path) -> io::Result<PathBuf> {
    match readlinkat(directory, "device") {
        Ok(_) => {
            // Resolve a relative sysfs device link from the already-open instance.
            let device = openat(
                directory,
                "device",
                OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
                Mode::empty(),
            )?;
            descriptor_path(&File::from(device))
        }
        Err(Errno::ENOENT) => {
            let instance = descriptor_path(directory)?;
            let parent = instance.parent().filter(|_| {
                !instance.starts_with(class_root)
                    && instance.file_name().is_some_and(is_hwmon_entry)
            });
            let identity = parent.and_then(|parent| {
                if parent.file_name() == Some(OsStr::new("hwmon")) {
                    parent.parent()
                } else {
                    Some(parent)
                }
            });
            identity
                .filter(|identity| identity.parent().is_some())
                .map(Path::to_path_buf)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "hwmon directory has no stable device identity",
                    )
                })
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) struct ChannelLock {
    _lock: Flock<File>,
}

impl ChannelLock {
    pub(crate) fn acquire(
        lock_dir: &Path,
        device: &Device,
        attr: &str,
        role: &str,
        fan: &str,
    ) -> io::Result<Self> {
        if !device.is_present(attr)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("PWM attribute '{attr}' is unavailable"),
            ));
        }
        let directory = lock_directory(lock_dir)?;
        let filename = format!("pwm-{:016x}.lock", lock_key(device.identity(), attr));
        let file = File::from(openat(
            &directory,
            filename.as_str(),
            OFlag::O_RDWR
                | OFlag::O_CREAT
                | OFlag::O_CLOEXEC
                | OFlag::O_NOFOLLOW
                | OFlag::O_NONBLOCK,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.uid() != Uid::effective().as_raw()
            || metadata.mode() & 0o022 != 0
            || metadata.nlink() != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("unsafe PWM lock file '{filename}'"),
            ));
        }
        let mut lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((file, Errno::EWOULDBLOCK)) => {
                let mut holder = String::new();
                let _ = file.take(512).read_to_string(&mut holder);
                let holder = if holder.trim().is_empty() {
                    "holder metadata unavailable"
                } else {
                    holder.trim()
                };
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("PWM channel is busy ({holder})"),
                ));
            }
            Err((_, error)) => return Err(error.into()),
        };
        lock.set_len(0)?;
        writeln!(lock, "pid={} role={role} fan={fan:?}", std::process::id())?;
        Ok(Self { _lock: lock })
    }
}

pub(crate) fn prepare_lock_directory(path: &Path) -> io::Result<()> {
    lock_directory(path).map(|_| ())
}

fn lock_directory(path: &Path) -> io::Result<File> {
    let created = match DirBuilder::new().mode(0o755).create(path) {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(error) => return Err(error),
    };
    let directory = open_directory(path, OFlag::O_PATH | OFlag::O_NOFOLLOW)?;
    let uid = Uid::effective();
    let unsafe_directory = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("unsafe PWM lock directory {}", path.display()),
        )
    };
    if directory.metadata()?.uid() != uid.as_raw() {
        return Err(unsafe_directory());
    }
    if created {
        // Follow the descriptor link so permissions apply to the opened directory
        // even under a restrictive umask or if its name changes concurrently.
        let anchored_path = proc_fd_path(&directory);
        if uid.is_root() {
            chown(&anchored_path, None, Some(0))?;
        }
        fs::set_permissions(&anchored_path, fs::Permissions::from_mode(0o755))?;
    }
    let metadata = directory.metadata()?;
    if (uid.is_root() && metadata.gid() != 0) || metadata.mode() & 0o022 != 0 {
        return Err(unsafe_directory());
    }
    Ok(directory)
}

fn lock_key(device: &Path, attr: &str) -> u64 {
    // Stable FNV-1a across process starts. A hash collision only adds contention.
    device
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .copied()
        .chain([0])
        .chain(attr.bytes())
        .fold(0xcbf29ce484222325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        os::unix::fs::symlink,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT_ID: AtomicU64 = AtomicU64::new(0);
            loop {
                let root = std::env::temp_dir().join(format!(
                    "rustyfan-hwmon-{}-{}",
                    std::process::id(),
                    NEXT_ID.fetch_add(1, Ordering::Relaxed),
                ));
                match DirBuilder::new().mode(0o700).create(&root) {
                    Ok(()) => {
                        fs::create_dir_all(root.join("class/hwmon")).unwrap();
                        return Self(root);
                    }
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("could not create fixture: {error}"),
                }
            }
        }

        fn instance(&self, device: &str, slot: &str, with_device_link: bool) -> PathBuf {
            let instance = self.0.join("devices").join(device).join("hwmon").join(slot);
            fs::create_dir_all(&instance).unwrap();
            if with_device_link {
                symlink("../..", instance.join("device")).unwrap();
            }
            fs::write(instance.join("name"), "chip\n").unwrap();
            fs::write(instance.join("pwm1"), "25").unwrap();
            instance
        }

        fn link(&self, device: &str, slot: &str) {
            symlink(
                format!("../../devices/{device}/hwmon/{slot}"),
                self.0.join("class/hwmon").join(slot),
            )
            .unwrap();
        }

        fn resolver(&self) -> HwmonRoot {
            HwmonRoot::new(&self.0.join("class/hwmon"))
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn opened_instance_and_stable_identity_survive_renumbering() {
        let fixture = Fixture::new();
        let old_path = fixture.instance("original", "hwmon1", true);
        fixture.link("original", "hwmon1");
        let resolver = fixture.resolver();
        let original = resolver.bind("chip", None).unwrap();

        let new_path = old_path.with_file_name("hwmon8");
        fs::rename(&old_path, &new_path).unwrap();
        fs::remove_file(fixture.0.join("class/hwmon/hwmon1")).unwrap();
        let other = fixture.instance("replacement", "hwmon1", true);
        fixture.link("replacement", "hwmon1");
        fixture.link("original", "hwmon8");

        assert!(!original.current().unwrap());
        assert!(resolver.bind("chip", None).is_err());
        original.write("pwm1", "200").unwrap();
        assert_eq!(fs::read_to_string(other.join("pwm1")).unwrap(), "25");
        assert_eq!(fs::read_to_string(new_path.join("pwm1")).unwrap(), "200");

        let rebound = resolver.bind("chip", Some(original.identity())).unwrap();
        assert!(rebound.current().unwrap());
        assert!(rebound.path().ends_with("hwmon8"));
        assert_eq!(original.identity(), rebound.identity());
    }

    #[test]
    fn attribute_path_escape_and_symlinks_are_rejected() {
        let fixture = Fixture::new();
        let instance = fixture.instance("original", "hwmon1", true);
        fixture.link("original", "hwmon1");
        let device = fixture.resolver().bind("chip", None).unwrap();

        for attr in ["", ".", "..", "../pwm1", "/pwm1", "subdir/pwm1"] {
            assert!(parse_spec(&format!("chip/{attr}")).is_err());
            assert!(device.write(attr, "255").is_err());
        }
        assert_eq!(parse_spec("chip/pwm1"), Ok(("chip", "pwm1")));

        symlink("pwm1", instance.join("pwm2")).unwrap();
        assert!(!device.is_present("pwm2").unwrap());
        assert!(device.write("pwm2", "255").is_err());
        assert_eq!(fs::read_to_string(instance.join("pwm1")).unwrap(), "25");
    }

    #[test]
    fn invalid_binding_allows_rediscovery_past_an_invalid_slot() {
        let fixture = Fixture::new();
        let old_path = fixture.instance("original", "hwmon1", true);
        fixture.link("original", "hwmon1");
        let resolver = fixture.resolver();
        let original = resolver.bind("chip", None).unwrap();
        let device_link = old_path.join("device");

        fs::remove_file(&device_link).unwrap();
        fs::write(&device_link, "invalid link replacement").unwrap();
        assert!(!original.current().unwrap());
        assert!(!original.is_present("pwm1").unwrap());
        assert!(original.write("pwm1", "255").is_err());
        assert_eq!(fs::read_to_string(old_path.join("pwm1")).unwrap(), "25");

        fs::remove_file(&device_link).unwrap();
        symlink("../..", &device_link).unwrap();
        fs::rename(&old_path, old_path.with_file_name("hwmon8")).unwrap();
        let old_slot = fixture.0.join("class/hwmon/hwmon1");
        fs::remove_file(&old_slot).unwrap();
        fs::write(old_slot, "not a device directory").unwrap();
        fixture.link("original", "hwmon8");
        assert!(resolver.bind("chip", Some(original.identity())).is_ok());
    }

    #[test]
    fn binding_checks_preserve_transient_io_errors() {
        let error = absence_on_invalid_binding(Err(io::Error::from(Errno::EIO))).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(Errno::EIO as i32));
    }

    #[test]
    fn canonical_class_target_supplies_fallback_identity() {
        let fixture = Fixture::new();
        fixture.instance("original", "hwmon1", false);
        fixture.link("original", "hwmon1");
        let device = fixture.resolver().bind("chip", None).unwrap();
        assert_eq!(device.identity(), fixture.0.join("devices/original"));

        let unverified = fixture.0.join("class/hwmon/hwmon2");
        fs::create_dir(&unverified).unwrap();
        fs::write(unverified.join("name"), "unverified").unwrap();
        let error = fixture.resolver().bind("unverified", None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("unverified hwmon device"));
    }

    #[test]
    fn channel_lock_reports_holder_and_releases_on_drop() {
        let fixture = Fixture::new();
        fixture.instance("original", "hwmon1", true);
        fixture.link("original", "hwmon1");
        let device = fixture.resolver().bind("chip", None).unwrap();
        let dir = fixture.0.join("locks");

        let lock = ChannelLock::acquire(&dir, &device, "pwm1", "daemon", "first").unwrap();
        let result = ChannelLock::acquire(&dir, &device, "pwm1", "calibration", "second");
        let Err(error) = result else {
            panic!("second lock unexpectedly acquired");
        };
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(error.to_string().contains("role=daemon fan=\"first\""));
        assert!(error.to_string().contains(&std::process::id().to_string()));

        drop(lock);
        let _calibration =
            ChannelLock::acquire(&dir, &device, "pwm1", "calibration", "second").unwrap();
    }

    #[test]
    fn lock_directory_has_explicit_mode_and_rejects_unsafe_existing_paths() {
        let fixture = Fixture::new();
        let dir = fixture.0.join("locks");
        prepare_lock_directory(&dir).unwrap();
        let metadata = fs::metadata(&dir).unwrap();
        assert_eq!(metadata.mode() & 0o777, 0o755);
        assert_eq!(metadata.uid(), Uid::effective().as_raw());
        if Uid::effective().is_root() {
            assert_eq!(metadata.gid(), 0);
        }

        let alias = fixture.0.join("alias");
        symlink(&dir, &alias).unwrap();
        assert!(prepare_lock_directory(&alias).is_err());

        fs::set_permissions(&dir, fs::Permissions::from_mode(0o775)).unwrap();
        let error = prepare_lock_directory(&dir).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(fs::metadata(&dir).unwrap().mode() & 0o777, 0o775);
    }
}
