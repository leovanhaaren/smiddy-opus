//! Locations under `SMIDDY_HOME` and the ownership checks that guard them.
//!
//! The socket grants shell authority (later stories add tools), so the run,
//! data and log directories must be private to the current user.

use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct Paths {
    pub home: PathBuf,
    pub run: PathBuf,
    pub data: PathBuf,
    pub logs: PathBuf,
    pub prompts: PathBuf,
    /// Unsent composer drafts the client keeps across detach, per session.
    pub drafts: PathBuf,
    pub socket: PathBuf,
    pub lock: PathBuf,
    pub pid: PathBuf,
    pub db: PathBuf,
    pub daemon_log: PathBuf,
    pub config: PathBuf,
    pub system_prompt: PathBuf,
    pub secrets: PathBuf,
}

impl Paths {
    pub fn resolve() -> Result<Self, String> {
        let home = match std::env::var_os("SMIDDY_HOME") {
            Some(v) if !v.is_empty() => PathBuf::from(v),
            _ => {
                let user_home = std::env::var_os("HOME")
                    .filter(|v| !v.is_empty())
                    .ok_or("neither SMIDDY_HOME nor HOME is set")?;
                PathBuf::from(user_home).join(".smiddy")
            }
        };
        let home = if home.is_absolute() {
            home
        } else {
            std::env::current_dir()
                .map_err(|e| format!("cannot resolve SMIDDY_HOME: {e}"))?
                .join(home)
        };
        Ok(Self::at(home))
    }

    pub fn at(home: PathBuf) -> Self {
        let run = home.join("run");
        let data = home.join("data");
        let logs = home.join("logs");
        let prompts = home.join("prompts");
        Self {
            socket: run.join("smiddy.sock"),
            lock: run.join("daemon.lock"),
            pid: run.join("daemon.pid"),
            db: data.join("events.sqlite"),
            daemon_log: logs.join("daemon.log"),
            config: home.join("config.json"),
            system_prompt: prompts.join("system.md"),
            secrets: home.join("secrets.json"),
            drafts: home.join("drafts"),
            home,
            run,
            data,
            logs,
            prompts,
        }
    }

    /// Check an existing layout without creating anything, before a client
    /// trusts a socket it finds. `Ok(false)` when the run directory is absent.
    pub fn check_existing(&self) -> Result<bool, String> {
        check_socket_len(&self.socket)?;
        match fs::symlink_metadata(&self.run) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(format!("cannot inspect {}: {e}", self.run.display())),
            Ok(_) => {}
        }
        check_dir(&self.home, false)?;
        check_dir(&self.run, true)?;
        Ok(true)
    }

    /// Create missing directories owner-only and refuse unsafe existing ones.
    pub fn prepare(&self) -> Result<(), String> {
        check_socket_len(&self.socket)?;
        ensure_dir(&self.home, false)?;
        for dir in [&self.run, &self.data, &self.logs] {
            ensure_dir(dir, true)?;
        }
        ensure_dir(&self.prompts, false)?;
        Ok(())
    }
}

fn check_socket_len(socket: &Path) -> Result<(), String> {
    // sun_path is 104 bytes on macOS and 108 on Linux, including the NUL.
    let addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    let max = addr.sun_path.len() - 1;
    let len = socket.as_os_str().len();
    if len > max {
        return Err(format!(
            "socket path {} is {len} bytes; the limit is {max}. Set SMIDDY_HOME to a shorter directory",
            socket.display()
        ));
    }
    Ok(())
}

fn ensure_dir(dir: &Path, private: bool) -> Result<(), String> {
    match fs::symlink_metadata(dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)
                .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
            check_dir(dir, private)
        }
        Err(e) => Err(format!("cannot inspect {}: {e}", dir.display())),
        Ok(_) => check_dir(dir, private),
    }
}

fn check_dir(dir: &Path, private: bool) -> Result<(), String> {
    let meta =
        fs::symlink_metadata(dir).map_err(|e| format!("cannot inspect {}: {e}", dir.display()))?;
    if meta.file_type().is_symlink() && private {
        return Err(format!("refusing {}: it is a symlink", dir.display()));
    }
    let meta = fs::metadata(dir).map_err(|e| format!("cannot inspect {}: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!("refusing {}: not a directory", dir.display()));
    }
    if meta.uid() != euid() {
        return Err(format!("refusing {}: owned by another user", dir.display()));
    }
    if private && meta.permissions().mode() & 0o077 != 0 {
        return Err(format!(
            "refusing {}: permissions {:o} allow other users; run chmod 700 on it",
            dir.display(),
            meta.permissions().mode() & 0o777
        ));
    }
    if !private && meta.permissions().mode() & 0o022 != 0 {
        return Err(format!(
            "refusing {}: writable by other users; run chmod go-w on it",
            dir.display()
        ));
    }
    Ok(())
}

pub fn euid() -> u32 {
    unsafe { libc::geteuid() }
}

#[derive(Debug, PartialEq)]
pub enum SocketState {
    Absent,
    OwnedSocket,
}

/// Inspect the socket path without following links.
pub fn socket_state(socket: &Path) -> Result<SocketState, String> {
    match fs::symlink_metadata(socket) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(SocketState::Absent),
        Err(e) => Err(format!("cannot inspect {}: {e}", socket.display())),
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(format!(
                    "refusing {}: exists but is not a socket",
                    socket.display()
                ));
            }
            if meta.uid() != euid() {
                return Err(format!(
                    "refusing {}: socket owned by another user",
                    socket.display()
                ));
            }
            Ok(SocketState::OwnedSocket)
        }
    }
}

/// Read `secrets.json`: opened without following links, then checked on the
/// opened descriptor (regular, owned by us, mode 600), so a file swapped in
/// after the check is never read.
pub fn read_secret_file(path: &Path) -> Result<String, String> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    let refuse = || {
        format!(
            "refusing {}: it must be a regular file you own with mode 600",
            path.display()
        )
    };
    let mut f = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| match e.raw_os_error() {
            Some(libc::ELOOP) => refuse(),
            _ => format!("cannot read {}: {e}", path.display()),
        })?;
    let meta = f.metadata().map_err(|_| refuse())?;
    if !meta.is_file() || meta.uid() != euid() || meta.permissions().mode() & 0o077 != 0 {
        return Err(refuse());
    }
    let mut text = String::new();
    f.read_to_string(&mut text)
        .map_err(|_| format!("cannot read {}", path.display()))?;
    Ok(text)
}

/// Open a private file for writing without following links, refusing
/// anything but a regular file we own. `truncate` replaces the contents
/// (only after the checks), otherwise writes append.
pub fn open_private(path: &Path, truncate: bool) -> Result<fs::File, String> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut o = fs::OpenOptions::new();
    o.create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    if truncate {
        o.write(true);
    } else {
        o.append(true);
    }
    let f = o.open(path).map_err(|e| match e.raw_os_error() {
        Some(libc::ELOOP) => format!("refusing {}: it is a symlink", path.display()),
        _ => format!("cannot open {}: {e}", path.display()),
    })?;
    let meta = f
        .metadata()
        .map_err(|e| format!("cannot inspect {}: {e}", path.display()))?;
    if !meta.is_file() || meta.uid() != euid() {
        return Err(format!(
            "refusing {}: not a regular file you own",
            path.display()
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        f.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("cannot restrict {}: {e}", path.display()))?;
    }
    if truncate {
        f.set_len(0)
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    Ok(f)
}

/// Where the client keeps a session's unsent draft; `None` for an id that
/// is not a plain file name.
pub fn draft_path(paths: &Paths, session: &str) -> Option<PathBuf> {
    let ok = !session.is_empty()
        && session.len() <= 64
        && session
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    ok.then(|| paths.drafts.join(format!("{session}.txt")))
}

/// Save (or, when empty, remove) a session's draft, owner-only.
pub fn save_draft(paths: &Paths, session: &str, text: &str) -> Result<(), String> {
    use std::io::Write;
    let Some(path) = draft_path(paths, session) else {
        return Err("cannot save the draft: unexpected session id".into());
    };
    if text.is_empty() {
        let _ = fs::remove_file(&path);
        return Ok(());
    }
    ensure_dir(&paths.drafts, true)?;
    let mut f = open_private(&path, true)?;
    f.write_all(text.as_bytes())
        .map_err(|e| format!("cannot save the draft: {e}"))
}

/// Take a session's saved draft, removing the file.
pub fn take_draft(paths: &Paths, session: &str) -> Option<String> {
    let path = draft_path(paths, session)?;
    check_dir(&paths.drafts, true).ok()?;
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.is_file() || meta.uid() != euid() {
        return None;
    }
    let text = fs::read_to_string(&path).ok()?;
    let _ = fs::remove_file(&path);
    Some(text)
}

/// Device and inode of a path, without following links.
pub fn identity(path: &Path) -> Option<(u64, u64)> {
    fs::symlink_metadata(path).ok().map(|m| (m.dev(), m.ino()))
}
