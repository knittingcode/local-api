use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    env, fs,
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub const MAX_DOCUMENT: usize = 262_144;
pub const MAX_EXECUTABLE: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub struct Paths {
    pub config: PathBuf,
    pub data: PathBuf,
    pub runtime: PathBuf,
}

impl Paths {
    pub fn from_env() -> Result<Self> {
        fn base(name: &str, fallback: Option<PathBuf>) -> Result<PathBuf> {
            let path = env::var_os(name)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .or(fallback)
                .with_context(|| format!("{name} is required"))?;
            ensure!(path.is_absolute(), "{name} must be absolute");
            Ok(path.join("local-api"))
        }

        let home = PathBuf::from(env::var_os("HOME").context("HOME is required")?);
        Ok(Self {
            config: base("XDG_CONFIG_HOME", Some(home.join(".config")))?,
            data: base("XDG_DATA_HOME", Some(home.join(".local/share")))?,
            runtime: base("XDG_RUNTIME_DIR", None)?,
        })
    }

    pub fn initialize(&self) -> Result<()> {
        private_dir(&self.config)?;
        private_dir(&self.data)?;
        verify_private_dir(self.runtime.parent().context("missing XDG_RUNTIME_DIR")?)?;
        private_dir(&self.runtime)?;
        private_dir(&self.approvals())?;
        private_dir(&self.bundles())?;
        let _lock = lock(&self.config.join("settings.lock"))?;
        for name in ["read.token", "write.token"] {
            let path = self.config.join(name);
            if !path.try_exists()? {
                let mut random = [0; 32];
                getrandom::fill(&mut random)
                    .map_err(|_| anyhow::anyhow!("OS randomness unavailable"))?;
                let token: String = random.iter().map(|b| format!("{b:02x}")).collect();
                atomic(&path, token.as_bytes(), 0o600)?;
            }
            token_digest(&path)?;
        }
        Ok(())
    }

    pub fn approvals(&self) -> PathBuf {
        self.config.join("plugins")
    }

    pub fn bundles(&self) -> PathBuf {
        self.data.join("bundles")
    }

    pub fn control(&self) -> PathBuf {
        self.runtime.join("control.sock")
    }
}

pub fn uid() -> u32 {
    // SAFETY: geteuid has no arguments or memory access requirements.
    unsafe { libc::geteuid() }
}

pub fn private_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e.into()),
    }
    verify_private_dir(path)
}

pub fn verify_private_dir(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_dir() && metadata.uid() == uid() && metadata.mode() & 0o777 == 0o700,
        "expected owner-only directory at {}",
        path.display()
    );
    Ok(())
}

pub fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.uid() == uid() && metadata.mode() & 0o777 == 0o600,
        "invalid lock permissions"
    );
    fs2::FileExt::try_lock_exclusive(&file).context("another operation holds the lock")?;
    Ok(file)
}

pub fn read(path: &Path, max: usize, private: bool) -> Result<Vec<u8>> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.len() <= max as u64,
        "invalid file type or size"
    );
    ensure!(
        !private || (meta.uid() == uid() && meta.mode() & 0o077 == 0),
        "file permissions allow access by another user"
    );
    let mut bytes = Vec::new();
    file.take(max as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= max, "file exceeds size limit");
    Ok(bytes)
}

pub fn atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let parent = path.parent().context("missing parent directory")?;
    let temporary = parent.join(format!(".{}", Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn token_digest(path: &Path) -> Result<[u8; 32]> {
    let bytes = read(path, 64, true)?;
    ensure!(
        bytes.len() == 64
            && bytes
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b)),
        "invalid token format"
    );
    Ok(Sha256::digest(bytes).into())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub id: String,
    pub manifest_sha256: String,
    pub executable_sha256: String,
    pub approved_scopes: BTreeSet<String>,
    pub alias: bool,
    pub enabled: bool,
}

impl Approval {
    pub fn directory(&self, paths: &Paths) -> PathBuf {
        paths.bundles().join(format!(
            "{}-{}",
            self.manifest_sha256, self.executable_sha256
        ))
    }

    pub fn store(&self, paths: &Paths) -> Result<()> {
        ensure!(valid_id(&self.id), "invalid plugin ID");
        atomic(
            &paths.approvals().join(&self.id),
            &serde_json::to_vec_pretty(self)?,
            0o600,
        )
    }

    pub fn load(paths: &Paths, id: &str) -> Result<Self> {
        ensure!(valid_id(id), "invalid plugin ID");
        let record: Self =
            serde_json::from_slice(&read(&paths.approvals().join(id), MAX_DOCUMENT, true)?)?;
        ensure!(
            record.id == id
                && is_digest(&record.manifest_sha256)
                && is_digest(&record.executable_sha256),
            "invalid approval record"
        );
        Ok(record)
    }
}

pub fn valid_id(id: &str) -> bool {
    id.len() <= 80
        && id.split('.').all(|part| {
            part.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

pub fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Resolve a bundle file without accepting symlink components.
pub fn bundle_file(root: &Path, relative: &str) -> Result<PathBuf> {
    ensure!(
        fs::symlink_metadata(root)?.is_dir(),
        "bundle root must be a directory"
    );
    let mut path = root.to_path_buf();
    let mut components = relative.split('/').peekable();
    while let Some(part) = components.next() {
        ensure!(
            part.as_bytes()
                .first()
                .is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')),
            "invalid bundle path"
        );
        path.push(part);
        let meta = fs::symlink_metadata(&path)?;
        ensure!(
            if components.peek().is_some() {
                meta.is_dir()
            } else {
                meta.is_file()
            },
            "invalid bundle entry"
        );
    }
    Ok(path)
}
