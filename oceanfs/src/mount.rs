//! One worker per mount. The Linux mount namespace is the session
//! registry. The worker's stdout pipe is used only for the startup handshake.
use anyhow::{Context, Result, bail, ensure};
use fuser::{Config, MountOption, Session};
use mysql_async::{OptsBuilder, Pool, PoolConstraints};
use nix::{errno::Errno, mount::umount, unistd::setsid};
use oceanfs::{
    VolumeSession,
    catalog::{self, Workspace},
    fuse::OceanFs,
    volume::Volume,
};
use std::{
    ffi::OsStr,
    fs,
    io::{BufRead, BufReader, Write},
    os::{
        linux::net::SocketAddrExt,
        unix::{
            ffi::OsStrExt,
            net::{SocketAddr, UnixListener},
        },
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const PREFIX: &str = "oceanfs-";
const WORKERS: usize = 4;

// mountinfo escapes whitespace and backslash even in non-UTF-8 paths.
fn decode(raw: &[u8]) -> PathBuf {
    let mut path = Vec::with_capacity(raw.len());
    let mut bytes = raw;
    while !bytes.is_empty() {
        if let [
            b'\\',
            a @ b'0'..=b'3',
            b @ b'0'..=b'7',
            c @ b'0'..=b'7',
            rest @ ..,
        ] = bytes
        {
            path.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
            bytes = rest;
        } else {
            path.push(bytes[0]);
            bytes = &bytes[1..];
        }
    }
    OsStr::from_bytes(&path).into()
}

fn parse(line: &[u8]) -> Option<(PathBuf, Option<Volume>)> {
    let mut fields = line.split(|b| *b == b' ');
    let path = decode(fields.nth(4)?);
    fields.find(|field| *field == b"-")?;
    let kind = fields.next()?;
    let source = fields.next()?;
    let volume = (|| {
        if !matches!(kind, b"fuse" | b"fuse.oceanfs") {
            return None;
        }
        let hex = source
            .strip_prefix(PREFIX.as_bytes())?
            .strip_prefix(b"ofs_v_")?;
        if hex.len() != 32 {
            return None;
        }
        Some(Volume(
            u128::from_str_radix(std::str::from_utf8(hex).ok()?, 16)
                .ok()?
                .to_be_bytes(),
        ))
    })();
    Some((path, volume))
}

fn mounts() -> Result<Vec<(PathBuf, Option<Volume>)>> {
    Ok(fs::read("/proc/self/mountinfo")?
        .split(|b| *b == b'\n')
        .filter_map(parse)
        .collect())
}

pub fn active() -> Result<std::collections::HashMap<Volume, PathBuf>> {
    Ok(mounts()?
        .into_iter()
        .filter_map(|(path, volume)| Some((volume?, path)))
        .collect())
}

pub fn start(name: &Workspace, path: &Path, read_only: bool) -> Result<()> {
    let path = path.canonicalize().context("resolve mountpoint")?;
    ensure!(
        path.to_str().is_some(),
        "mountpoint must be UTF-8 for JSON output"
    );
    let mut worker = Command::new(std::env::current_exe()?)
        .arg("serve")
        .args(read_only.then_some("--read-only"))
        .args(["--", name.as_str()])
        .arg(path)
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut status = String::new();
    BufReader::new(worker.stdout.take().unwrap()).read_line(&mut status)?;
    if status != "READY\n" {
        let exit = worker.wait()?;
        bail!("mount worker exited ({exit}): {}", status.trim());
    }
    Ok(())
}

pub async fn serve(name: Workspace, path: PathBuf, read_only: bool) -> Result<()> {
    let result = run(name, path, read_only).await;
    if let Err(error) = &result {
        // The parent closes this pipe once it has seen READY.
        let _ = writeln!(std::io::stdout(), "{error:#}");
    }
    result
}

async fn run(name: Workspace, path: PathBuf, read_only: bool) -> Result<()> {
    setsid()?;
    let opts = super::options()?;
    // All writes use explicit transactions. Keep prepared statements between requests.
    let pool_opts = opts
        .pool_opts()
        .clone()
        .with_reset_connection(false)
        .with_inactive_connection_ttl(std::time::Duration::from_secs(30))
        .with_constraints(PoolConstraints::new(1, WORKERS).unwrap());
    let pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(pool_opts));
    let volume = catalog::resolve(&mut pool.get_conn().await?, &name)
        .await?
        .with_context(|| format!("unknown workspace: {}", name.as_str()))?;
    let source = format!("{PREFIX}{}", volume.database());
    let guard = UnixListener::bind_addr(&SocketAddr::from_abstract_name(source.as_bytes())?)
        .context("workspace is already mounting")?;
    let dir = fs::File::open(&path)?;
    dir.try_lock().context("mountpoint is busy")?;
    for (mounted, id) in mounts()? {
        ensure!(mounted != path, "mountpoint is already in use");
        ensure!(id != Some(volume), "workspace is already mounted");
    }
    ensure!(
        fs::read_dir(&path)?.next().is_none(),
        "mountpoint must be empty"
    );
    let mut config = Config::default();
    config.n_threads = Some(WORKERS);
    config.mount_options = vec![
        MountOption::FSName(source),
        MountOption::Subtype("oceanfs".into()),
        if read_only {
            MountOption::RO
        } else {
            MountOption::RW
        },
        MountOption::NoAtime,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
    ];
    let storage = VolumeSession::new(volume, pool, read_only).await?;
    let session = Session::new(OceanFs::new(storage), &path, &config)?.spawn()?;
    // Keep Tokio's I/O driver running while the kernel calls back for getattr.
    tokio::task::spawn_blocking(move || -> Result<()> {
        ensure!(path.metadata()?.is_dir(), "mounted root is not a directory");
        drop((dir, guard));
        writeln!(std::io::stdout(), "READY")?;
        session.join()?;
        Ok(())
    })
    .await?
}

pub fn stop(path: &Path) -> Result<()> {
    let path = path.canonicalize()?;
    let table = mounts()?;
    let mut found = table.iter().filter(|(p, _)| *p == path);
    ensure!(
        matches!(found.next(), Some((_, Some(_)))) && found.next().is_none(),
        "expected an OceanFS mount without stacked mounts"
    );
    match umount(&path) {
        Ok(()) => Ok(()),
        Err(Errno::EPERM) => {
            let status = Command::new("fusermount3")
                .args(["-u", "--"])
                .arg(path)
                .status()?;
            ensure!(status.success(), "fusermount3 failed ({status})");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn match_only_oceanfs_and_decode_mountpoint() {
        let line = br"9 1 0:1 / /a\040b\134c ro shared:1 - fuse.oceanfs oceanfs-ofs_v_01010101010101010101010101010101 ro";
        assert_eq!(
            parse(line),
            Some((PathBuf::from(r"/a b\c"), Some(Volume([1; 16]))))
        );
        assert_eq!(
            parse(b"1 2 0:1 / /mnt ro - fuse.sshfs host ro").unwrap().1,
            None
        );
    }
}
