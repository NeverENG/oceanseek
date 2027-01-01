//! One worker per mount. The Linux mount namespace is the session
//! registry. The worker's stdout pipe is used only for the startup handshake.
use anyhow::{Context, Result, bail, ensure};
use fuser::{Config, MountOption, Session};
use mysql_async::{OptsBuilder, Pool, PoolConstraints};
use nix::{errno::Errno, mount::umount, unistd::setsid};
use oceanfs::{
    VolumeSession,
    catalog::Workspace,
    fuse::OceanFs,
    lifecycle::Guard,
    mountinfo::{PREFIX, mounts},
};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const WORKERS: usize = 4;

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
    let io_timeout = match std::env::var("OCEANFS_IO_TIMEOUT_MS") {
        Ok(value) => Duration::from_millis(
            value
                .parse::<NonZeroU32>()
                .context("OCEANFS_IO_TIMEOUT_MS must be a positive integer")?
                .get()
                .into(),
        ),
        Err(std::env::VarError::NotPresent) => Duration::from_secs(30),
        Err(e) => return Err(e.into()),
    };
    let opts = super::options()?;
    // All writes use explicit transactions. Keep prepared statements between requests.
    let pool_opts = opts
        .pool_opts()
        .clone()
        .with_reset_connection(false)
        .with_inactive_connection_ttl(Duration::from_secs(30))
        .with_constraints(PoolConstraints::new(1, WORKERS).unwrap());
    let pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(pool_opts));
    let guard = tokio::time::timeout(io_timeout, async {
        Guard::resolve(&mut pool.get_conn().await?, &name).await
    })
    .await
    .context("workspace lookup timed out")??;
    let volume = guard.volume();
    let source = format!("{PREFIX}{}", volume.database());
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
    let (worker, storage) = tokio::time::timeout(io_timeout, async {
        let worker = guard.prepare_mount(&mut pool.get_conn().await?).await?;
        // One process owns precisely one FUSE connection. Close all its fds
        // on uncertain commit, leaving a disconnected mount for explicit recovery.
        let storage = VolumeSession::new(volume, pool, read_only, io_timeout, |error| {
            eprintln!("oceanfs: COMMIT failed, unmount and verify the volume: {error}");
            std::process::exit(1)
        })
        .await?;
        Ok::<_, anyhow::Error>((worker, storage))
    })
    .await
    .context("volume initialization timed out")??;
    let session = Session::new(OceanFs::new(storage), &path, &config)?.spawn()?;
    // Keep Tokio's I/O driver running while the kernel calls back for getattr.
    tokio::task::spawn_blocking(move || -> Result<()> {
        let _worker = worker;
        ensure!(path.metadata()?.is_dir(), "mounted root is not a directory");
        drop((dir, guard));
        writeln!(std::io::stdout(), "READY")?;
        session.join()?;
        Ok(())
    })
    .await?
}

pub fn stop(path: &Path) -> Result<()> {
    // A disconnected FUSE root may reject stat. Resolve its parent first.
    let path = std::path::absolute(path)?;
    let path = match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => parent.canonicalize()?.join(name),
        _ => path,
    };
    let path = path.canonicalize().unwrap_or(path);
    let mounted = || -> Result<_> {
        let table = mounts()?;
        let mut found = table.into_iter().filter(|(p, _)| *p == path);
        let volume = found
            .next()
            .and_then(|(_, v)| v)
            .context("expected an OceanFS mount")?;
        ensure!(found.next().is_none(), "stacked mounts");
        Ok(volume)
    };
    let volume = mounted()?;
    let _guard = Guard::lock(volume)?;
    ensure!(mounted()? == volume, "mount changed");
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
