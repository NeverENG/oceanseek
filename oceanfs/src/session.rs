//! One mounted volume. Synchronous callers run on bounded worker threads.
//! The session owns connections, transaction boundaries, open references and
//! the metadata generation. Neither workspace names nor FUSE replies enter here.
mod namespace;
mod write;

use crate::{
    namespace::{Directory, Entry, Siblings},
    object::Object,
    volume::Volume,
};
use futures_util::FutureExt;
use mysql_async::{Conn, Pool, Transaction, TxOpts, prelude::Queryable};
pub(crate) use namespace::Change;
use namespace::References;
use nix::errno::Errno;
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime::Handle,
    time::{Instant, timeout_at},
};
pub(crate) use write::{Edit, Mtime};

#[derive(Debug)]
pub(crate) struct Failure(pub Errno);
pub(crate) type Result<T> = std::result::Result<T, Failure>;

impl From<mysql_async::Error> for Failure {
    fn from(error: mysql_async::Error) -> Self {
        let code = match error {
            mysql_async::Error::Server(e) => match e.code {
                1062 => Errno::EEXIST,
                1114 => Errno::ENOSPC,
                1153 | 1406 => Errno::EFBIG,
                _ => Errno::EIO,
            },
            _ => Errno::EIO,
        };
        Self(code)
    }
}

fn nanos(time: SystemTime) -> Result<i64> {
    let ns = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    ns.try_into().map_err(|_| Failure(Errno::EINVAL))
}

/// Bound to one physical volume for the lifetime of a Linux mount.
pub struct VolumeSession {
    epoch: AtomicU64,
    next_inode: AtomicU64,
    refs: Mutex<HashMap<u64, References>>,
    read_only: bool,
    native_append: bool,
    volume: Volume,
    pool: Pool,
    runtime: Handle,
    io_timeout: Duration,
    commit_failed: fn(Errno) -> !,
}

impl VolumeSession {
    /// A failed COMMIT can leave the kernel with stale dentries and file
    /// lengths. The mount owner must disconnect this session before replying.
    pub async fn new(
        volume: Volume,
        pool: Pool,
        read_only: bool,
        io_timeout: Duration,
        commit_failed: fn(Errno) -> !,
    ) -> anyhow::Result<Self> {
        use anyhow::Context;
        let (next_inode, native_append) = if read_only {
            (0, false)
        } else {
            let mut db = pool.get_conn().await?;
            let (last, version): (u64, String) = db
                .query_first(format!(
                    "SELECT MAX(id), VERSION() FROM {}.files",
                    volume.database()
                ))
                .await?
                .context("volume has no root")?;
            // MariaDB is used for local FUSE tests. Never retry an ambiguous
            // OceanSeek append through a different write path.
            (
                last.checked_add(1).context("inode space exhausted")?,
                !version.contains("MariaDB"),
            )
        };
        Ok(Self {
            read_only,
            native_append,
            next_inode: AtomicU64::new(next_inode),
            refs: Mutex::default(),
            epoch: AtomicU64::new(0),
            volume,
            pool,
            runtime: Handle::current(),
            io_timeout,
            commit_failed,
        })
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub(crate) fn read_only(&self) -> bool {
        self.read_only
    }

    pub(crate) fn directory(&self, id: u64) -> Directory {
        Directory::new(self.volume, id)
    }

    pub(crate) fn preview(&self, cursor: &mut Directory) -> Result<()> {
        self.request(async |db| cursor.preview(db).await)
    }

    pub(crate) fn page<'a>(
        &self,
        cursor: &'a mut Directory,
        offset: u64,
        plus: bool,
    ) -> Result<&'a [Entry]> {
        self.request(async move |db| cursor.page(db, offset, plus).await)
    }

    pub(crate) fn probe(&self, parent: u64, name: &[u8], prefetch: bool) -> Result<Siblings> {
        self.request(async |db| self.volume.probe(db, parent, name, prefetch).await)
    }

    pub(crate) fn read_small(&self, ids: Vec<u64>) -> Result<Vec<(u64, Vec<u8>)>> {
        self.request(async |db| self.volume.read_small(db, ids).await)
    }

    pub(crate) fn read(&self, id: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        self.request(async |db| self.volume.read(db, id, offset, size).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    pub(crate) fn stat(&self, id: u64) -> Result<Object> {
        self.request(async |db| self.volume.stat(db, id).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    pub(crate) fn dots(&self, id: u64) -> Result<[Object; 2]> {
        self.request(async |db| self.volume.dots(db, id).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    // Pool checkout and all SQL in one operation share a single deadline.
    // Construct the timer inside the runtime, not on the FUSE caller thread.
    fn request<T, E: Into<Failure>>(
        &self,
        run: impl AsyncFnOnce(&mut Conn) -> std::result::Result<T, E>,
    ) -> Result<T> {
        self.runtime.block_on(async {
            let deadline = Instant::now() + self.io_timeout;
            let mut db = timeout_at(deadline, self.pool.get_conn())
                .await
                .map_err(|_| Failure(Errno::ETIMEDOUT))??;
            match timeout_at(deadline, run(&mut db)).await {
                Ok(result) => result.map_err(Into::into),
                Err(_) => {
                    // Discard even a partially consumed result. Disconnect marks
                    // the connection unusable before attempting COM_QUIT.
                    let _ = db.disconnect().now_or_never();
                    Err(Failure(Errno::ETIMEDOUT))
                }
            }
        })
    }

    fn transaction<T>(
        &self,
        run: impl AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        if self.read_only {
            return Err(Failure(Errno::EROFS));
        }
        let mut committing = false;
        let result = self.request(async |db| {
            let mut tx = db.start_transaction(TxOpts::default()).await?;
            match run(&mut tx).await {
                Ok(value) => {
                    committing = true;
                    tx.commit().await?;
                    Ok(value)
                }
                Err(error) => {
                    tx.rollback().await?;
                    Err(error)
                }
            }
        });
        // Dropping a stalled COMMIT is just as ambiguous as losing its ACK.
        if committing && let Err(Failure(errno)) = &result {
            (self.commit_failed)(*errno);
        }
        // Discard speculative reads even after a failed statement.
        self.epoch.fetch_add(1, Ordering::AcqRel);
        result
    }
}
