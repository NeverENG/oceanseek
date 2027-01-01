//! One mounted volume. Synchronous callers run on bounded worker threads.
//! The session owns connections, transaction boundaries, open references and
//! the metadata generation. Neither workspace names nor FUSE replies enter here.

use crate::{
    fs::{Failure, Result},
    namespace::{Change, Directory, Entry, Name, Siblings},
    object::{Edit, Metadata},
    volume::Volume,
};
use futures_util::FutureExt;
use mysql_async::{Conn, Pool, Transaction, TxOpts};
use nix::errno::Errno;
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    runtime::Handle,
    time::{Instant, timeout_at},
};

#[derive(Default)]
struct References {
    count: u64,
    detached: bool,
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
        let (next_inode, native_append) = if read_only {
            (0, false)
        } else {
            let mut db = pool.get_conn().await?;
            volume.writer_state(&mut db).await?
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
        self.volume.namespace().directory(id)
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
        self.request(async |db| {
            self.volume
                .namespace()
                .probe(db, parent, name, prefetch)
                .await
        })
    }

    pub(crate) fn read_small(&self, ids: Vec<u64>) -> Result<Vec<(u64, Vec<u8>)>> {
        self.request(async |db| self.volume.read_small(db, ids).await)
    }

    pub(crate) fn read(&self, id: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        self.request(async |db| self.volume.object(id).read(db, offset, size).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    pub(crate) fn stat(&self, id: u64) -> Result<Metadata> {
        self.request(async |db| self.volume.object(id).stat(db).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    pub(crate) fn dots(&self, id: u64) -> Result<[Metadata; 2]> {
        self.request(async |db| self.volume.namespace().dots(db, id).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    // Both lookup references (including O_PATH) and open handles pin the
    // object. FORGET and RELEASE can arrive in either order on worker threads.
    pub(crate) fn pin(&self, ids: impl IntoIterator<Item = u64>) {
        if !self.read_only {
            let mut refs = self.refs.lock().unwrap();
            for id in ids {
                refs.entry(id).or_default().count += 1;
            }
        }
    }

    pub(crate) fn detached(&self, id: u64) -> bool {
        !self.read_only
            && self
                .refs
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|r| r.detached)
    }

    pub(crate) fn unpin(&self, id: u64, count: u64) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        let mut refs = self.refs.lock().unwrap();
        let state = refs.get_mut(&id).ok_or(Failure(Errno::EBADF))?;
        state.count = state.count.checked_sub(count).ok_or(Failure(Errno::EIO))?;
        if state.count != 0 {
            return Ok(());
        }
        let detached = state.detached;
        refs.remove(&id);
        drop(refs);
        if detached {
            self.transaction(async |tx| {
                self.volume.namespace().release_detached(tx, id).await?;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub(crate) fn edit(&self, id: u64, edit: Edit<'_>) -> Result<Metadata> {
        let object = self.volume.object(id);
        self.transaction(async |tx| object.edit(tx, edit, self.native_append).await)
    }

    pub(crate) fn insert(&self, key: Name<'_>, mode: u16, link: Option<&[u8]>) -> Result<Metadata> {
        let id = self.next_inode.fetch_add(1, Ordering::Relaxed);
        let namespace = self.volume.namespace();
        self.transaction(async |tx| namespace.insert(tx, id, key, mode, link).await)
    }

    /// Also handles replacement. Hold the reference lock through commit so a
    /// concurrent RELEASE cannot miss the transition to an unlinked object.
    pub(crate) fn change_name(&self, key: Name<'_>, change: Change<'_>) -> Result<()> {
        let mut refs = self.refs.lock().unwrap();
        let removed = self.transaction(async |tx| {
            self.volume
                .namespace()
                .change(tx, key, change, |id| refs.contains_key(&id))
                .await
        })?;
        if let Some(state) = removed.and_then(|id| refs.get_mut(&id)) {
            state.detached = true;
        }
        Ok(())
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
