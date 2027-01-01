//! Namespace operations update names, objects and parent timestamps together.
//! One writable session allocates inode numbers monotonically within a volume.
use super::{Failure, Result, VolumeSession, nanos};
use crate::{
    namespace::{DIRECTORY, REGULAR, SYMLINK},
    object::{Attributes, Object},
};
use mysql_async::{Transaction, prelude::Queryable};
use nix::errno::Errno;
use std::{collections::HashMap, sync::atomic::Ordering, time::SystemTime};

#[derive(Default)]
pub(super) struct References {
    count: u64,
    detached: bool,
}

type Name<'a> = (u64, &'a [u8]);

async fn touch(tx: &mut Transaction<'_>, db: &str, parent: u64, now: i64) -> Result<()> {
    tx.exec_drop(
        format!("UPDATE {db}.files SET mtime_ns=?,ctime_ns=? WHERE id=?"),
        (now, now, parent),
    )
    .await?;
    Ok(())
}

async fn entry(tx: &mut Transaction<'_>, db: &str, key: Name<'_>) -> Result<Option<(u64, u8)>> {
    Ok(tx
        .exec_first(
            format!(
                "SELECT file_id,kind FROM {db}.entries WHERE parent_id=? AND name=? FOR UPDATE"
            ),
            key,
        )
        .await?)
}

async fn detach(
    tx: &mut Transaction<'_>,
    db: &str,
    key: Name<'_>,
    victim: (u64, u8),
    directory: bool,
    handles: &HashMap<u64, References>,
    now: i64,
) -> Result<u64> {
    let (id, kind) = victim;
    if directory && kind != DIRECTORY {
        return Err(Failure(Errno::ENOTDIR));
    }
    if !directory && kind == DIRECTORY {
        return Err(Failure(Errno::EISDIR));
    }
    if directory {
        let child: Option<u64> = tx
            .exec_first(
                format!("SELECT file_id FROM {db}.entries WHERE parent_id=? LIMIT 1 FOR UPDATE"),
                (id,),
            )
            .await?;
        if child.is_some() {
            return Err(Failure(Errno::ENOTEMPTY));
        }
    }
    if handles.contains_key(&id) {
        // Inode zero is never a directory. Preserve a durable, indexed name
        // for the object until the last RELEASE, even across a database fork.
        tx.exec_drop(
            format!("UPDATE {db}.entries SET parent_id=0,name=? WHERE parent_id=? AND name=?"),
            (id.to_be_bytes(), key.0, key.1),
        )
        .await?;
        tx.exec_drop(
            format!("UPDATE {db}.files SET ctime_ns=? WHERE id=?"),
            (now, id),
        )
        .await?;
    } else {
        tx.exec_drop(
            format!("DELETE FROM {db}.entries WHERE parent_id=? AND name=?"),
            key,
        )
        .await?;
        tx.exec_drop(format!("DELETE FROM {db}.files WHERE id=?"), (id,))
            .await?;
    }
    Ok(id)
}

impl VolumeSession {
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
                self.volume.release_detached(tx, id).await?;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub(crate) fn insert(&self, key: Name<'_>, mode: u16, link: Option<&[u8]>) -> Result<Object> {
        let db = self.volume.database();
        let id = self.next_inode.fetch_add(1, Ordering::Relaxed);
        let (parent, name) = key;
        let (kind, content) = match mode & 0o170000 {
            0o040000 => (DIRECTORY, None),
            0o100000 => (REGULAR, Some(&[][..])),
            0o120000 => (SYMLINK, link),
            _ => return Err(Failure(Errno::ENOTSUP)),
        };
        self.transaction(async |tx| {
            let now = nanos(SystemTime::now())?;
            let size = content.map_or(0, |bytes| bytes.len() as u64);
            let insert_entry =
                format!("INSERT INTO {db}.entries(parent_id,name,file_id,kind) VALUES (?,?,?,?)");
            tx.exec_drop(insert_entry, (parent, name, id, kind)).await?;
            let insert_file = format!(
                "INSERT INTO {db}.files
                (id,parent_id,mode,size,mtime_ns,ctime_ns,content) VALUES(?,?,?,?,?,?,?)"
            );
            let parent_id = (kind == DIRECTORY).then_some(parent);
            tx.exec_drop(insert_file, (id, parent_id, mode, size, now, now, content))
                .await?;
            touch(tx, &db, parent, now).await?;
            Ok(Object {
                id,
                attr: Attributes {
                    mode,
                    size,
                    mtime_ns: now,
                    ctime_ns: now,
                },
            })
        })
    }

    /// Also handles replacement. Hold the reference lock through commit so a
    /// concurrent RELEASE cannot miss the transition to an unlinked object.
    pub(crate) fn change_name(&self, key: Name<'_>, change: Change<'_>) -> Result<()> {
        let db = self.volume.database();
        let mut refs = self.refs.lock().unwrap();
        let removed = self.transaction(async |tx| change.apply(tx, &db, key, &refs).await)?;
        if let Some(state) = removed.and_then(|id| refs.get_mut(&id)) {
            state.detached = true;
        }
        Ok(())
    }
}

pub(crate) enum Change<'a> {
    Remove { directory: bool },
    Move { target: Name<'a>, exclusive: bool },
}

impl Change<'_> {
    async fn apply(
        self,
        tx: &mut Transaction<'_>,
        db: &str,
        key: Name<'_>,
        refs: &HashMap<u64, References>,
    ) -> Result<Option<u64>> {
        let now = nanos(SystemTime::now())?;
        let source = entry(tx, db, key).await?.ok_or(Failure(Errno::ENOENT))?;
        let removed = match self {
            Change::Remove { directory } => {
                Some(detach(tx, db, key, source, directory, refs, now).await?)
            }
            Change::Move { target, exclusive } => {
                if target == key {
                    return Ok(None);
                }
                let (id, kind) = source;
                let removed = if let Some(victim) = entry(tx, db, target).await? {
                    if exclusive {
                        return Err(Failure(Errno::EEXIST));
                    }
                    Some(detach(tx, db, target, victim, kind == DIRECTORY, refs, now).await?)
                } else {
                    None
                };
                // Linux VFS validates ancestry and serializes directory moves.
                tx.exec_drop(
                    format!(
                        "UPDATE {db}.entries SET parent_id=?,name=? WHERE parent_id=? AND name=?"
                    ),
                    (target.0, target.1, key.0, key.1),
                )
                .await?;
                tx.exec_drop(
                    format!("UPDATE {db}.files SET parent_id=?,ctime_ns=? WHERE id=?"),
                    ((kind == DIRECTORY).then_some(target.0), now, id),
                )
                .await?;
                if target.0 != key.0 {
                    touch(tx, db, target.0, now).await?;
                }
                removed
            }
        };
        touch(tx, db, key.0, now).await?;
        Ok(removed)
    }
}
