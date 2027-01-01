//! Namespace operations update names, objects and parent timestamps together.
//! One writable session allocates inode numbers monotonically within a volume.
use crate::fs::{Failure, Result, nanos};
use crate::{
    namespace::{DIRECTORY, Namespace, REGULAR, SYMLINK},
    object::{Attributes, Metadata},
};
use mysql_async::{Transaction, prelude::Queryable};
use nix::errno::Errno;
use std::time::SystemTime;

pub(crate) type Name<'a> = (u64, &'a [u8]);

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
    pinned: impl FnOnce(u64) -> bool,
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
    if pinned(id) {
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

impl Namespace {
    pub(crate) async fn insert(
        self,
        tx: &mut Transaction<'_>,
        id: u64,
        key: Name<'_>,
        mode: u16,
        link: Option<&[u8]>,
    ) -> Result<Metadata> {
        let db = self.0.database();
        let (parent, name) = key;
        let (kind, content) = match mode & 0o170000 {
            0o040000 => (DIRECTORY, None),
            0o100000 => (REGULAR, Some(&[][..])),
            0o120000 => (SYMLINK, link),
            _ => return Err(Failure(Errno::ENOTSUP)),
        };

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
        Ok(Metadata {
            id,
            attr: Attributes {
                mode,
                size,
                mtime_ns: now,
                ctime_ns: now,
            },
        })
    }
}

pub(crate) enum Change<'a> {
    Remove { directory: bool },
    Move { target: Name<'a>, exclusive: bool },
}

impl Namespace {
    pub(crate) async fn change(
        self,
        tx: &mut Transaction<'_>,
        key: Name<'_>,
        change: Change<'_>,
        pinned: impl FnOnce(u64) -> bool,
    ) -> Result<Option<u64>> {
        let db = &self.0.database();
        let now = nanos(SystemTime::now())?;
        let source = entry(tx, db, key).await?.ok_or(Failure(Errno::ENOENT))?;
        let removed = match change {
            Change::Remove { directory } => {
                Some(detach(tx, db, key, source, directory, pinned, now).await?)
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
                    Some(detach(tx, db, target, victim, kind == DIRECTORY, pinned, now).await?)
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
