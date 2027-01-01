//! Namespace operations update names, objects and parent timestamps together.
//! One writable session allocates inode numbers monotonically within a volume.
use crate::fs::{Failure, Result, nanos};
use crate::{
    layer::View,
    namespace::{DIRECTORY, Namespace, REGULAR, SYMLINK},
    object::{Attributes, Metadata},
};
use mysql_async::{Transaction, prelude::Queryable};
use nix::errno::Errno;
use std::time::SystemTime;

pub(crate) type Name<'a> = (u64, &'a [u8]);

async fn touch(tx: &mut Transaction<'_>, view: View, parent: u64, now: i64) -> Result<()> {
    view.copy_up(tx, parent).await?;
    tx.exec_drop(
        format!(
            "UPDATE {}.files SET mtime_ns=?,ctime_ns=? WHERE {}id=?",
            view.store.database(),
            view.write_filter()
        ),
        (now, now, parent),
    )
    .await?;
    Ok(())
}

async fn entry(tx: &mut Transaction<'_>, view: View, key: Name<'_>) -> Result<Option<(u64, u8)>> {
    Ok(tx
        .exec_first(
            format!(
                "SELECT file_id,kind FROM {} e WHERE parent_id=? AND name=? {}",
                view.entries(),
                if view.layered { "" } else { "FOR UPDATE" }
            ),
            key,
        )
        .await?)
}

async fn detach(
    tx: &mut Transaction<'_>,
    view: View,
    key: Name<'_>,
    victim: (u64, u8),
    directory: bool,
    pinned: impl FnOnce(u64) -> bool,
    now: i64,
) -> Result<u64> {
    let (id, kind) = victim;
    let db = view.store.database();
    let filter = view.write_filter();
    if directory && kind != DIRECTORY {
        return Err(Failure(Errno::ENOTDIR));
    }
    if !directory && kind == DIRECTORY {
        return Err(Failure(Errno::EISDIR));
    }
    if directory {
        let child: Option<u64> = tx
            .exec_first(
                format!(
                    "SELECT file_id FROM {} e WHERE parent_id=? LIMIT 1 {}",
                    view.entries(),
                    if view.layered { "" } else { "FOR UPDATE" }
                ),
                (id,),
            )
            .await?;
        if child.is_some() {
            return Err(Failure(Errno::ENOTEMPTY));
        }
    }
    if view.layered {
        view.bind(tx, key, 0, 0).await?;
    }
    if pinned(id) {
        // Inode zero is never a directory. Preserve a durable, indexed name
        // for the object until the last RELEASE, even across a database fork.
        if view.layered {
            view.copy_up(tx, id).await?;
            view.bind(tx, (0, &id.to_be_bytes()), id, kind).await?;
        } else {
            tx.exec_drop(
                format!("UPDATE {db}.entries SET parent_id=0,name=? WHERE parent_id=? AND name=?"),
                (id.to_be_bytes(), key.0, key.1),
            )
            .await?;
        }
        tx.exec_drop(
            format!("UPDATE {db}.files SET ctime_ns=? WHERE {filter}id=?"),
            (now, id),
        )
        .await?;
    } else {
        if !view.layered {
            tx.exec_drop(
                format!("DELETE FROM {db}.entries WHERE parent_id=? AND name=?"),
                key,
            )
            .await?;
        }
        tx.exec_drop(format!("DELETE FROM {db}.files WHERE {filter}id=?"), (id,))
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
        let db = self.0.store.database();
        let (parent, name) = key;
        let (kind, content) = match mode & 0o170000 {
            0o040000 => (DIRECTORY, None),
            0o100000 => (REGULAR, Some(&[][..])),
            0o120000 => (SYMLINK, link),
            _ => return Err(Failure(Errno::ENOTSUP)),
        };

        let now = nanos(SystemTime::now())?;
        let size = content.map_or(0, |bytes| bytes.len() as u64);
        let (column, value) = if self.0.layered {
            if entry(tx, self.0, key).await?.is_some() {
                return Err(Failure(Errno::EEXIST));
            }
            self.0.bind(tx, key, id, kind).await?;
            ("layer_id,", format!("{},", self.0.head()))
        } else {
            let insert_entry =
                format!("INSERT INTO {db}.entries(parent_id,name,file_id,kind) VALUES (?,?,?,?)");
            tx.exec_drop(insert_entry, (parent, name, id, kind)).await?;
            ("", String::new())
        };
        let insert_file = format!(
            "INSERT INTO {db}.files
                ({column}id,parent_id,mode,size,mtime_ns,ctime_ns,content) VALUES({value}?,?,?,?,?,?,?)"
        );
        let parent_id = (kind == DIRECTORY).then_some(parent);
        tx.exec_drop(insert_file, (id, parent_id, mode, size, now, now, content))
            .await?;
        touch(tx, self.0, parent, now).await?;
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
        let db = self.0.store.database();
        let now = nanos(SystemTime::now())?;
        let source = entry(tx, self.0, key)
            .await?
            .ok_or(Failure(Errno::ENOENT))?;
        let removed = match change {
            Change::Remove { directory } => {
                Some(detach(tx, self.0, key, source, directory, pinned, now).await?)
            }
            Change::Move { target, exclusive } => {
                if target == key {
                    return Ok(None);
                }
                let (id, kind) = source;
                let removed = if let Some(victim) = entry(tx, self.0, target).await? {
                    if exclusive {
                        return Err(Failure(Errno::EEXIST));
                    }
                    Some(detach(tx, self.0, target, victim, kind == DIRECTORY, pinned, now).await?)
                } else {
                    None
                };
                if self.0.layered {
                    self.0.bind(tx, key, 0, 0).await?;
                    self.0.bind(tx, target, id, kind).await?;
                    self.0.copy_up(tx, id).await?;
                } else {
                    // Linux VFS validates ancestry and serializes directory moves.
                    let sql = format!(
                        "UPDATE {db}.entries SET parent_id=?,name=? WHERE parent_id=? AND name=?"
                    );
                    tx.exec_drop(sql, (target.0, target.1, key.0, key.1))
                        .await?;
                }
                tx.exec_drop(
                    format!(
                        "UPDATE {db}.files SET parent_id=?,ctime_ns=? WHERE {}id=?",
                        self.0.write_filter()
                    ),
                    ((kind == DIRECTORY).then_some(target.0), now, id),
                )
                .await?;
                if target.0 != key.0 {
                    touch(tx, self.0, target.0, now).await?;
                }
                removed
            }
        };
        touch(tx, self.0, key.0, now).await?;
        Ok(removed)
    }
}
