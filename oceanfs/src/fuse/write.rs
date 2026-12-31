//! Every mutation has one commit point. The kernel runs in write-through
//! mode, so an acknowledged write is already visible to FORK DATABASE.
use super::OceanFs;
use crate::{directory::Attributes, read::Node};
use fuser::{Errno, TimeOrNow};
use mysql_async::{Transaction, TxOpts, prelude::Queryable};
use std::{
    sync::atomic::Ordering,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug)]
pub(super) struct Failure(pub Errno);
pub(super) type Result<T> = std::result::Result<T, Failure>;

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

pub(super) fn nanos(time: SystemTime) -> Result<i64> {
    let ns = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    ns.try_into().map_err(|_| Failure(Errno::EINVAL))
}

pub(super) enum Edit<'a> {
    Write {
        offset: u64,
        data: &'a [u8],
    },
    Set {
        size: Option<u64>,
        mode: Option<u32>,
        mtime: Option<TimeOrNow>,
    },
}

// A splice materializes a SQL value on the server. Bound that work independently
// of the size of files that can be appended or truncated to zero.
const MAX_SPLICE: u64 = 64 << 20;
const MAX_GAP: u64 = 16 << 20;

enum Change<'a> {
    Metadata,
    Replace(&'a [u8]),
    Append { gap: u64, data: &'a [u8] },
    Splice { offset: u64, data: &'a [u8] },
    Shrink,
}

impl<'a> Edit<'a> {
    fn plan(self, attr: &mut Attributes, now: i64) -> Result<Change<'a>> {
        let old = attr.size;
        attr.ctime_ns = now;
        let (offset, data) = match self {
            Self::Set { size, mode, mtime } => {
                if let Some(mode) = mode {
                    attr.mode = (attr.mode & 0o170000) | (mode as u16 & 0o7777);
                }
                attr.mtime_ns = match mtime {
                    Some(TimeOrNow::SpecificTime(t)) => nanos(t)?,
                    Some(TimeOrNow::Now) => now,
                    None if size.is_some() => now,
                    None => attr.mtime_ns,
                };
                let Some(size) = size else {
                    return Ok(Change::Metadata);
                };
                if attr.mode & 0o170000 != 0o100000 {
                    return Err(Failure(Errno::EISDIR));
                }
                attr.size = size;
                if size == old {
                    return Ok(Change::Metadata);
                }
                if size == 0 {
                    return Ok(Change::Replace(&[]));
                }
                if size < old {
                    if size > MAX_SPLICE {
                        return Err(Failure(Errno::EFBIG));
                    }
                    return Ok(Change::Shrink);
                }
                (size, &[][..])
            }
            Self::Write { offset, data } => {
                let end = offset
                    .checked_add(data.len() as u64)
                    .ok_or(Failure(Errno::EFBIG))?;
                attr.size = old.max(end);
                attr.mtime_ns = now;
                if offset == 0 && end >= old {
                    return Ok(Change::Replace(data));
                }
                (offset, data)
            }
        };
        if offset >= old {
            let gap = offset - old;
            if gap > MAX_GAP {
                return Err(Failure(Errno::EFBIG));
            }
            return Ok(Change::Append { gap, data });
        }
        if attr.size > MAX_SPLICE {
            return Err(Failure(Errno::EFBIG));
        }
        Ok(Change::Splice { offset, data })
    }
}

impl OceanFs {
    pub(super) fn transaction<T>(
        &self,
        run: impl AsyncFnOnce(&mut Transaction<'static>) -> Result<T>,
    ) -> std::result::Result<T, Errno> {
        if self.read_only {
            return Err(Errno::EROFS);
        }
        let result: Result<T> = self.runtime.block_on(async {
            let mut tx = self.pool.start_transaction(TxOpts::default()).await?;
            match run(&mut tx).await {
                Ok(value) => {
                    tx.commit().await?;
                    Ok(value)
                }
                Err(error) => {
                    tx.rollback().await?;
                    Err(error)
                }
            }
        });
        // A lost commit response is ambiguous. Discard speculative metadata
        // even on error and never replay an append.
        self.epoch.fetch_add(1, Ordering::AcqRel);
        result.map_err(|error| error.0)
    }

    pub(super) fn edit(&self, id: u64, edit: Edit<'_>) -> std::result::Result<Node, Errno> {
        let table = format!("{}.files", self.volume.database());
        self.transaction(async |tx| {
            let row: Option<(u16, u64, i64, i64)> = tx
                .exec_first(
                    format!(
                        "SELECT mode,size,mtime_ns,ctime_ns FROM {table} WHERE id=? FOR UPDATE"
                    ),
                    (id,),
                )
                .await?;
            let (mode, size, mtime_ns, ctime_ns) = row.ok_or(Failure(Errno::ENOENT))?;
            let mut attr = Attributes {
                mode,
                size,
                mtime_ns,
                ctime_ns,
            };
            let now = nanos(SystemTime::now())?.max(ctime_ns.saturating_add(1));
            let change = edit.plan(&mut attr, now)?;
            change
                .apply(tx, &table, id, &attr, self.native_append)
                .await?;
            Ok(Node { id, attr })
        })
    }
}

impl Change<'_> {
    async fn apply(
        self,
        tx: &mut Transaction<'_>,
        table: &str,
        id: u64,
        attr: &Attributes,
        native_append: bool,
    ) -> Result<()> {
        let verify = match self {
            Change::Metadata => false,
            Change::Replace(data) => {
                // A full overwrite (including truncate-to-zero) never reads
                // the old LOB. Update metadata in the same statement.
                let sql = format!(
                    "UPDATE {table} SET content=?,mode=?,size=?,mtime_ns=?,ctime_ns=? WHERE id=?"
                );
                tx.exec_drop(
                    sql,
                    (data, attr.mode, attr.size, attr.mtime_ns, attr.ctime_ns, id),
                )
                .await?;
                return Ok(());
            }
            Change::Append { gap, data } if native_append => {
                // OceanSeek requires LOB_WRITEAPPEND to be the sole assignment.
                // Generate padding on the server, without fetching the prefix.
                if gap != 0 {
                    let sql = format!(
                        "UPDATE {table} SET content=LOB_WRITEAPPEND(content,?,REPEAT(X'00',?)) WHERE id=?"
                    );
                    tx.exec_drop(sql, (gap, gap, id)).await?;
                }
                if !data.is_empty() {
                    let sql = format!(
                        "UPDATE {table} SET content=LOB_WRITEAPPEND(content,?,?) WHERE id=?"
                    );
                    tx.exec_drop(sql, (data.len(), data, id)).await?;
                }
                false
            }
            Change::Append { gap, data } => {
                let sql = format!(
                    "UPDATE {table} SET content=CONCAT(content,REPEAT(X'00',?),?) WHERE id=?"
                );
                tx.exec_drop(sql, (gap, data, id)).await?;
                true
            }
            Change::Shrink => {
                let sql = format!("UPDATE {table} SET content=SUBSTR(content,1,?) WHERE id=?");
                tx.exec_drop(sql, (attr.size, id)).await?;
                true
            }
            Change::Splice { offset, data } => {
                let sql = format!(
                    "UPDATE {table} SET content=CONCAT(
                        SUBSTR(content,1,?),?,SUBSTR(content,?)) WHERE id=?"
                );
                tx.exec_drop(sql, (offset, data, offset + data.len() as u64 + 1, id))
                    .await?;
                true
            }
        };
        // CONCAT may return NULL with a warning if max_allowed_packet is
        // exceeded. Check inside the transaction before publishing size.
        let guard = if verify {
            " AND OCTET_LENGTH(content)=?"
        } else {
            ""
        };
        let mut params = vec![
            mysql_async::Value::from(attr.mode),
            attr.size.into(),
            attr.mtime_ns.into(),
            attr.ctime_ns.into(),
            id.into(),
        ];
        if verify {
            params.push(attr.size.into());
        }
        tx.exec_drop(
            format!("UPDATE {table} SET mode=?,size=?,mtime_ns=?,ctime_ns=? WHERE id=?{guard}"),
            params,
        )
        .await?;
        if tx.affected_rows() != 1 {
            return Err(Failure(Errno::EIO));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(size: u64) -> Attributes {
        Attributes {
            mode: 0o100644,
            size,
            mtime_ns: 0,
            ctime_ns: 0,
        }
    }

    fn resize(size: u64) -> Edit<'static> {
        Edit::Set {
            size: Some(size),
            mode: None,
            mtime: None,
        }
    }

    #[test]
    fn large_lobs_allow_append_growth_and_reset_without_rebuilding() {
        let mut attr = file(MAX_SPLICE + 1);
        let write = Edit::Write {
            offset: attr.size,
            data: b"x",
        };
        assert!(matches!(
            write.plan(&mut attr, 1),
            Ok(Change::Append { gap: 0, .. })
        ));
        assert_eq!(attr.size, MAX_SPLICE + 2);
        assert!(matches!(
            resize(attr.size + 3).plan(&mut attr, 2),
            Ok(Change::Append { gap: 3, .. })
        ));
        assert!(matches!(
            resize(0).plan(&mut attr, 3),
            Ok(Change::Replace([]))
        ));
        assert_eq!(attr.size, 0);
    }

    #[test]
    fn reject_unbounded_rebuilds_and_overflow() {
        for edit in [
            Edit::Write {
                offset: 1,
                data: b"x",
            },
            Edit::Write {
                offset: u64::MAX,
                data: b"x",
            },
            resize(MAX_SPLICE + 1),
            resize(MAX_SPLICE + 2 + MAX_GAP + 1),
        ] {
            assert!(matches!(
                edit.plan(&mut file(MAX_SPLICE + 2), 1),
                Err(Failure(Errno::EFBIG))
            ));
        }
    }

    #[test]
    fn overwrites_keep_the_suffix_and_chmod_preserves_file_type() {
        let mut attr = file(12);
        let edit = Edit::Write {
            offset: 2,
            data: b"\0x",
        };
        assert!(matches!(edit.plan(&mut attr, 5), Ok(Change::Splice { .. })));
        assert_eq!(attr.size, 12);
        let chmod = Edit::Set {
            size: None,
            mode: Some(0o750),
            mtime: None,
        };
        assert!(matches!(chmod.plan(&mut attr, 6), Ok(Change::Metadata)));
        assert_eq!((attr.mode, attr.mtime_ns, attr.ctime_ns), (0o100750, 5, 6));
    }
}
