//! Directory entries bind byte names to object IDs within one volume.
#[cfg(target_os = "linux")]
mod change;
use crate::{
    layer::View,
    object::{Attributes, Metadata},
    volume::Volume,
};
#[cfg(target_os = "linux")]
pub(crate) use change::{Change, Name};
use mysql_async::{Result, prelude::Queryable};

const BATCH: usize = 512;

// Stable values stored in entries.kind, independent of the host dirent ABI.
pub(crate) const REGULAR: u8 = 1;
pub(crate) const DIRECTORY: u8 = 2;
pub(crate) const SYMLINK: u8 = 3;

pub type Siblings = std::collections::BTreeMap<Vec<u8>, Metadata>;

#[derive(Clone, Copy)]
pub struct Namespace(View);

impl Volume {
    pub fn namespace(self) -> Namespace {
        View::native(self).namespace()
    }
}

impl View {
    pub fn namespace(self) -> Namespace {
        Namespace(self)
    }
}

impl Namespace {
    pub fn directory(self, parent: u64) -> Directory {
        Directory {
            view: self.0,
            parent,
            start: 0,
            after: Vec::new(),
            rows: Vec::new(),
            eof: false,
        }
    }

    // Inherited layers are immutable and never contain open-handle markers.
    fn detached_scope(self) -> Option<String> {
        match self.0.private() {
            Some(layer) => Some(format!(" AND e.layer_id={layer} AND f.layer_id={layer}")),
            None if self.0.layered => None,
            None => Some(String::new()),
        }
    }

    // Delete the marker and the object in one statement. Never delete by
    // inode alone: after a remount the number may belong to a linked file.
    #[cfg(target_os = "linux")]
    pub(crate) async fn release_detached(self, db: &mut impl Queryable, id: u64) -> Result<()> {
        let name = self.0.store.database();
        let Some(scope) = self.detached_scope() else {
            return Ok(());
        };
        db.exec_drop(
            format!(
                "DELETE e,f FROM {name}.entries e JOIN {name}.files f ON f.id=e.file_id
                     WHERE e.parent_id=0 AND e.name=? AND e.file_id=?{scope}"
            ),
            (id.to_be_bytes(), id),
        )
        .await
    }

    /// Only for an unpublished branch or an exclusively claimed mount.
    /// A clean volume needs one empty primary-key range read and no DML.
    pub(crate) async fn reap_detached(self, db: &mut impl Queryable) -> anyhow::Result<()> {
        let name = self.0.store.database();
        let Some(scope) = self.detached_scope() else {
            return Ok(());
        };
        let prefix = self
            .0
            .private()
            .map(|l| format!("layer_id={l} AND "))
            .unwrap_or_default();
        const BATCH: usize = 64;
        let scan = format!(
            "SELECT name FROM {name}.entries WHERE {prefix}parent_id=0 ORDER BY name LIMIT {BATCH}"
        );
        loop {
            let keys: Vec<Vec<u8>> = db.query(&scan).await?;
            let Some(last) = keys.last() else {
                return Ok(());
            };
            let result = db
                .exec_iter(
                    format!(
                        "DELETE e,f FROM {name}.entries e JOIN {name}.files f ON f.id=e.file_id
                         WHERE e.parent_id=0 AND e.name<=? AND e.file_id>1{scope}"
                    ),
                    (last,),
                )
                .await?;
            let affected = result.affected_rows();
            result.drop_result().await?;
            anyhow::ensure!(
                affected == 2 * keys.len() as u64,
                "inconsistent detached entries"
            );
            if keys.len() < BATCH {
                return Ok(());
            }
        }
    }

    /// Probe one name or include the next few siblings for an ordered stat walk.
    /// A range can start *after* a missing key. Always match the requested bytes.
    pub async fn lookup(
        self,
        db: &mut impl Queryable,
        parent: u64,
        name: &[u8],
        prefetch: bool,
    ) -> Result<Option<(Metadata, Siblings)>> {
        let mut siblings = self.probe(db, parent, name, prefetch).await?;
        Ok(siblings.remove(name).map(|hit| (hit, siblings)))
    }

    /// Retain the next key on a miss so the caller can prove an empty range.
    pub(crate) async fn probe(
        self,
        db: &mut impl Queryable,
        parent: u64,
        name: &[u8],
        prefetch: bool,
    ) -> Result<Siblings> {
        let limit = if prefetch { 64 } else { 1 };
        let sql = format!(
            "SELECT e.name,f.id,f.mode,f.size,f.mtime_ns,f.ctime_ns
            FROM {} e JOIN {} f ON f.id=e.file_id
            WHERE e.parent_id=? AND e.name >= ? ORDER BY e.name LIMIT {limit}",
            self.0.entries(),
            self.0.attributes()
        );
        let rows = db
            .exec_map(
                sql,
                (parent, name),
                |(name, id, mode, size, mtime, ctime)| {
                    (name, Metadata::from((id, mode, size, mtime, ctime)))
                },
            )
            .await?;
        Ok(rows.into_iter().collect())
    }

    /// Resolve both synthetic directory entries together, including root's self-link.
    pub async fn dots(self, db: &mut impl Queryable, id: u64) -> Result<Option<[Metadata; 2]>> {
        let files = self.0.attributes();
        let sql = format!(
            "SELECT d.id,d.mode,d.size,d.mtime_ns,d.ctime_ns,
                                   p.id,p.mode,p.size,p.mtime_ns,p.ctime_ns
            FROM {files} d JOIN {files} p ON p.id=d.parent_id WHERE d.id=?"
        );
        type Pair = (u64, u16, u64, i64, i64, u64, u16, u64, i64, i64);
        let pair: Option<Pair> = db.exec_first(sql, (id,)).await?;
        Ok(pair.map(|(id, m, s, t, c, p, pm, ps, pt, pc)| {
            [(id, m, s, t, c).into(), (p, pm, ps, pt, pc).into()]
        }))
    }
}

#[derive(Debug, PartialEq)]
pub struct Entry {
    pub name: Vec<u8>,
    pub file_id: u64,
    pub kind: u8,
    pub attributes: Option<Attributes>,
}

pub struct Directory {
    view: View,
    parent: u64,
    start: u64,
    after: Vec<u8>,
    rows: Vec<Entry>,
    eof: bool,
}

impl Directory {
    #[cfg(target_os = "linux")]
    pub(crate) fn bind(&mut self, view: View) {
        self.view = view;
    }

    fn index(&self, offset: u64) -> Option<usize> {
        let index = offset.checked_sub(self.start)?;
        (index <= self.rows.len() as u64).then_some(index as usize)
    }

    // The cookie refers to the old listing. After a mutation its ordinal
    // may have shifted, but the last consumed name is still a valid bound.
    #[cfg(target_os = "linux")]
    pub(crate) fn invalidate(&mut self, offset: u64) {
        match self.index(offset) {
            Some(0) => {}
            Some(i) => {
                self.after = std::mem::take(&mut self.rows[i - 1].name);
                self.start = offset;
            }
            None => {
                self.after.clear();
                self.start = 0;
            }
        }
        self.rows.clear();
        self.eof = false;
    }

    /// Answer a kernel page from the current batch without checking out a connection.
    pub fn cached(&self, offset: u64, plus: bool) -> Option<&[Entry]> {
        let i = self.index(offset)?;
        match self.rows.get(i) {
            Some(row) if !plus || row.attributes.is_some() => Some(&self.rows[i..]),
            None if self.eof => Some(&[]),
            _ => None,
        }
    }

    /// The cookie supplied by Linux is authoritative. Keep the whole current
    /// window for replays, even after a reply buffer has accepted a record.
    pub async fn page(
        &mut self,
        db: &mut impl Queryable,
        offset: u64,
        plus: bool,
    ) -> Result<&[Entry]> {
        self.load(db, offset, plus, BATCH).await
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn is_fresh(&self) -> bool {
        self.start == 0 && self.rows.is_empty() && !self.eof
    }

    /// Seed the same cursor that a later opendir will consume. One extra
    /// row lets directories with up to 16 entries establish EOF immediately.
    #[cfg(target_os = "linux")]
    pub(crate) async fn preview(&mut self, db: &mut impl Queryable) -> Result<()> {
        self.load(db, 0, true, 17).await?;
        Ok(())
    }

    /// A full page says nothing about names beyond the last key.
    #[cfg(target_os = "linux")]
    pub(crate) fn covering_prefix(&self, name: &[u8]) -> Option<&[Entry]> {
        let rows = self.cached(0, true)?;
        (self.eof || rows.last().is_some_and(|last| name <= last.name.as_slice())).then_some(rows)
    }

    async fn load(
        &mut self,
        db: &mut impl Queryable,
        offset: u64,
        plus: bool,
        limit: usize,
    ) -> Result<&[Entry]> {
        if self.cached(offset, plus).is_some() {
            return Ok(&self.rows[(offset - self.start) as usize..]);
        }
        let after = match self.index(offset) {
            Some(0) => self.after.clone(),
            Some(i) => self.rows[i - 1].name.clone(),
            _ if offset == 0 => Vec::new(),
            // Only a seek outside the window needs an ordinal lookup.
            _ => {
                let sql = format!(
                    "SELECT name FROM {} e WHERE parent_id=?
                    ORDER BY name LIMIT 1 OFFSET ?",
                    self.view.entries()
                );
                let Some(name) = db.exec_first(sql, (self.parent, offset - 1)).await? else {
                    return Ok(&[]);
                };
                name
            }
        };
        let sql = scan_sql(self.view, plus, limit);
        let params = (self.parent, after.as_slice());
        let rows: Vec<Entry> = if plus {
            db.exec_map(
                sql,
                params,
                |(name, file_id, kind, mode, size, mtime_ns, ctime_ns)| Entry {
                    name,
                    file_id,
                    kind,
                    attributes: Some((mode, size, mtime_ns, ctime_ns).into()),
                },
            )
            .await?
        } else {
            db.exec_map(sql, params, |(name, file_id, kind)| Entry {
                name,
                file_id,
                kind,
                attributes: None,
            })
            .await?
        };
        self.eof = rows.len() < limit;
        self.start = offset;
        self.after = after;
        self.rows = rows;
        Ok(&self.rows)
    }
}

fn scan_sql(view: View, plus: bool, limit: usize) -> String {
    let entries = view.entries();
    let projection = if plus {
        format!(
            "e.name, e.file_id, e.kind, f.mode, f.size, f.mtime_ns, f.ctime_ns
                 FROM {entries} e JOIN {} f ON f.id = e.file_id",
            view.attributes()
        )
    } else {
        format!("e.name, e.file_id, e.kind FROM {entries} e")
    };
    format!(
        "SELECT {projection} WHERE e.parent_id = ? AND e.name > ?
             ORDER BY e.name LIMIT {limit}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plus_joins_and_neither_scan_transfers_lobs() {
        for plus in [true, false] {
            let sql = scan_sql(View::native(Volume([0; 16])), plus, BATCH);
            assert_eq!(sql.contains("JOIN"), plus);
            assert!(!sql.contains("content") && !sql.contains('*'));
            assert!(sql.contains("e.name > ?"));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn preview_covers_only_known_keys_until_eof() {
        let mut dir = Volume([1; 16]).namespace().directory(1);
        assert!(dir.is_fresh());
        assert!(dir.covering_prefix(b".a").is_none());
        dir.rows.push(Entry {
            name: vec![b'.', 0x80],
            file_id: 2,
            kind: REGULAR,
            attributes: Some(Attributes {
                mode: 0o100644,
                size: 1,
                mtime_ns: 0,
                ctime_ns: 0,
            }),
        });
        assert!(!dir.is_fresh());
        assert!(dir.covering_prefix(b".a").is_some());
        assert!(dir.covering_prefix(&[b'.', 0x80]).is_some());
        assert!(dir.covering_prefix(&[b'.', 0xff]).is_none());
        dir.eof = true;
        assert!(dir.covering_prefix(&[b'.', 0xff]).is_some());
        dir.rows.clear();
        assert!(!dir.is_fresh());
        assert_eq!(dir.covering_prefix(b".a"), Some([].as_slice()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn invalidation_keeps_the_last_consumed_name_including_at_page_boundaries() {
        let mut dir = Volume([1; 16]).namespace().directory(1);
        dir.start = 512;
        dir.after = b"previous".to_vec();
        dir.eof = true;
        dir.invalidate(512);
        assert_eq!(dir.after, b"previous");
        assert!(dir.cached(512, false).is_none());
        for name in [0x80, 0xff] {
            dir.rows.push(Entry {
                name: vec![name],
                file_id: 2,
                kind: REGULAR,
                attributes: None,
            });
        }
        dir.invalidate(513);
        assert_eq!(dir.after, [0x80]);
        assert_eq!(dir.start, 513);
        assert!(dir.cached(513, false).is_none());
        dir.invalidate(0);
        assert!(dir.after.is_empty());
        assert_eq!(dir.start, 0);
    }

    #[test]
    fn cookies_cover_replays_and_the_next_batch_boundary() {
        let mut dir = Volume([1; 16]).namespace().directory(1);
        dir.start = 512;
        dir.rows.push(Entry {
            name: vec![0xff],
            file_id: 2,
            kind: 1,
            attributes: None,
        });
        assert_eq!(dir.index(0), None);
        assert_eq!(dir.index(512), Some(0));
        assert_eq!(dir.index(513), Some(1));
        assert!(dir.cached(512, true).is_none());
        assert_eq!(dir.cached(512, false).unwrap()[0].name, [0xff]);
        assert!(dir.cached(513, false).is_none());
        dir.eof = true;
        assert_eq!(dir.cached(513, true), Some([].as_slice()));
        assert_eq!(dir.index(u64::MAX), None);
    }
}
