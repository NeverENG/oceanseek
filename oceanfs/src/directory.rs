//! Bounded keyset scan for an immutable directory. Linux can resume inside
//! the last reply when getdents() consumed only a prefix of its records.
use crate::volume::Volume;
use mysql_async::{Result, prelude::Queryable};

const BATCH: usize = 512;

// Stable values stored in entries.kind, independent of the host dirent ABI.
pub(crate) const REGULAR: u8 = 1;
pub(crate) const DIRECTORY: u8 = 2;
pub(crate) const SYMLINK: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Attributes {
    pub mode: u16,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

#[derive(Debug, PartialEq)]
pub struct Entry {
    pub name: Vec<u8>,
    pub file_id: u64,
    pub kind: u8,
    pub attributes: Option<Attributes>,
}

pub struct Directory {
    volume: Volume,
    parent: u64,
    start: u64,
    rows: Vec<Entry>,
    eof: bool,
}

impl Directory {
    pub fn new(volume: Volume, parent: u64) -> Self {
        Self {
            volume,
            parent,
            start: 0,
            rows: Vec::new(),
            eof: false,
        }
    }

    fn index(&self, offset: u64) -> Option<usize> {
        let index = offset.checked_sub(self.start)?;
        (index <= self.rows.len() as u64).then_some(index as usize)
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
        if self.cached(offset, plus).is_some() {
            return Ok(&self.rows[(offset - self.start) as usize..]);
        }
        let after = match self.index(offset) {
            Some(i) if i > 0 => self.rows[i - 1].name.clone(),
            _ if offset == 0 => Vec::new(),
            // Only a seek outside the window needs an ordinal lookup.
            _ => {
                let sql = format!(
                    "SELECT name FROM {}.entries WHERE parent_id=?
                    ORDER BY name LIMIT 1 OFFSET ?",
                    self.volume.database()
                );
                let Some(name) = db.exec_first(sql, (self.parent, offset - 1)).await? else {
                    return Ok(&[]);
                };
                name
            }
        };
        let sql = scan_sql(self.volume, plus);
        let params = (self.parent, after);
        let rows: Vec<Entry> = if plus {
            db.exec_map(
                sql,
                params,
                |(name, file_id, kind, mode, size, mtime_ns, ctime_ns)| Entry {
                    name,
                    file_id,
                    kind,
                    attributes: Some(Attributes {
                        mode,
                        size,
                        mtime_ns,
                        ctime_ns,
                    }),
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
        self.eof = rows.len() < BATCH;
        self.start = offset;
        self.rows = rows;
        Ok(&self.rows)
    }
}

fn scan_sql(volume: Volume, plus: bool) -> String {
    let db = volume.database();
    let projection = if plus {
        format!(
            "e.name, e.file_id, e.kind, f.mode, f.size, f.mtime_ns, f.ctime_ns
                 FROM {db}.entries e JOIN {db}.files f ON f.id = e.file_id"
        )
    } else {
        format!("e.name, e.file_id, e.kind FROM {db}.entries e")
    };
    format!(
        "SELECT {projection} WHERE e.parent_id = ? AND e.name > ?
             ORDER BY e.name LIMIT {BATCH}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plus_joins_and_neither_scan_transfers_lobs() {
        for plus in [true, false] {
            let sql = scan_sql(Volume([0; 16]), plus);
            assert_eq!(sql.contains("JOIN"), plus);
            assert!(!sql.contains("content") && !sql.contains('*'));
            assert!(sql.contains("e.name > ?"));
        }
    }

    #[test]
    fn cookies_cover_replays_and_the_next_batch_boundary() {
        let mut dir = Directory::new(Volume([1; 16]), 1);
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
