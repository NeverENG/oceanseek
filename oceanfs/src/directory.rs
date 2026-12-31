//! Forward scans for one open directory. The caller owns FUSE offsets and
//! must discard the window on rewind, explicit seek or a conflicting mutation.
use crate::volume::Volume;
use mysql_async::{Result, prelude::Queryable};
use std::collections::VecDeque;

const BATCH: usize = 512;

#[derive(Debug, PartialEq)]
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
    after: Vec<u8>,
    rows: VecDeque<Entry>,
    eof: bool,
}

impl Directory {
    pub fn new(volume: Volume, parent: u64) -> Self {
        Self {
            volume,
            parent,
            after: Vec::new(),
            rows: VecDeque::new(),
            eof: false,
        }
    }

    fn needs_batch(&self, plus: bool) -> bool {
        match self.rows.front() {
            Some(row) => plus && row.attributes.is_none(),
            None => !self.eof,
        }
    }

    /// Peek until the kernel reply buffer accepts this entry. A plain-to-plus
    /// switch re-reads only the unconsumed suffix, starting at the last ACK.
    pub async fn peek(&mut self, db: &mut impl Queryable, plus: bool) -> Result<Option<&Entry>> {
        if self.needs_batch(plus) {
            let sql = scan_sql(self.volume, plus);
            let params = (self.parent, self.after.as_slice());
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
            self.rows = rows.into();
        }
        Ok(self.rows.front())
    }

    /// Call only after ReplyDirectory[Plus]::add returned false.
    pub fn consume(&mut self) {
        if let Some(entry) = self.rows.pop_front() {
            self.after = entry.name;
        }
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
    fn mode_changes_resume_from_the_last_accepted_binary_name() {
        let mut dir = Directory::new(Volume([1; 16]), 1);
        assert!(dir.needs_batch(false));
        for byte in [0x80, 0xff] {
            dir.rows.push_back(Entry {
                name: vec![byte],
                file_id: 2,
                kind: 1,
                attributes: None,
            });
        }
        dir.eof = true;
        assert!(!dir.needs_batch(false));
        assert!(dir.after.is_empty());
        dir.consume();
        assert!(dir.needs_batch(true));
        assert_eq!(dir.after, [0x80]);
        assert_eq!(dir.rows.front().unwrap().name, [0xff]);
        dir.consume();
        assert!(!dir.needs_batch(true));
    }
}
