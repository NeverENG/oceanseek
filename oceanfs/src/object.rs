//! A file, directory or symlink is identified by its ID within a volume.
//! Renaming it never changes that ID. Only explicit reads fetch content.
use crate::volume::Volume;
use mysql_async::{Result, prelude::Queryable};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Attributes {
    pub mode: u16,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Object {
    pub id: u64,
    pub attr: Attributes,
}

#[cfg(target_os = "linux")]
pub(crate) const SMALL_FILE: u32 = 4096;

type AttributeRow = (u16, u64, i64, i64);

impl From<AttributeRow> for Attributes {
    fn from((mode, size, mtime_ns, ctime_ns): AttributeRow) -> Self {
        Self {
            mode,
            size,
            mtime_ns,
            ctime_ns,
        }
    }
}

impl From<(u64, u16, u64, i64, i64)> for Object {
    fn from((id, mode, size, mtime, ctime): (u64, u16, u64, i64, i64)) -> Self {
        Self {
            id,
            attr: (mode, size, mtime, ctime).into(),
        }
    }
}

impl Volume {
    pub async fn stat(self, db: &mut impl Queryable, id: u64) -> Result<Option<Object>> {
        let sql = format!(
            "SELECT mode,size,mtime_ns,ctime_ns FROM {}.files WHERE id=?",
            self.database()
        );
        let row: Option<AttributeRow> = db.exec_first(sql, (id,)).await?;
        Ok(row.map(|attr| Object {
            id,
            attr: attr.into(),
        }))
    }

    /// Recheck the size in SQL in case a sibling grew after enumeration.
    #[cfg(target_os = "linux")]
    pub(crate) async fn read_small(
        self,
        db: &mut impl Queryable,
        ids: Vec<u64>,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        let keys = vec!["?"; ids.len()].join(",");
        let sql = format!(
            "SELECT id,content FROM {}.files WHERE id IN ({keys})
             AND size <= {SMALL_FILE} AND content IS NOT NULL",
            self.database()
        );
        db.exec(sql, ids).await
    }

    pub async fn read(
        self,
        db: &mut impl Queryable,
        id: u64,
        offset: u64,
        size: u32,
    ) -> Result<Option<Vec<u8>>> {
        // Linux file offsets are signed. No valid file extends beyond this range.
        if offset >= i64::MAX as u64 || size == 0 {
            return Ok(Some(Vec::new()));
        }
        let sql = format!(
            "SELECT SUBSTR(content,?,?) FROM {}.files WHERE id=? AND content IS NOT NULL",
            self.database()
        );
        db.exec_first(sql, (offset + 1, size, id)).await
    }
}
