//! Read-only volume queries. Only explicit reads project LOB data.
use crate::{directory::Attributes, volume::Volume};
use mysql_async::{Result, prelude::Queryable};

#[derive(Clone, Copy)]
pub struct Node {
    pub id: u64,
    pub attr: Attributes,
}

#[cfg(target_os = "linux")]
pub(crate) const SMALL_FILE: u32 = 4096;

pub type Siblings = std::collections::BTreeMap<Vec<u8>, Node>;

type Row = (u64, u16, u64, i64, i64);

impl From<Row> for Node {
    fn from((id, mode, size, mtime_ns, ctime_ns): Row) -> Self {
        Self {
            id,
            attr: Attributes {
                mode,
                size,
                mtime_ns,
                ctime_ns,
            },
        }
    }
}

impl Volume {
    /// Probe one name or include the next few siblings for an ordered stat walk.
    /// A range can start *after* a missing key. Always match the requested bytes.
    pub async fn lookup(
        self,
        db: &mut impl Queryable,
        parent: u64,
        name: &[u8],
        prefetch: bool,
    ) -> Result<Option<(Node, Siblings)>> {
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
        let schema = self.database();
        let limit = if prefetch { 64 } else { 1 };
        let sql = format!(
            "SELECT e.name,f.id,f.mode,f.size,f.mtime_ns,f.ctime_ns
            FROM {schema}.entries e JOIN {schema}.files f ON f.id=e.file_id
            WHERE e.parent_id=? AND e.name >= ? ORDER BY e.name LIMIT {limit}"
        );
        let rows = db
            .exec_map(
                sql,
                (parent, name),
                |(name, id, mode, size, mtime, ctime)| {
                    (name, Node::from((id, mode, size, mtime, ctime)))
                },
            )
            .await?;
        Ok(rows.into_iter().collect())
    }

    pub async fn stat(self, db: &mut impl Queryable, id: u64) -> Result<Option<Node>> {
        let sql = format!(
            "SELECT id,mode,size,mtime_ns,ctime_ns FROM {}.files WHERE id=?",
            self.database()
        );
        Ok(db
            .exec_first::<Row, _, _>(sql, (id,))
            .await?
            .map(Node::from))
    }

    /// Resolve both synthetic directory entries together, including root's self-link.
    pub async fn dots(self, db: &mut impl Queryable, id: u64) -> Result<Option<[Node; 2]>> {
        let schema = self.database();
        let sql = format!(
            "SELECT d.id,d.mode,d.size,d.mtime_ns,d.ctime_ns,
                                   p.id,p.mode,p.size,p.mtime_ns,p.ctime_ns
            FROM {schema}.files d JOIN {schema}.files p ON p.id=d.parent_id WHERE d.id=?"
        );
        type Pair = (u64, u16, u64, i64, i64, u64, u16, u64, i64, i64);
        let pair: Option<Pair> = db.exec_first(sql, (id,)).await?;
        Ok(pair.map(|(id, m, s, t, c, p, pm, ps, pt, pc)| {
            [(id, m, s, t, c).into(), (p, pm, ps, pt, pc).into()]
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
