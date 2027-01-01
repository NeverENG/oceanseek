use mysql_async::{Conn, Result, prelude::Queryable};

/// Opaque, never reused. The control plane allocates IDs before registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Volume(pub [u8; 16]);

pub const ROOT: u64 = 1;

impl std::str::FromStr for Volume {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let hex = value
            .strip_prefix("ofs_v_")
            .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or("expected ofs_v_ followed by 32 hexadecimal digits")?;
        Ok(Self(u128::from_str_radix(hex, 16).unwrap().to_be_bytes()))
    }
}

impl Volume {
    pub fn database(self) -> String {
        format!("ofs_v_{:032x}", u128::from_be_bytes(self.0))
    }

    /// DDL is not atomic with catalog publication. Leave failures unpublished.
    pub async fn create(self, db: &mut impl Queryable) -> Result<()> {
        let name = self.database();
        db.query_drop(format!("CREATE DATABASE {name}")).await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.entries (
            parent_id BIGINT UNSIGNED NOT NULL,
            name VARBINARY(255) NOT NULL,
            file_id BIGINT UNSIGNED NOT NULL,
            kind TINYINT UNSIGNED NOT NULL,
            PRIMARY KEY (parent_id, name)
        )"
        ))
        .await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.files (
            id BIGINT UNSIGNED PRIMARY KEY,
            parent_id BIGINT UNSIGNED NULL,
            mode SMALLINT UNSIGNED NOT NULL,
            size BIGINT UNSIGNED NOT NULL,
            mtime_ns BIGINT NOT NULL,
            ctime_ns BIGINT NOT NULL,
            content LONGBLOB NULL
        )"
        ))
        .await
    }

    // Delete the marker and the object in one statement. Never delete by
    // inode alone: after a remount the number may belong to a linked file.
    #[cfg(target_os = "linux")]
    pub(crate) async fn release_detached(self, db: &mut impl Queryable, id: u64) -> Result<()> {
        let name = self.database();
        db.exec_drop(
            format!(
                "DELETE e,f FROM {name}.entries e JOIN {name}.files f ON f.id=e.file_id
                     WHERE e.parent_id=0 AND e.name=? AND e.file_id=?"
            ),
            (id.to_be_bytes(), id),
        )
        .await
    }

    /// Only for an unpublished branch or an exclusively claimed mount.
    /// A clean volume needs one empty primary-key range read and no DML.
    pub(crate) async fn reap_detached(self, db: &mut Conn) -> anyhow::Result<()> {
        let name = self.database();
        const BATCH: usize = 64;
        let scan = format!(
            "SELECT name FROM {name}.entries WHERE parent_id=0 ORDER BY name LIMIT {BATCH}"
        );
        loop {
            let keys: Vec<Vec<u8>> = db.query(&scan).await?;
            let Some(last) = keys.last() else {
                return Ok(());
            };
            db.exec_drop(
                format!(
                    "DELETE e,f FROM {name}.entries e JOIN {name}.files f ON f.id=e.file_id
                         WHERE e.parent_id=0 AND e.name<=? AND e.file_id>1"
                ),
                (last,),
            )
            .await?;
            anyhow::ensure!(
                db.affected_rows() == 2 * keys.len() as u64,
                "inconsistent detached entries"
            );
            if keys.len() < BATCH {
                return Ok(());
            }
        }
    }

    /// Fold the orphan probe into the root check so clean forks need no
    /// extra round trip. Retry visibility delays only, never DML or DDL.
    pub(crate) async fn prepare_for_publish(self, db: &mut Conn) -> anyhow::Result<()> {
        let name = self.database();
        let sql = format!(
            "SELECT f.mode,e.file_id FROM {name}.files f LEFT JOIN {name}.entries e ON e.parent_id=0
             WHERE f.id=? AND f.parent_id=f.id LIMIT 1"
        );
        for attempt in 0..=7 {
            match db
                .exec_first::<(u16, Option<u64>), _, _>(&sql, (ROOT,))
                .await
            {
                Ok(Some((mode, detached))) => {
                    anyhow::ensure!(mode & 0o170000 == 0o040000, "invalid root directory");
                    if detached.is_some() {
                        self.reap_detached(db).await?;
                    }
                    return Ok(());
                }
                Ok(None) => {}
                Err(mysql_async::Error::Server(e))
                    if matches!(e.code, 1049 | 1146) && attempt < 7 => {}
                Err(error) => return Err(error.into()),
            }
            if attempt == 7 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10 << attempt)).await;
        }
        anyhow::bail!("missing root directory")
    }

    pub(crate) async fn fork_to(self, db: &mut impl Queryable, target: Volume) -> Result<()> {
        let sql = format!("FORK DATABASE {} TO {}", self.database(), target.database());
        // ObDDLService checks this conflict before creating the destination.
        // A readable branch can still be finalizing. Never replay a lost ACK
        // or a different 4179 (e.g. a concurrency limit).
        const UNFINISHED: &str = "fork from an unfinished fork destination is not allowed";
        // Two minutes of backoff, capped at five seconds between attempts.
        let mut delays = (1..5).chain(std::iter::repeat_n(5, 22));
        loop {
            match db.query_drop(&sql).await {
                Err(mysql_async::Error::Server(e)) if e.code == 4179 && e.message == UNFINISHED => {
                    let Some(seconds) = delays.next() else {
                        return Err(e.into());
                    };
                    tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                }
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_identifiers_are_fixed_width_and_byte_ordered() {
        let v = Volume(0x1234abcdef_u128.to_be_bytes());
        assert_eq!(v.database().parse(), Ok(v));
        assert!("ofs_v_1".parse::<Volume>().is_err());
        assert!(format!("{};", v.database()).parse::<Volume>().is_err());
        assert_eq!(v.database(), "ofs_v_00000000000000000000001234abcdef");
        assert_eq!(
            Volume([255; 16]).database(),
            format!("ofs_v_{}", "f".repeat(32))
        );
    }
}
