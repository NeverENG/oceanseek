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
        self.create_tables(db, false).await
    }

    pub(crate) async fn create_tables(self, db: &mut impl Queryable, layered: bool) -> Result<()> {
        let (column, prefix) = if layered {
            ("layer_id BIGINT UNSIGNED NOT NULL DEFAULT 0,", "layer_id,")
        } else {
            ("", "")
        };
        let name = self.database();
        db.query_drop(format!("CREATE DATABASE {name}")).await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.entries (
            {column}
            parent_id BIGINT UNSIGNED NOT NULL,
            name VARBINARY(255) NOT NULL,
            file_id BIGINT UNSIGNED NOT NULL,
            kind TINYINT UNSIGNED NOT NULL,
            PRIMARY KEY ({prefix}parent_id, name)
        )"
        ))
        .await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.files (
            {column}
            id BIGINT UNSIGNED NOT NULL,
            parent_id BIGINT UNSIGNED NULL,
            mode SMALLINT UNSIGNED NOT NULL,
            size BIGINT UNSIGNED NOT NULL,
            mtime_ns BIGINT NOT NULL,
            ctime_ns BIGINT NOT NULL,
            content LONGBLOB NULL,
            PRIMARY KEY ({prefix}id)
        )"
        ))
        .await
    }

    /// Fold the orphan probe into the root check so clean forks need no
    /// extra round trip. Retry visibility delays only, never DML or DDL.
    pub(crate) async fn prepare_for_publish(
        self,
        db: &mut Conn,
        layered: bool,
    ) -> anyhow::Result<()> {
        let name = self.database();
        let (file, entry) = if layered {
            ("f.layer_id=0 AND ", "e.layer_id=0 AND ")
        } else {
            ("", "")
        };
        let sql = format!(
            "SELECT f.mode,e.file_id FROM {name}.files f
             LEFT JOIN {name}.entries e ON {entry}e.parent_id=0
             WHERE {file}f.id=? AND f.parent_id=f.id LIMIT 1"
        );
        for attempt in 0..=7 {
            match db
                .exec_first::<(u16, Option<u64>), _, _>(&sql, (ROOT,))
                .await
            {
                Ok(Some((mode, detached))) => {
                    anyhow::ensure!(mode & 0o170000 == 0o040000, "invalid root directory");
                    if detached.is_some() {
                        anyhow::ensure!(!layered, "invalid imported layer with detached objects");
                        self.namespace().reap_detached(db).await?;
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
        // Two minutes of backoff, capped at five seconds between attempts.
        let mut delays = (1..5).chain(std::iter::repeat_n(5, 22));
        loop {
            match db.query_drop(&sql).await {
                Err(e) if unfinished_source(&e) => {
                    let Some(seconds) = delays.next() else {
                        return Err(e);
                    };
                    tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                }
                result => return result,
            }
        }
    }
}

// ObDDLService checks this conflict before creating the destination.
// Neither a lost reply nor a different 4179 proves that no DDL ran.
pub(crate) fn unfinished_source(error: &mysql_async::Error) -> bool {
    matches!(error, mysql_async::Error::Server(e) if e.code == 4179
        && e.message == "fork from an unfinished fork destination is not allowed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_pre_creation_rejection_allows_retry_and_cleanup() {
        let error = |code, msg: &str| {
            mysql_async::Error::Server(mysql_async::ServerError {
                code,
                state: "HY000".into(),
                message: msg.into(),
            })
        };
        let busy = "fork from an unfinished fork destination is not allowed";
        assert!(unfinished_source(&error(4179, busy)));
        assert!(!unfinished_source(&error(
            4179,
            "too many concurrent fork operations from the same source database are not allowed"
        )));
        assert!(!unfinished_source(&error(2013, busy)));
    }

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
