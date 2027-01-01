use mysql_async::{Result, prelude::Queryable};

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

    /// Probe both schemas by root ID. Retry visibility delays only, never the DDL.
    pub(crate) async fn wait_for_root(self, db: &mut impl Queryable) -> anyhow::Result<()> {
        let name = self.database();
        let sql = format!(
            "SELECT f.mode FROM {name}.files f LEFT JOIN {name}.entries e ON e.parent_id=f.id
             WHERE f.id=? AND f.parent_id=f.id LIMIT 1"
        );
        for attempt in 0..=7 {
            match db.exec_first::<u16, _, _>(&sql, (ROOT,)).await {
                Ok(Some(mode)) => {
                    anyhow::ensure!(mode & 0o170000 == 0o040000, "invalid root directory");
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
        db.query_drop(format!(
            "FORK DATABASE {} TO {}",
            self.database(),
            target.database()
        ))
        .await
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
