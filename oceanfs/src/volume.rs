use mysql_async::{Result, prelude::Queryable};

/// Opaque, never reused. The control plane allocates IDs before registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Volume(pub [u8; 16]);

pub const ROOT: u64 = 1;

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

    pub async fn fork_to(self, db: &mut impl Queryable, target: Volume) -> Result<()> {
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
        assert_eq!(v.database(), "ofs_v_00000000000000000000001234abcdef");
        assert_eq!(
            Volume([255; 16]).database(),
            format!("ofs_v_{}", "f".repeat(32))
        );
    }
}
