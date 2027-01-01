use crate::{
    catalog::{self, Workspace},
    import,
    volume::Volume,
};
use anyhow::{Context, Result, ensure};
use mysql_async::Conn;
use std::path::Path;

pub enum Source<'a> {
    Tree(&'a Path),
    Direct(&'a Path),
    Branch(Volume),
}

/// The name is the publication boundary. Never retry DDL or drop a database
/// on an ambiguous error: a lost response may follow a successful commit.
pub async fn create(db: &mut Conn, target: &Workspace, source: Source<'_>) -> Result<Volume> {
    if let Source::Tree(path) | Source::Direct(path) = source {
        ensure!(
            path.symlink_metadata()?.is_dir(),
            "expected a directory: {}",
            path.display()
        );
        catalog::initialize(db).await?;
    }
    ensure!(
        catalog::resolve(db, target).await?.is_none(),
        "workspace already exists: {}",
        target.as_str()
    );
    let volume = Volume(rand::random());
    #[cfg(target_os = "linux")]
    let _build = crate::lifecycle::Guard::lock(volume)?;
    let parent = match source {
        Source::Branch(volume) => Some(volume),
        Source::Tree(_) | Source::Direct(_) => None,
    };
    catalog::register(db, volume, parent).await?;
    let build = async {
        match source {
            Source::Branch(parent) => parent.fork_to(db, volume).await?,
            Source::Tree(path) | Source::Direct(path) => {
                volume.create(db).await?;
                if matches!(source, Source::Direct(_)) {
                    import::direct::load(db, volume, path).await?;
                } else {
                    import::load(db, volume, path).await?;
                }
            }
        }
        volume.prepare_for_publish(db).await?;
        ensure!(
            catalog::publish(db, volume, target).await?,
            "volume already published or missing"
        );
        Ok(volume)
    };
    build.await.with_context(|| {
        format!(
            "creating workspace {} (volume {})",
            target.as_str(),
            volume.database()
        )
    })
}
