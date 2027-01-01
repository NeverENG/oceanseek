//! The control plane publishes a name only after the volume is ready.
use crate::{
    catalog::{self, Workspace},
    import, layer,
    volume::{Volume, unfinished_source},
};
use anyhow::{Context, Result, ensure};
use mysql_async::Conn;
use std::path::Path;

pub enum Import {
    Batched,
    Direct,
}

impl Workspace {
    pub async fn import(&self, db: &mut Conn, path: &Path, method: Import) -> Result<Volume> {
        self.load(db, path, method, false).await
    }

    pub async fn import_layered(
        &self,
        db: &mut Conn,
        path: &Path,
        method: Import,
    ) -> Result<Volume> {
        self.load(db, path, method, true).await
    }

    async fn load(
        &self,
        db: &mut Conn,
        path: &Path,
        method: Import,
        layered: bool,
    ) -> Result<Volume> {
        ensure!(
            path.symlink_metadata()?.is_dir(),
            "expected a directory: {}",
            path.display()
        );
        catalog::initialize(db).await?;
        if layered {
            layer::initialize(db).await?;
        }
        self.create(db, None, layered, async |db, volume| {
            volume.create_tables(db, layered).await?;
            match method {
                Import::Batched => import::load(db, volume, path).await,
                Import::Direct => import::direct::load(db, volume, path).await,
            }
        })
        .await
    }

    /// The source layout determines the snapshot protocol.
    pub async fn fork(&self, db: &mut Conn, target: &Workspace) -> Result<Volume> {
        let parent = catalog::resolve(db, self)
            .await?
            .with_context(|| format!("unknown workspace: {}", self.as_str()))?;
        if layer::lookup(db, parent).await?.is_some() {
            return layer::fork(db, parent, target).await;
        }
        target
            .create(db, Some(parent), false, async |db, volume| {
                let result = parent.fork_to(db, volume).await;
                if let Err(error) = &result
                    && unfinished_source(error)
                {
                    catalog::cancel_rejected_fork(db, volume, parent)
                        .await
                        .with_context(|| format!("{error}; check recover for the pending fork"))?;
                }
                result.map_err(Into::into)
            })
            .await
    }

    /// Registration pins the parent through DDL. On ambiguous failure leave
    /// the registration for recovery instead of retrying or dropping the volume.
    async fn create(
        &self,
        db: &mut Conn,
        parent: Option<Volume>,
        layered: bool,
        build: impl AsyncFnOnce(&mut Conn, Volume) -> Result<()>,
    ) -> Result<Volume> {
        ensure!(
            catalog::resolve(db, self).await?.is_none(),
            "workspace already exists: {}",
            self.as_str()
        );
        let volume = Volume(rand::random());
        #[cfg(target_os = "linux")]
        let _guard = crate::lifecycle::Guard::lock(volume)?;
        catalog::register(db, volume, parent).await?;
        async {
            build(db, volume).await?;
            volume.prepare_for_publish(db, layered).await?;
            if layered {
                layer::publish(db, volume, self).await?;
                return Ok(volume);
            }
            ensure!(
                catalog::publish(db, volume, self).await?,
                "volume already published or missing"
            );
            Ok(volume)
        }
        .await
        .with_context(|| {
            format!(
                "creating workspace {} (volume {})",
                self.as_str(),
                volume.database()
            )
        })
    }
}
