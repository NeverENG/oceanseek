//! Opt-in CLI checks. Use a disposable tenant. Volumes are left for inspection.
use anyhow::{Result, ensure};
use mysql_async::{Conn, Opts, prelude::Queryable};
use oceanfs::{catalog, directory::Directory, volume::ROOT};
use std::{
    fs,
    os::unix::{fs::symlink, net::UnixListener},
    process::{Command, Output},
};

fn cli(args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_oceanfs"))
        .env("OCEANFS_URL", std::env::var("OCEANFS_TEST_URL")?)
        .args(args)
        .output()?)
}

fn run(args: &[&str]) -> Result<Vec<u8>> {
    let out = cli(args)?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out.stdout)
}

async fn connect() -> Result<Conn> {
    let url = std::env::var("OCEANFS_TEST_URL")?;
    Ok(Conn::new(Opts::from_url(&url)?).await?)
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn import_and_list() -> Result<()> {
    let mut db = connect().await?;
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("tree");
    fs::create_dir_all(root.join("empty"))?;
    fs::write(root.join("binary"), [0, 255])?;
    symlink("../absent", root.join("link"))?;
    for i in 0..520 {
        fs::write(root.join(format!("z{i:03}")), [])?;
    }
    let name = format!("test-'雪-{}", rand::random::<u64>());
    let args = ["import", root.to_str().unwrap(), &name];
    run(&args)?;
    assert!(!cli(&args)?.status.success());
    fs::remove_dir_all(&root)?;

    let volume = catalog::resolve(&mut db, &name.parse().unwrap())
        .await?
        .unwrap();
    let mut dir = Directory::new(volume, ROOT);
    let first = dir.peek(&mut db, false).await?.unwrap();
    assert_eq!(first.name, b"binary");
    assert!(first.attributes.is_none());
    dir.consume();
    let next = dir.peek(&mut db, true).await?.unwrap();
    assert_eq!(next.name, b"empty");
    assert_eq!(next.attributes.as_ref().unwrap().mode & 0o170000, 0o040000);
    dir.consume();
    assert_eq!(dir.peek(&mut db, true).await?.unwrap().name, b"link");
    dir.consume();
    for i in 0..520 {
        let entry = dir.peek(&mut db, true).await?.unwrap();
        assert_eq!(entry.name, format!("z{i:03}").as_bytes());
        assert_eq!(entry.attributes.as_ref().unwrap().size, 0);
        dir.consume();
    }
    assert!(dir.peek(&mut db, true).await?.is_none());
    let rows: Vec<Option<Vec<u8>>> = db
        .query(format!(
            "SELECT content FROM {}.files ORDER BY id LIMIT 5",
            volume.database()
        ))
        .await?;
    assert_eq!(
        rows,
        [
            None,
            Some(vec![0, 255]),
            None,
            Some(b"../absent".to_vec()),
            Some(vec![])
        ]
    );

    // An error after registration must not publish even a partially loaded volume.
    fs::create_dir(&root)?;
    let _socket = UnixListener::bind(root.join("socket"))?;
    let bad = format!("{name}-failed");
    assert!(
        !cli(&["import", root.to_str().unwrap(), &bad])?
            .status
            .success()
    );
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name,"mounted":false,"mountpoint":null})));
    assert!(!list.iter().any(|row| row["name"] == bad));
    Ok(())
}

#[tokio::test]
#[ignore = "requires OceanSeek LOB_WRITEAPPEND and FORK DATABASE"]
async fn stream_and_fork() -> Result<()> {
    let mut db = connect().await?;
    let temp = tempfile::tempdir()?;
    let bytes: Vec<u8> = (0..=255).cycle().take(2 * 1024 * 1024 + 7).collect();
    fs::write(temp.path().join("large"), &bytes)?;
    let main = format!("main-{}", rand::random::<u64>());
    let trial = format!("{main}-trial");
    run(&["import", temp.path().to_str().unwrap(), &main])?;
    temp.close()?;
    run(&["fork", &main, &trial])?;
    let source = catalog::resolve(&mut db, &main.parse().unwrap())
        .await?
        .unwrap();
    let target = catalog::resolve(&mut db, &trial.parse().unwrap())
        .await?
        .unwrap();
    assert_ne!(source, target);
    db.query_drop(format!(
        "UPDATE {}.files SET content=X'01',size=1 WHERE id=2",
        source.database()
    ))
    .await?;
    let snapshot: Option<Vec<u8>> = db
        .query_first(format!(
            "SELECT content FROM {}.files WHERE id=2",
            target.database()
        ))
        .await?;
    ensure!(
        snapshot.as_ref() == Some(&bytes),
        "fork did not preserve binary content"
    );
    Ok(())
}
