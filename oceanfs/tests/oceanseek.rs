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
    // A missing name inside a prefetched range must not alias the next sibling.
    assert!(
        volume
            .lookup(&mut db, ROOT, b"binars", true)
            .await?
            .is_none()
    );
    let (hit, siblings) = volume
        .lookup(&mut db, ROOT, b"binary", true)
        .await?
        .unwrap();
    assert_eq!(siblings.len(), 63);
    assert_eq!(volume.read(&mut db, hit.id, 1, 10).await?, Some(vec![255]));
    assert_eq!(volume.read(&mut db, hit.id, 2, 10).await?, Some(vec![]));
    let mut dir = Directory::new(volume, ROOT);
    let first = &dir.page(&mut db, 0, false).await?[0];
    assert_eq!(first.name, b"binary");
    assert!(first.attributes.is_none());
    let plus = dir.page(&mut db, 1, true).await?;
    assert_eq!(plus[0].name, b"empty");
    assert_eq!(
        plus[0].attributes.as_ref().unwrap().mode & 0o170000,
        0o040000
    );
    assert_eq!(plus[1].name, b"link");
    for i in 0..520 {
        let entry = &dir.page(&mut db, i + 3, true).await?[0];
        assert_eq!(entry.name, format!("z{i:03}").as_bytes());
        assert_eq!(entry.attributes.as_ref().unwrap().size, 0);
    }
    assert!(dir.page(&mut db, 523, true).await?.is_empty());
    assert_eq!(dir.page(&mut db, 13, false).await?[0].name, b"z010");
    assert_eq!(dir.page(&mut db, 0, true).await?[0].name, b"binary");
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

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires Linux /dev/fuse and a disposable MySQL-mode tenant"]
fn read_only_mount() -> Result<()> {
    use std::{
        ffi::OsStr,
        os::unix::{ffi::OsStrExt, fs::FileExt},
    };
    let temp = tempfile::tempdir()?;
    let input = temp.path().join("input");
    let mount = temp.path().join("read only");
    let point = mount.to_str().unwrap();
    let name = format!("read-{}", rand::random::<u64>());
    fs::create_dir(&mount)?;
    fs::create_dir_all(input.join("sub"))?;
    let raw = OsStr::from_bytes(b"non-utf8-\xff");
    let bytes: Vec<u8> = (0..=255).cycle().take(513 * 1024 + 7).collect();
    fs::write(input.join(raw), &bytes)?;
    symlink(raw, input.join("link"))?;
    for i in 0..801 {
        fs::write(input.join("sub").join(i.to_string()), [])?;
    }
    run(&["import", input.to_str().unwrap(), &name])?;
    fs::remove_dir_all(&input)?;
    run(&["mount", &name, point])?;
    struct Cleanup<'a>(&'a str);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            let _ = cli(&["unmount", self.0]);
        }
    }
    let guard = Cleanup(point);
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name, "mounted":true, "mountpoint":point})));
    assert!(!cli(&["mount", &name, point])?.status.success());
    for _ in 0..2 {
        assert_eq!(
            fs::read_link(mount.join("link"))?,
            std::path::Path::new(raw)
        );
        ensure!(fs::read(mount.join("link"))? == bytes, "binary mismatch");
        let names = fs::read_dir(mount.join("sub"))?
            .map(|child| Ok(child?.file_name()))
            .collect::<std::io::Result<std::collections::HashSet<_>>>()?;
        assert_eq!(names.len(), 801);
        assert!(names.contains(OsStr::new("800")));
        assert!(!mount.join("missing").try_exists()?);
    }
    let file = fs::File::open(mount.join(raw))?;
    let mut tail = [0; 16];
    assert_eq!(file.read_at(&mut tail, bytes.len() as u64 - 7)?, 7);
    assert_eq!(&tail[..7], &bytes[bytes.len() - 7..]);
    assert!(fs::write(mount.join("new"), []).is_err());
    assert!(!cli(&["unmount", point])?.status.success());
    drop(file);
    drop(guard);
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name, "mounted":false, "mountpoint":null})));
    assert!(fs::read_dir(&mount)?.next().is_none());
    Ok(())
}
