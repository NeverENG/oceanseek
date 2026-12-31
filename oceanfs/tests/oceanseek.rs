//! Run only against an empty, disposable OceanSeek tenant. Leaves both volumes
//! available for inspection and never drops a database.
use mysql_async::{Conn, Opts, prelude::Queryable};
use oceanfs::{
    catalog,
    directory::Directory,
    volume::{ROOT, Volume},
};

#[tokio::test]
#[ignore = "requires an empty OceanSeek tenant with FORK DATABASE support"]
async fn publish_and_fork() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("OCEANFS_TEST_URL")?;
    let mut db = Conn::new(Opts::from_url(&url)?).await?;
    let main = "main".parse()?;
    let source = Volume([1; 16]);
    let target = Volume([2; 16]);
    catalog::initialize(&mut db).await?;
    catalog::register(&mut db, source).await?;
    assert_eq!(catalog::resolve(&mut db, &main).await?, None);
    source.create(&mut db).await?;
    let name = source.database();
    db.query_drop(format!(
        "INSERT INTO {name}.files
        (id, parent_id, mode, size, mtime_ns, ctime_ns, content) VALUES
        (1,1,16877,0,0,0,NULL),(2,NULL,33188,1,0,0,X'00'),(3,NULL,33188,2,0,0,X'00FF')"
    ))
    .await?;
    db.query_drop(format!(
        "INSERT INTO {name}.entries (parent_id,name,file_id,kind)
        VALUES (1,X'80',2,1),(1,X'FF',3,1)"
    ))
    .await?;
    assert!(catalog::publish(&mut db, source, &main).await?);
    assert_eq!(catalog::resolve(&mut db, &main).await?, Some(source));
    catalog::register(&mut db, target).await?;
    source.fork_to(&mut db, target).await?;
    db.query_drop(format!(
        "UPDATE {name}.files SET content=X'01',size=1 WHERE id=3"
    ))
    .await?;

    let mut dir = Directory::new(target, ROOT);
    assert_eq!(dir.peek(&mut db, false).await?.unwrap().name, [0x80]);
    dir.consume();
    let last = dir.peek(&mut db, true).await?.unwrap();
    assert_eq!(last.name, [0xff]);
    assert_eq!(last.attributes.as_ref().unwrap().size, 2);
    dir.consume();
    assert!(dir.peek(&mut db, true).await?.is_none());
    let bytes: Option<Vec<u8>> = db
        .query_first(format!(
            "SELECT content FROM {}.files WHERE id=3",
            target.database()
        ))
        .await?;
    assert_eq!(bytes, Some(vec![0, 255]));
    db.disconnect().await?;
    Ok(())
}
