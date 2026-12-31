//! Read-only Linux adapter. The kernel owns inode and data caching. Only
//! open directories need userspace state because files have stable IDs.
use crate::{
    directory::{Attributes, DIRECTORY, Directory, REGULAR, SYMLINK},
    read::{Node, Siblings},
    volume::Volume,
};
use fuser::{
    Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo, InitFlags,
    KernelConfig, LockOwner, OpenAccMode, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory,
    ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, Request,
};
use mysql_async::{Conn, Pool};
use nix::unistd::{getegid, geteuid};
use std::{
    collections::HashMap,
    ffi::OsStr,
    io,
    os::unix::ffi::OsStrExt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

const TTL: Duration = Duration::from_secs(60);
const GENERATION: Generation = Generation(0);

fn directory_flags(offered: InitFlags) -> InitFlags {
    let plus = InitFlags::FUSE_DO_READDIRPLUS;
    if offered.contains(plus) {
        offered & (plus | InitFlags::FUSE_READDIRPLUS_AUTO)
    } else {
        InitFlags::empty()
    }
}

fn time(ns: i64) -> SystemTime {
    let delta = Duration::from_nanos(ns.unsigned_abs());
    if ns < 0 {
        UNIX_EPOCH - delta
    } else {
        UNIX_EPOCH + delta
    }
}

struct Owner {
    uid: u32,
    gid: u32,
}

impl Owner {
    fn attr(&self, id: u64, meta: &Attributes) -> FileAttr {
        let kind = match meta.mode & 0o170000 {
            0o040000 => FileType::Directory,
            0o120000 => FileType::Symlink,
            _ => FileType::RegularFile,
        };
        FileAttr {
            ino: INodeNo(id),
            size: meta.size,
            blocks: meta.size.div_ceil(512),
            atime: time(meta.mtime_ns),
            mtime: time(meta.mtime_ns),
            ctime: time(meta.ctime_ns),
            crtime: UNIX_EPOCH,
            kind,
            perm: meta.mode & 0o7777,
            // A link count of one disables find's leaf optimization for directories.
            nlink: 1,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
}

struct OpenDir {
    cursor: Directory,
    dots: Option<[Node; 2]>,
}

enum Page {
    Plain(ReplyDirectory),
    Plus(ReplyDirectoryPlus),
}

impl Page {
    fn add(
        &mut self,
        name: &[u8],
        offset: u64,
        id: u64,
        kind: FileType,
        attr: Option<&Attributes>,
        owner: &Owner,
    ) -> Result<bool, Errno> {
        let name = OsStr::from_bytes(name);
        Ok(match self {
            Self::Plain(reply) => reply.add(INodeNo(id), offset, kind, name),
            Self::Plus(reply) => {
                let attr = owner.attr(id, attr.ok_or(Errno::EIO)?);
                reply.add(INodeNo(id), offset, name, &TTL, &attr, GENERATION)
            }
        })
    }

    fn finish(self, result: Result<(), Errno>) {
        match (self, result) {
            (Self::Plain(reply), Ok(())) => reply.ok(),
            (Self::Plus(reply), Ok(())) => reply.ok(),
            (Self::Plain(reply), Err(e)) => reply.error(e),
            (Self::Plus(reply), Err(e)) => reply.error(e),
        }
    }
}

/// One small window per immutable mount for Git-style ordered lstat walks.
/// Transfer each hit to the kernel dentry cache, then forget it here.
#[derive(Default)]
struct LookupWindow {
    parent: u64,
    previous: Vec<u8>,
    siblings: Siblings,
}

pub struct ReadOnly {
    volume: Volume,
    pool: Pool,
    runtime: Handle,
    owner: Owner,
    lookups: Mutex<LookupWindow>,
    next: AtomicU64,
    dirs: Mutex<HashMap<u64, Arc<Mutex<OpenDir>>>>,
}

impl ReadOnly {
    pub fn new(volume: Volume, pool: Pool) -> Self {
        Self {
            volume,
            pool,
            runtime: Handle::current(),
            owner: Owner {
                uid: geteuid().as_raw(),
                gid: getegid().as_raw(),
            },
            lookups: Mutex::default(),
            next: AtomicU64::new(1),
            dirs: Mutex::default(),
        }
    }

    // Called on bounded fuser workers. The runtime's I/O driver stays on the
    // session thread. No per-request task queue or unbounded connection fanout.
    fn query<T>(
        &self,
        run: impl AsyncFnOnce(&mut Conn) -> mysql_async::Result<Option<T>>,
    ) -> Result<T, Errno> {
        self.runtime
            .block_on(async {
                let mut db = self.pool.get_conn().await?;
                run(&mut db).await
            })
            .map_err(|_| Errno::EIO)?
            .ok_or(Errno::ENOENT)
    }

    fn resolve(&self, parent: u64, name: &[u8]) -> Result<Node, Errno> {
        let prefetch = {
            let mut window = self.lookups.lock().unwrap();
            if window.parent == parent {
                if let Some(hit) = window.siblings.remove(name) {
                    return Ok(hit);
                }
                window.previous.as_slice() < name
            } else {
                false
            }
        };
        let (node, siblings) =
            self.query(async |db| self.volume.lookup(db, parent, name, prefetch).await)?;
        *self.lookups.lock().unwrap() = LookupWindow {
            parent,
            previous: name.to_vec(),
            siblings,
        };
        Ok(node)
    }

    fn data(&self, ino: INodeNo, offset: u64, size: u32, reply: ReplyData) {
        match self.query(async |db| self.volume.read(db, ino.0, offset, size).await) {
            Ok(bytes) => reply.data(&bytes),
            Err(e) => reply.error(e),
        }
    }

    fn directory(&self, ino: INodeNo, fh: FileHandle, offset: u64, mut page: Page) {
        let result = self.fill(ino, fh, offset, &mut page);
        page.finish(result);
    }

    fn fill(
        &self,
        ino: INodeNo,
        fh: FileHandle,
        mut offset: u64,
        page: &mut Page,
    ) -> Result<(), Errno> {
        // Never hold the handle table lock across I/O.
        let handle = self
            .dirs
            .lock()
            .unwrap()
            .get(&fh.0)
            .cloned()
            .ok_or(Errno::EBADF)?;
        let mut dir = handle.lock().map_err(|_| Errno::EIO)?;
        if offset < 2 {
            if dir.dots.is_none() {
                dir.dots = Some(self.query(async |db| self.volume.dots(db, ino.0).await)?);
            }
            for dot in dir.dots.iter().flatten().skip(offset as usize) {
                let name: &[u8] = if offset == 0 { b"." } else { b".." };
                if page.add(
                    name,
                    offset + 1,
                    dot.id,
                    FileType::Directory,
                    Some(&dot.attr),
                    &self.owner,
                )? {
                    return Ok(());
                }
                offset += 1;
            }
        }
        let plus = matches!(page, Page::Plus(_));
        let cursor = &mut dir.cursor;
        let rows = match cursor.cached(offset - 2, plus) {
            Some(rows) => rows,
            None => self
                .runtime
                .block_on(async {
                    let mut db = self.pool.get_conn().await?;
                    cursor.page(&mut db, offset - 2, plus).await
                })
                .map_err(|_| Errno::EIO)?,
        };
        for row in rows {
            let kind = match row.kind {
                REGULAR => FileType::RegularFile,
                DIRECTORY => FileType::Directory,
                SYMLINK => FileType::Symlink,
                _ => return Err(Errno::EIO),
            };
            if page.add(
                &row.name,
                offset + 1,
                row.file_id,
                kind,
                row.attributes.as_ref(),
                &self.owner,
            )? {
                break;
            }
            offset += 1;
        }
        Ok(())
    }
}

impl Filesystem for ReadOnly {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        config
            .add_capabilities(
                directory_flags(config.capabilities())
                    | (config.capabilities() & InitFlags::FUSE_CACHE_SYMLINKS),
            )
            .map_err(|flags| io::Error::other(format!("unsupported FUSE flags: {flags:?}")))
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.resolve(parent.0, name.as_bytes()) {
            Ok(node) => reply.entry(&TTL, &self.owner.attr(node.id, &node.attr), GENERATION),
            // Linux accepts nodeid zero as a negative dentry with a TTL. Only
            // cache genuine misses, never a connection or storage failure.
            Err(Errno::ENOENT) => {
                let missing = Attributes {
                    mode: 0,
                    size: 0,
                    mtime_ns: 0,
                    ctime_ns: 0,
                };
                reply.entry(&TTL, &self.owner.attr(0, &missing), GENERATION);
            }
            Err(e) => reply.error(e),
        }
    }

    fn getattr(&self, _: &Request, ino: INodeNo, _: Option<FileHandle>, reply: ReplyAttr) {
        match self.query(async |db| self.volume.stat(db, ino.0).await) {
            Ok(node) => reply.attr(&TTL, &self.owner.attr(node.id, &node.attr)),
            Err(e) => reply.error(e),
        }
    }

    fn open(&self, _: &Request, _: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        if flags.acc_mode() != OpenAccMode::O_RDONLY {
            return reply.error(Errno::EROFS);
        }
        reply.opened(
            FileHandle(0),
            FopenFlags::FOPEN_KEEP_CACHE | FopenFlags::FOPEN_NOFLUSH,
        );
    }

    fn read(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        self.data(ino, offset, size, reply);
    }

    fn readlink(&self, _: &Request, ino: INodeNo, reply: ReplyData) {
        self.data(ino, 0, 4096, reply);
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let dir = OpenDir {
            cursor: Directory::new(self.volume, ino.0),
            dots: None,
        };
        self.dirs
            .lock()
            .unwrap()
            .insert(id, Arc::new(Mutex::new(dir)));
        reply.opened(
            FileHandle(id),
            FopenFlags::FOPEN_CACHE_DIR | FopenFlags::FOPEN_KEEP_CACHE,
        );
    }

    fn readdir(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectory,
    ) {
        self.directory(ino, fh, offset, Page::Plain(reply));
    }

    fn readdirplus(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectoryPlus,
    ) {
        self.directory(ino, fh, offset, Page::Plus(reply));
    }

    fn releasedir(&self, _: &Request, _: INodeNo, fh: FileHandle, _: OpenFlags, reply: ReplyEmpty) {
        self.dirs.lock().unwrap().remove(&fh.0);
        reply.ok();
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_requires_plus_and_writeback_is_never_requested() {
        let plus = InitFlags::FUSE_DO_READDIRPLUS;
        let auto = InitFlags::FUSE_READDIRPLUS_AUTO;
        assert!(directory_flags(auto).is_empty());
        assert_eq!(directory_flags(plus), plus);
        assert_eq!(directory_flags(InitFlags::all()), plus | auto);
    }
}
