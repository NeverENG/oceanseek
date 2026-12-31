//! Linux adapter. File data stays in the kernel page cache. Changes commit
//! synchronously and invalidate speculative metadata before replying.
mod namespace;
mod write;
use crate::{
    directory::{Attributes, DIRECTORY, Directory, REGULAR, SYMLINK},
    read::{Node, Siblings},
    volume::Volume,
};
use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, OpenAccMode, OpenFlags, RenameFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyWrite, Request, TimeOrNow, WriteFlags,
};
use mysql_async::{Conn, Pool, prelude::Queryable};
use namespace::{Change, References};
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
use write::Edit;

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
    epoch: u64,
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

/// One small window per mount for Git-style ordered lstat walks.
/// Transfer each hit to the kernel dentry cache, then forget it here.
#[derive(Default)]
struct LookupWindow {
    epoch: u64,
    parent: u64,
    previous: Vec<u8>,
    siblings: Siblings,
}

pub struct OceanFs {
    epoch: AtomicU64,
    next_inode: AtomicU64,
    refs: Mutex<HashMap<u64, References>>,
    read_only: bool,
    native_append: bool,
    volume: Volume,
    pool: Pool,
    runtime: Handle,
    owner: Owner,
    lookups: Mutex<LookupWindow>,
    next_handle: AtomicU64,
    dirs: Mutex<HashMap<u64, Arc<Mutex<OpenDir>>>>,
}

impl OceanFs {
    pub async fn new(volume: Volume, pool: Pool, read_only: bool) -> anyhow::Result<Self> {
        use anyhow::Context;
        let (next_inode, native_append) = if read_only {
            (0, false)
        } else {
            let mut db = pool.get_conn().await?;
            let (last, version): (u64, String) = db
                .query_first(format!(
                    "SELECT MAX(id), VERSION() FROM {}.files",
                    volume.database()
                ))
                .await?
                .context("volume has no root")?;
            // MariaDB is used for local FUSE tests. Never retry an ambiguous
            // OceanSeek append through a different write path.
            (
                last.checked_add(1).context("inode space exhausted")?,
                !version.contains("MariaDB"),
            )
        };
        Ok(Self {
            read_only,
            native_append,
            next_inode: AtomicU64::new(next_inode),
            refs: Mutex::default(),
            epoch: AtomicU64::new(0),
            volume,
            pool,
            runtime: Handle::current(),
            owner: Owner {
                uid: geteuid().as_raw(),
                gid: getegid().as_raw(),
            },
            lookups: Mutex::default(),
            next_handle: AtomicU64::new(1),
            dirs: Mutex::default(),
        })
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
        let epoch = self.epoch.load(Ordering::Acquire);
        let prefetch = {
            let mut window = self.lookups.lock().unwrap();
            if window.epoch == epoch && window.parent == parent {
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
            epoch,
            parent,
            previous: name.to_vec(),
            siblings,
        };
        Ok(node)
    }

    fn new_entry(
        &self,
        parent: INodeNo,
        name: &OsStr,
        mode: u16,
        target: Option<&[u8]>,
        reply: ReplyEntry,
    ) {
        match self.insert((parent.0, name.as_bytes()), mode, target) {
            Ok(node) => reply.entry(&TTL, &self.owner.attr(node.id, &node.attr), GENERATION),
            Err(e) => reply.error(e),
        }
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
        let epoch = self.epoch.load(Ordering::Acquire);
        if dir.epoch != epoch {
            dir.cursor = Directory::new(self.volume, ino.0);
            dir.dots = None;
            dir.epoch = epoch;
        }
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

fn finish(reply: ReplyEmpty, result: Result<(), Errno>) {
    match result {
        Ok(()) => reply.ok(),
        Err(error) => reply.error(error),
    }
}

impl Filesystem for OceanFs {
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

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        if self.read_only && flags.acc_mode() != OpenAccMode::O_RDONLY {
            return reply.error(Errno::EROFS);
        }
        self.opened(ino.0);
        // A read-only close has no dirty pages or errors to report. Avoid
        // FUSE_FLUSH invalidating otherwise hot inode attributes.
        let mut cache = FopenFlags::FOPEN_KEEP_CACHE;
        if flags.acc_mode() == OpenAccMode::O_RDONLY {
            cache |= FopenFlags::FOPEN_NOFLUSH;
        }
        reply.opened(FileHandle(ino.0), cache);
    }

    fn create(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        _: i32,
        reply: ReplyCreate,
    ) {
        match self.insert(
            (parent.0, name.as_bytes()),
            0o100000 | mode as u16 & 0o7777,
            None,
        ) {
            Ok(node) => {
                self.opened(node.id);
                reply.created(
                    &TTL,
                    &self.owner.attr(node.id, &node.attr),
                    GENERATION,
                    FileHandle(node.id),
                    FopenFlags::FOPEN_KEEP_CACHE,
                );
            }
            Err(e) => reply.error(e),
        }
    }

    fn mkdir(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        reply: ReplyEntry,
    ) {
        self.new_entry(parent, name, 0o040000 | mode as u16 & 0o7777, None, reply);
    }

    fn mknod(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        _: u32,
        reply: ReplyEntry,
    ) {
        if mode & 0o170000 != 0o100000 {
            return reply.error(Errno::ENOTSUP);
        }
        self.new_entry(parent, name, mode as u16, None, reply);
    }

    fn symlink(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &std::path::Path,
        reply: ReplyEntry,
    ) {
        self.new_entry(
            parent,
            name,
            0o120777,
            Some(target.as_os_str().as_bytes()),
            reply,
        );
    }

    fn unlink(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        finish(
            reply,
            self.change_name(
                (parent.0, name.as_bytes()),
                Change::Remove { directory: false },
            ),
        );
    }

    fn rmdir(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        finish(
            reply,
            self.change_name(
                (parent.0, name.as_bytes()),
                Change::Remove { directory: true },
            ),
        );
    }

    fn rename(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        if !(flags - RenameFlags::RENAME_NOREPLACE).is_empty() {
            return reply.error(Errno::ENOTSUP);
        }
        let change = Change::Move {
            target: (newparent.0, newname.as_bytes()),
            exclusive: flags.contains(RenameFlags::RENAME_NOREPLACE),
        };
        finish(reply, self.change_name((parent.0, name.as_bytes()), change));
    }

    fn setattr(
        &self,
        _: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _: Option<SystemTime>,
        _: Option<FileHandle>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        if uid.is_some_and(|v| v != self.owner.uid) || gid.is_some_and(|v| v != self.owner.gid) {
            return reply.error(Errno::EPERM);
        }
        match self.edit(ino.0, Edit::Set { size, mode, mtime }) {
            Ok(node) => reply.attr(&TTL, &self.owner.attr(node.id, &node.attr)),
            Err(e) => reply.error(e),
        }
    }

    fn write(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        data: &[u8],
        _: WriteFlags,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        // In write-through mode Linux resolves O_APPEND under the inode lock.
        // Honor the kernel offset so the page cache and the LOB agree.
        if data.is_empty() {
            return reply.written(0);
        }
        match self.edit(ino.0, Edit::Write { offset, data }) {
            Ok(_) => reply.written(data.len() as u32),
            Err(e) => reply.error(e),
        }
    }

    // No userspace dirty buffers. Successful WRITE replies already imply COMMIT.
    fn flush(&self, _: &Request, _: INodeNo, _: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        reply.ok();
    }
    fn fsync(&self, _: &Request, _: INodeNo, _: FileHandle, _: bool, reply: ReplyEmpty) {
        reply.ok();
    }
    fn fsyncdir(&self, _: &Request, _: INodeNo, _: FileHandle, _: bool, reply: ReplyEmpty) {
        reply.ok();
    }

    fn release(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        _: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        finish(reply, self.closed(ino.0));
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
        let id = self.next_handle.fetch_add(1, Ordering::Relaxed);
        self.opened(ino.0);
        let dir = OpenDir {
            epoch: self.epoch.load(Ordering::Acquire),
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

    fn releasedir(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.dirs.lock().unwrap().remove(&fh.0);
        finish(reply, self.closed(ino.0));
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
