//! Linux adapter. File data stays in the kernel page cache. Changes commit
//! synchronously and invalidate speculative reads before replying.
mod scan;
use crate::session::{self, Change, Edit, Mtime, VolumeSession};
use crate::{
    directory::{Attributes, DIRECTORY, Directory, REGULAR, SYMLINK},
    read::{Node, SMALL_FILE, Siblings},
};
use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, OpenAccMode, OpenFlags, RenameFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyWrite, Request, TimeOrNow, WriteFlags,
};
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
impl From<session::Failure> for Errno {
    fn from(error: session::Failure) -> Self {
        Self::from_i32(error.0 as i32)
    }
}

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

/// Parallel walkers open a directory, probe hidden names, then enumerate it.
/// Only the newest handle needs to advertise its unread cursor to LOOKUP.
#[derive(Default)]
struct Directories {
    handles: HashMap<u64, Arc<Mutex<OpenDir>>>,
    pending: HashMap<u64, u64>,
}

impl Directories {
    fn pending(&self, ino: u64) -> Option<Arc<Mutex<OpenDir>>> {
        self.handles.get(self.pending.get(&ino)?).cloned()
    }

    fn unpublish(&mut self, ino: u64, fh: u64) {
        if self.pending.get(&ino) == Some(&fh) {
            self.pending.remove(&ino);
        }
    }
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

/// A directory has one parent. READDIRPLUS already fetched both nodes
/// needed for its first two records. Hand them to the next open once.
#[derive(Default)]
struct DirectoryHints {
    epoch: u64,
    pairs: HashMap<u64, [Node; 2]>,
}

impl DirectoryHints {
    const LIMIT: usize = 512;

    fn remember(&mut self, epoch: u64, child: Node, parent: Node) {
        if epoch < self.epoch {
            return;
        }
        if epoch != self.epoch || self.pairs.len() == Self::LIMIT {
            self.pairs.clear();
            self.epoch = epoch;
        }
        self.pairs.insert(child.id, [child, parent]);
    }

    fn take(&mut self, epoch: u64, id: u64) -> Option<[Node; 2]> {
        if self.epoch != epoch {
            return None;
        }
        self.pairs.remove(&id)
    }
}

pub struct OceanFs {
    session: VolumeSession,
    owner: Owner,
    lookups: Mutex<LookupWindow>,
    hints: Mutex<DirectoryHints>,
    scan: scan::Scan,
    next_handle: AtomicU64,
    dirs: Mutex<Directories>,
}

impl OceanFs {
    pub fn new(session: VolumeSession) -> Self {
        Self {
            session,
            owner: Owner {
                uid: geteuid().as_raw(),
                gid: getegid().as_raw(),
            },
            lookups: Mutex::default(),
            hints: Mutex::default(),
            scan: scan::Scan::default(),
            next_handle: AtomicU64::new(1),
            dirs: Mutex::default(),
        }
    }

    fn lookup_preview(&self, epoch: u64, parent: u64, name: &[u8]) -> Result<Option<Node>, Errno> {
        let Some(handle) = self.dirs.lock().unwrap().pending(parent) else {
            return Ok(None);
        };
        // A concurrent reader already owns this cursor. Use a normal probe
        // instead of waiting for its SQL or disturbing its resume position.
        let Ok(mut dir) = handle.try_lock() else {
            return Ok(None);
        };
        if dir.epoch != epoch {
            return Ok(None);
        }
        if dir.cursor.is_fresh() {
            self.session.preview(&mut dir.cursor)?;
        }
        let Some(rows) = dir.cursor.covering_prefix(name) else {
            return Ok(None);
        };
        let row = rows
            .iter()
            .find(|row| row.name == name)
            .ok_or(Errno::ENOENT)?;
        Ok(Some(Node {
            id: row.file_id,
            attr: row.attributes.ok_or(Errno::EIO)?,
        }))
    }

    fn resolve(&self, parent: u64, name: &[u8]) -> Result<Node, Errno> {
        let epoch = self.session.epoch();
        if self.scan.missing(epoch, parent, name) {
            return Err(Errno::ENOENT);
        }
        let hidden = name.starts_with(b".");
        if hidden && let Some(node) = self.lookup_preview(epoch, parent, name)? {
            return Ok(node);
        }
        // Index-driven walks can probe a hidden attributes file between
        // stat and read. The ordered range then includes the pending files.
        let prefetch = {
            let mut window = self.lookups.lock().unwrap();
            if window.epoch == epoch && window.parent == parent {
                if let Some(hit) = window.siblings.remove(name) {
                    return Ok(hit);
                }
                window.previous.as_slice() < name || (hidden && !window.previous.starts_with(b"."))
            } else {
                false
            }
        };
        let mut siblings = self.session.probe(parent, name, prefetch)?;
        // An increasing pair of random stats is not a content scan.
        if hidden && prefetch {
            self.scan.siblings(epoch, &siblings);
        }
        let node = siblings.remove(name);
        if node.is_none() {
            if let Some((next, _)) = siblings.first_key_value() {
                self.scan.gap(epoch, parent, name, next);
            }
            if !prefetch || siblings.is_empty() {
                return Err(Errno::ENOENT);
            }
        }
        *self.lookups.lock().unwrap() = LookupWindow {
            epoch,
            parent,
            previous: name.to_vec(),
            siblings,
        };
        node.ok_or(Errno::ENOENT)
    }

    fn new_entry(
        &self,
        parent: INodeNo,
        name: &OsStr,
        mode: u16,
        target: Option<&[u8]>,
        reply: ReplyEntry,
    ) {
        match self
            .session
            .insert((parent.0, name.as_bytes()), mode, target)
        {
            Ok(node) => reply.entry(&TTL, &self.owner.attr(node.id, &node.attr), GENERATION),
            Err(e) => reply.error(e.into()),
        }
    }

    fn data(&self, ino: INodeNo, offset: u64, size: u32, reply: ReplyData) {
        match self.session.read(ino.0, offset, size) {
            Ok(bytes) => reply.data(&bytes),
            Err(e) => reply.error(e.into()),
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
        let handle = {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.unpublish(ino.0, fh.0);
            dirs.handles.get(&fh.0).cloned().ok_or(Errno::EBADF)?
        };
        let mut dir = handle.lock().map_err(|_| Errno::EIO)?;
        let epoch = self.session.epoch();
        if dir.epoch != epoch {
            dir.cursor = self.session.directory(ino.0);
            dir.dots = None;
            dir.epoch = epoch;
        }
        if offset < 2 {
            if dir.dots.is_none() {
                dir.dots = Some(self.session.dots(ino.0)?);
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
        let parent = dir.dots.map(|dots| dots[0]);
        let cursor = &mut dir.cursor;
        let rows = match cursor.cached(offset - 2, plus) {
            Some(rows) => rows,
            None => self.session.page(cursor, offset - 2, plus)?,
        };
        let start = offset;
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
            if row.kind == DIRECTORY
                && let (Some(parent), Some(attr)) = (parent, row.attributes)
            {
                let child = Node {
                    id: row.file_id,
                    attr,
                };
                self.hints.lock().unwrap().remember(epoch, child, parent);
            }
            offset += 1;
        }
        if offset > start {
            self.scan
                .observe(epoch, ino.0, start - 2, &rows[..(offset - start) as usize]);
        }
        Ok(())
    }
}

fn finish(reply: ReplyEmpty, result: session::Result<()>) {
    match result {
        Ok(()) => reply.ok(),
        Err(error) => reply.error(error.into()),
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
        match self.session.stat(ino.0) {
            Ok(node) => reply.attr(&TTL, &self.owner.attr(node.id, &node.attr)),
            Err(e) => reply.error(e.into()),
        }
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        if self.session.read_only() && flags.acc_mode() != OpenAccMode::O_RDONLY {
            return reply.error(Errno::EROFS);
        }
        self.session.opened(ino.0);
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
        match self.session.insert(
            (parent.0, name.as_bytes()),
            0o100000 | mode as u16 & 0o7777,
            None,
        ) {
            Ok(node) => {
                self.session.opened(node.id);
                reply.created(
                    &TTL,
                    &self.owner.attr(node.id, &node.attr),
                    GENERATION,
                    FileHandle(node.id),
                    FopenFlags::FOPEN_KEEP_CACHE,
                );
            }
            Err(e) => reply.error(e.into()),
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
            self.session.change_name(
                (parent.0, name.as_bytes()),
                Change::Remove { directory: false },
            ),
        );
    }

    fn rmdir(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        finish(
            reply,
            self.session.change_name(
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
        finish(
            reply,
            self.session
                .change_name((parent.0, name.as_bytes()), change),
        );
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
        let mtime = mtime.map(|value| match value {
            TimeOrNow::Now => Mtime::Now,
            TimeOrNow::SpecificTime(t) => Mtime::SpecificTime(t),
        });
        match self.session.edit(ino.0, Edit::Set { size, mode, mtime }) {
            Ok(node) => reply.attr(&TTL, &self.owner.attr(node.id, &node.attr)),
            Err(e) => reply.error(e.into()),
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
        match self.session.edit(ino.0, Edit::Write { offset, data }) {
            Ok(_) => reply.written(data.len() as u32),
            Err(e) => reply.error(e.into()),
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
        finish(reply, self.session.closed(ino.0));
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
        if offset == 0
            && size >= SMALL_FILE
            && let Some(bytes) = self.scan.read(self.session.epoch(), ino.0, |ids| {
                self.session.read_small(ids).ok()
            })
        {
            return reply.data(&bytes);
        }
        self.data(ino, offset, size, reply);
    }

    fn readlink(&self, _: &Request, ino: INodeNo, reply: ReplyData) {
        self.data(ino, 0, 4096, reply);
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        let id = self.next_handle.fetch_add(1, Ordering::Relaxed);
        self.session.opened(ino.0);
        let epoch = self.session.epoch();
        let dir = OpenDir {
            epoch,
            cursor: self.session.directory(ino.0),
            dots: self.hints.lock().unwrap().take(epoch, ino.0),
        };
        {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.handles.insert(id, Arc::new(Mutex::new(dir)));
            dirs.pending.insert(ino.0, id);
        }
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
        {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.unpublish(ino.0, fh.0);
            dirs.handles.remove(&fh.0);
        }
        finish(reply, self.session.closed(ino.0));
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

    #[test]
    fn directory_hints_are_single_use_and_cannot_cross_a_rename() {
        let node = |id| Node::from((id, 0o40755, 0, 0, 0));
        let mut hints = DirectoryHints::default();
        hints.remember(0, node(3), node(1));
        assert!(hints.take(1, 3).is_none());
        hints.remember(1, node(3), node(2));
        // A delayed reply from the old parent must not overwrite the new one.
        hints.remember(0, node(3), node(1));
        assert_eq!(hints.take(1, 3).unwrap().map(|n| n.id), [3, 2]);
        assert!(hints.take(1, 3).is_none());
    }
}
