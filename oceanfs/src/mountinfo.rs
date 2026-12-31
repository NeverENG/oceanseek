use crate::volume::Volume;
use anyhow::{Context, Result};
use std::{ffi::OsStr, fs, os::unix::ffi::OsStrExt, path::PathBuf};
pub const PREFIX: &str = "oceanfs-";
// mountinfo escapes whitespace and backslash even in non-UTF-8 paths.
fn decode(raw: &[u8]) -> PathBuf {
    let mut path = Vec::with_capacity(raw.len());
    let mut bytes = raw;
    while !bytes.is_empty() {
        if let [
            b'\\',
            a @ b'0'..=b'3',
            b @ b'0'..=b'7',
            c @ b'0'..=b'7',
            rest @ ..,
        ] = bytes
        {
            path.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
            bytes = rest;
        } else {
            path.push(bytes[0]);
            bytes = &bytes[1..];
        }
    }
    OsStr::from_bytes(&path).into()
}

fn parse(line: &[u8]) -> Option<(PathBuf, Option<Volume>)> {
    let mut fields = line.split(|b| *b == b' ');
    let path = decode(fields.nth(4)?);
    fields.find(|field| *field == b"-")?;
    let kind = fields.next()?;
    let source = fields.next()?;
    let volume = match source.strip_prefix(PREFIX.as_bytes()) {
        Some(id) if matches!(kind, b"fuse" | b"fuse.oceanfs") && id.starts_with(b"ofs_v_") => {
            Some(std::str::from_utf8(id).ok()?.parse().ok()?)
        }
        _ => None,
    };
    Some((path, volume))
}

pub fn mounts() -> Result<Vec<(PathBuf, Option<Volume>)>> {
    fs::read("/proc/self/mountinfo")?
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| parse(line).context("invalid Linux mount record"))
        .collect()
}

pub fn active() -> Result<std::collections::HashMap<Volume, PathBuf>> {
    Ok(mounts()?
        .into_iter()
        .filter_map(|(path, volume)| Some((volume?, path)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn match_only_oceanfs_and_decode_mountpoint() {
        assert!(parse(b"1 2 0:1 / /mnt ro - fuse oceanfs-ofs_v_bad ro").is_none());
        let line = br"9 1 0:1 / /a\040b\134c ro shared:1 - fuse.oceanfs oceanfs-ofs_v_01010101010101010101010101010101 ro";
        assert_eq!(
            parse(line),
            Some((PathBuf::from(r"/a b\c"), Some(Volume([1; 16]))))
        );
        assert_eq!(
            parse(b"1 2 0:1 / /mnt ro - fuse.sshfs host ro").unwrap().1,
            None
        );
    }
}
