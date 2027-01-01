//! One anonymous scratch file, allocated lazily. All access runs on the owner
//! thread. First-fit allocation, with adjacent free ranges coalesced on release.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

#[derive(Default)]
pub(super) struct Store {
    file: Option<File>,
    end: u64,
    holes: BTreeMap<u64, u64>,
    pub(super) written_bytes: u64,
    pub(super) reads: u64,
    pub(super) read_bytes: u64,
}

impl Store {
    pub(super) fn write(&mut self, bytes: &[u8]) -> io::Result<u64> {
        let n = bytes.len() as u64;
        let off = if let Some((&off, &len)) = self.holes.iter().find(|(_, l)| **l >= n) {
            self.holes.remove(&off);
            if len > n {
                self.holes.insert(off + n, len - n);
            }
            off
        } else {
            let off = self.end;
            self.end = off.checked_add(n).unwrap();
            off
        };
        if self.file.is_none() {
            self.file = Some(tempfile::tempfile()?);
        }
        let file = self.file.as_mut().unwrap();
        file.seek(SeekFrom::Start(off))?;
        file.write_all(bytes)?;
        self.written_bytes += n;
        Ok(off)
    }

    pub(super) fn read(&mut self, off: u64, n: usize) -> io::Result<Vec<u8>> {
        let file = self.file.as_mut().unwrap();
        file.seek(SeekFrom::Start(off))?;
        let mut buf = vec![0; n];
        file.read_exact(&mut buf)?;
        self.reads += 1;
        self.read_bytes += n as u64;
        Ok(buf)
    }

    pub(super) fn free(&mut self, mut off: u64, n: usize) {
        let mut end = off + n as u64;
        if let Some(len) = self.holes.remove(&end) {
            end += len;
        }
        if let Some((&p, &len)) = self.holes.range(..off).next_back() {
            assert!(p + len <= off);
            if p + len == off {
                self.holes.remove(&p);
                off = p;
            }
        }
        if end == self.end {
            self.end = off;
            if off == 0 {
                self.file = None;
            }
        } else {
            assert!(self.holes.insert(off, end - off).is_none());
        }
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if self.written_bytes != 0 && std::env::var_os("DDIR_PAGER_STATS").is_some() {
            eprintln!(
                "DDIR pager: {} bytes written, {} bytes in {} reads",
                self.written_bytes, self.read_bytes, self.reads
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuse_holes_and_close_on_last_release() -> io::Result<()> {
        let mut store = Store::default();
        let a = store.write(&[1; 10])?;
        let b = store.write(&[2; 20])?;
        let c = store.write(&[3; 30])?;
        store.free(a, 10);
        store.free(b, 20);
        assert_eq!(store.write(&[4; 25])?, a);
        assert_eq!(store.read(c, 30)?, [3; 30]);
        store.free(c, 30);
        assert_eq!(store.end, 25);
        assert_eq!(store.read(a, 25)?, [4; 25]);
        store.free(a, 25);
        assert!(store.file.is_none() && store.holes.is_empty());
        assert_eq!(store.write(&[5])?, 0);
        assert_eq!(store.read(0, 2).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        Ok(())
    }
}
