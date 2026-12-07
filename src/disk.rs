//! Positional file I/O across the files of a torrent, plus the parallel checker.
use crate::metainfo::{FileEntry, Info};
use crate::util::{sha1_of, Bitfield};
use parking_lot::Mutex;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

const MAX_OPEN: usize = 96;

#[cfg(unix)]
fn read_at(f: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, offset)
}

#[cfg(unix)]
fn write_at(f: &File, data: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, data, offset)
}

// Windows positional I/O may transfer less than asked, so loop. The offset travels with each
// call, which keeps concurrent use of one handle safe.
#[cfg(windows)]
fn read_at(f: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match f.seek_read(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn write_at(f: &File, mut data: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        match f.seek_write(data, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                data = &data[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub struct Storage {
    pub base: PathBuf,
    files: Vec<FileEntry>,
    handles: Vec<Mutex<Option<Arc<File>>>>,
    open: AtomicUsize,
}

impl Storage {
    pub fn new(base: PathBuf, info: &Info) -> Self {
        Self {
            base,
            files: info.files.clone(),
            handles: info.files.iter().map(|_| Mutex::new(None)).collect(),
            open: AtomicUsize::new(0),
        }
    }

    pub fn path(&self, i: usize) -> PathBuf {
        self.base.join(&self.files[i].path)
    }

    fn file(&self, i: usize, create: bool) -> io::Result<Arc<File>> {
        let mut g = self.handles[i].lock();
        if let Some(f) = &*g {
            return Ok(f.clone());
        }
        let path = self.path(i);
        let f = if create {
            if let Some(p) = path.parent() {
                std::fs::create_dir_all(p)?;
            }
            let f = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)?;
            let len = f.metadata()?.len();
            if len == 0 {
                crate::os::mark_sparse(&f);
            }
            if len < self.files[i].length {
                f.set_len(self.files[i].length)?; // sparse pre-size
            }
            f
        } else {
            OpenOptions::new().read(true).write(true).open(&path).or_else(|_| File::open(&path))?
        };
        let f = Arc::new(f);
        *g = Some(f.clone());
        drop(g);
        if self.open.fetch_add(1, Ordering::Relaxed) >= MAX_OPEN {
            self.close_all_except(i);
        }
        Ok(f)
    }

    fn close_all_except(&self, keep: usize) {
        for (i, h) in self.handles.iter().enumerate() {
            if i != keep {
                *h.lock() = None;
            }
        }
        self.open.store(1, Ordering::Relaxed);
    }

    pub fn close_all(&self) {
        for h in &self.handles {
            *h.lock() = None;
        }
        self.open.store(0, Ordering::Relaxed);
    }

    fn first_file(&self, offset: u64) -> usize {
        self.files.partition_point(|f| f.offset + f.length <= offset)
    }

    pub fn write(&self, mut offset: u64, mut data: &[u8]) -> io::Result<()> {
        let mut i = self.first_file(offset);
        while !data.is_empty() {
            let f = self.files.get(i).ok_or(io::ErrorKind::UnexpectedEof)?;
            let within = offset - f.offset;
            let n = ((f.length - within) as usize).min(data.len());
            if n > 0 {
                write_at(&*self.file(i, true)?, &data[..n], within)?;
            }
            data = &data[n..];
            offset += n as u64;
            i += 1;
        }
        Ok(())
    }

    pub fn read(&self, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
        let mut i = self.first_file(offset);
        while !buf.is_empty() {
            let f = self.files.get(i).ok_or(io::ErrorKind::UnexpectedEof)?;
            let within = offset - f.offset;
            let n = ((f.length - within) as usize).min(buf.len());
            if n > 0 {
                read_at(&*self.file(i, false)?, &mut buf[..n], within)?;
            }
            let rest = buf;
            buf = &mut rest[n..];
            offset += n as u64;
            i += 1;
        }
        Ok(())
    }

    pub fn any_exists(&self) -> bool {
        (0..self.files.len()).any(|i| self.files[i].length > 0 && self.path(i).is_file())
    }

    /// Create zero-length files (they never receive a write).
    pub fn create_empty_files(&self) {
        for (i, f) in self.files.iter().enumerate() {
            if f.length == 0 {
                let p = self.path(i);
                if let Some(d) = p.parent() {
                    let _ = std::fs::create_dir_all(d);
                }
                let _ = OpenOptions::new().write(true).create(true).truncate(false).open(p);
            }
        }
    }

    pub fn sync(&self) {
        for h in &self.handles {
            let f = h.lock().clone();
            if let Some(f) = f {
                let _ = f.sync_data();
            }
        }
    }

    /// Delete the torrent's files and any directories left empty.
    pub fn delete_files(&self) {
        self.close_all();
        let mut dirs = std::collections::BTreeSet::new();
        for i in 0..self.files.len() {
            let p = self.path(i);
            let _ = std::fs::remove_file(&p);
            let mut d = p.parent().map(|d| d.to_path_buf());
            while let Some(dir) = d {
                if dir == self.base || !dir.starts_with(&self.base) {
                    break;
                }
                dirs.insert(dir.clone());
                d = dir.parent().map(|d| d.to_path_buf());
            }
        }
        // Deepest first.
        for d in dirs.iter().rev() {
            for junk in [".DS_Store", "Thumbs.db", "desktop.ini"] {
                let _ = std::fs::remove_file(d.join(junk));
            }
            let _ = std::fs::remove_dir(d);
        }
    }
}

pub struct CheckJob {
    pub cancel: AtomicBool,
    pub done: AtomicUsize,
}

/// Hash every piece on all cores. Blocking; run on the blocking pool.
pub fn check_all(storage: &Storage, info: &Info, job: &CheckJob) -> Bitfield {
    let n = info.num_pieces();
    let next = AtomicUsize::new(0);
    let result = Mutex::new(Bitfield::new(n));
    // Files that do not exist at all let us skip whole ranges cheaply.
    let present: Vec<bool> = (0..info.files.len()).map(|i| storage.path(i).is_file()).collect();
    let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(16);
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                let mut buf = vec![0u8; info.piece_length as usize];
                let mut good = Vec::new();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= n || job.cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let len = info.piece_size(i) as usize;
                    let off = i as u64 * info.piece_length;
                    let first = info.files.partition_point(|f| f.offset + f.length <= off);
                    let mut all_present = true;
                    let mut k = first;
                    while k < info.files.len() && info.files[k].offset < off + len as u64 {
                        if info.files[k].length > 0 && !present[k] {
                            all_present = false;
                            break;
                        }
                        k += 1;
                    }
                    if all_present && storage.read(off, &mut buf[..len]).is_ok() && sha1_of(&buf[..len]) == info.piece_hash(i) {
                        good.push(i);
                    }
                    job.done.fetch_add(1, Ordering::Relaxed);
                }
                let mut r = result.lock();
                for i in good {
                    r.set(i);
                }
            });
        }
    });
    result.into_inner()
}
