//! Single-instance support for Windows.
//!
//! macOS hands opened files and links to the running app through Launch Services. Windows
//! simply starts another process with the path on its command line, so that second process
//! passes its arguments to the first one over the local API and exits.
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn info_path(data_dir: &Path) -> PathBuf {
    data_dir.join("instance.json")
}

/// True if this process is the first one for `data_dir` and should run the app.
pub fn acquire(data_dir: &Path) -> bool {
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_ALREADY_EXISTS};
    use windows_sys::Win32::System::Threading::CreateMutexW;
    let id = crate::util::hex(&crate::util::sha1_of(data_dir.to_string_lossy().to_lowercase().as_bytes()));
    let name = crate::os::wide(&format!("Local\\bitcruncher-{id}"));
    // The handle is deliberately never closed: the mutex lives exactly as long as the process.
    let handle = unsafe { CreateMutexW(std::ptr::null(), 0, name.as_ptr()) };
    let first = !handle.is_null() && unsafe { GetLastError() } != ERROR_ALREADY_EXISTS;
    if first {
        let _ = std::fs::remove_file(info_path(data_dir)); // left over from a crash
    }
    first
}

/// Tell later launches where the running instance listens.
pub fn publish(data_dir: &Path, port: u16, token: &str) {
    let _ = std::fs::write(info_path(data_dir), serde_json::json!({ "port": port, "token": token }).to_string());
}

pub fn unpublish(data_dir: &Path) {
    let _ = std::fs::remove_file(info_path(data_dir));
}

/// Hand `args` to the running instance, which also brings its window to the front.
/// Waits a while for an instance that is still starting up.
pub fn forward(data_dir: &Path, args: &[String]) -> bool {
    let body = serde_json::json!({ "args": args }).to_string();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if try_forward(data_dir, &body).is_some() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn try_forward(data_dir: &Path, body: &str) -> Option<()> {
    let info: serde_json::Value = serde_json::from_slice(&std::fs::read(info_path(data_dir)).ok()?).ok()?;
    let port = u16::try_from(info.get("port")?.as_u64()?).ok()?;
    let token = info.get("token")?.as_str()?;
    let mut s = TcpStream::connect_timeout(&([127, 0, 0, 1], port).into(), Duration::from_secs(2)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(30))).ok()?;
    let req = format!(
        "POST /api/open HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nx-bc-token: {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut head = [0u8; 12];
    s.read_exact(&mut head).ok()?;
    (&head[9..12] == b"200").then_some(())
}
