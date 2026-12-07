//! Small operating-system services, with a macOS and a Windows implementation of each.
use std::net::Ipv4Addr;
use std::path::Path;

/// Identifies the app to the OS (bundle identifier on macOS, AppUserModelID on Windows).
pub const APP_ID: &str = "app.bitcruncher";

#[cfg(windows)]
pub fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

/// Release builds on Windows are GUI-subsystem programs; borrow the parent's console so that
/// `--headless`, `--help` and log output still show up when started from a terminal.
/// Call before anything is printed.
pub fn attach_console() {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::Console::{AttachConsole, ATTACH_PARENT_PROCESS};
        AttachConsole(ATTACH_PARENT_PROCESS);
    }
}

/// One-time setup for the instance that is going to run the app.
pub fn init(_data_dir: &Path) {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::UI::Shell::SetCurrentProcessExplicitAppUserModelID;
        SetCurrentProcessExplicitAppUserModelID(wide(APP_ID).as_ptr());
        // Toast notifications from an unpackaged app need its AppUserModelID registered.
        let icon = _data_dir.join("icon.png");
        if !icon.exists() {
            let _ = std::fs::create_dir_all(_data_dir);
            let _ = std::fs::write(&icon, include_bytes!("../assets/icon.png"));
        }
        let hkcu = winreg::RegKey::predef(winreg::enums::HKEY_CURRENT_USER);
        if let Ok((key, _)) = hkcu.create_subkey(format!("Software\\Classes\\AppUserModelId\\{APP_ID}")) {
            let _ = key.set_value("DisplayName", &"bitcruncher");
            let _ = key.set_value("IconUri", &icon.to_string_lossy().into_owned());
        }
    }
}

/// Show a desktop notification. Never blocks.
pub fn notify(title: &str, body: &str) {
    #[cfg(target_os = "macos")]
    {
        let esc = |s: &str| s.replace('\\', "\\\\").replace('"', "\\\"");
        let script = format!("display notification \"{}\" with title \"bitcruncher\" subtitle \"{}\"", esc(body), esc(title));
        std::thread::spawn(move || {
            let _ = std::process::Command::new("osascript").arg("-e").arg(script).status();
        });
    }
    #[cfg(windows)]
    {
        let (title, body) = (title.to_string(), body.to_string());
        std::thread::spawn(move || {
            let _ = tauri_winrt_notification::Toast::new(APP_ID).title(&title).text1(&body).show();
        });
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = (title, body);
    }
}

/// Open a file or folder with its default app, or select it in Finder / File Explorer.
pub fn open_path(path: &Path, reveal: bool) {
    #[cfg(target_os = "macos")]
    let cmd = {
        let mut c = std::process::Command::new("/usr/bin/open");
        if reveal {
            c.arg("-R");
        }
        c.arg(path);
        c
    };
    #[cfg(windows)]
    let cmd = {
        use std::os::windows::process::CommandExt;
        let mut c = std::process::Command::new("explorer.exe");
        if reveal {
            // Explorer parses this argument itself and wants the quotes after the comma.
            c.raw_arg(format!("/select,\"{}\"", path.display()));
        } else {
            c.arg(path);
        }
        c
    };
    #[cfg(not(any(target_os = "macos", windows)))]
    let cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(if reveal { path.parent().unwrap_or(path) } else { path });
        c
    };
    let mut cmd = cmd;
    let _ = cmd.spawn().map(|mut c| std::thread::spawn(move || c.wait()));
}

/// The IPv4 default gateway, for NAT-PMP.
pub fn default_gateway() -> Option<Ipv4Addr> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::NetworkManagement::IpHelper::{GetBestRoute, MIB_IPFORWARDROW};
        let mut row: MIB_IPFORWARDROW = unsafe { std::mem::zeroed() };
        // Addresses are in network byte order, i.e. the in-memory byte sequence.
        let dest = u32::from_ne_bytes([1, 1, 1, 1]);
        if unsafe { GetBestRoute(dest, 0, &mut row) } != 0 {
            return None;
        }
        let gw = Ipv4Addr::from(row.dwForwardNextHop.to_ne_bytes());
        (!gw.is_unspecified()).then_some(gw)
    }
    #[cfg(target_os = "macos")]
    {
        let out = std::process::Command::new("/sbin/route").args(["-n", "get", "default"]).output().ok()?;
        String::from_utf8_lossy(&out.stdout).lines().find_map(|l| l.trim().strip_prefix("gateway:").and_then(|g| g.trim().parse().ok()))
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let out = std::process::Command::new("ip").args(["-4", "route", "show", "default"]).output().ok()?;
        String::from_utf8_lossy(&out.stdout).split_whitespace().skip_while(|w| *w != "via").nth(1)?.parse().ok()
    }
}

/// Keeps the computer from going to sleep while `set(true)` is in effect.
/// Windows ties the request to the calling thread, so always call `set` from the same one.
#[derive(Default)]
pub struct Awake {
    #[cfg(not(windows))]
    child: Option<std::process::Child>,
    #[cfg(windows)]
    on: bool,
}

impl Awake {
    pub fn set(&mut self, on: bool) {
        #[cfg(target_os = "macos")]
        match (&mut self.child, on) {
            (None, true) => {
                self.child = std::process::Command::new("/usr/bin/caffeinate").args(["-i", "-w", &std::process::id().to_string()]).spawn().ok();
            }
            (Some(c), false) => {
                let _ = c.kill();
                let _ = c.wait();
                self.child = None;
            }
            _ => {}
        }
        #[cfg(windows)]
        if on != self.on {
            use windows_sys::Win32::System::Power::{SetThreadExecutionState, ES_CONTINUOUS, ES_SYSTEM_REQUIRED};
            unsafe { SetThreadExecutionState(if on { ES_CONTINUOUS | ES_SYSTEM_REQUIRED } else { ES_CONTINUOUS }) };
            self.on = on;
        }
        #[cfg(not(any(target_os = "macos", windows)))]
        {
            let _ = (on, &self.child);
        }
    }
}

/// Mark a freshly created file as sparse, so that pre-sizing it and writing pieces in
/// random order does not make NTFS zero-fill everything in between. A no-op elsewhere,
/// where files are sparse by default.
pub fn mark_sparse(_f: &std::fs::File) {
    #[cfg(windows)]
    unsafe {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
        use windows_sys::Win32::System::IO::DeviceIoControl;
        let mut returned = 0u32;
        DeviceIoControl(_f.as_raw_handle() as _, FSCTL_SET_SPARSE, std::ptr::null(), 0, std::ptr::null_mut(), 0, &mut returned, std::ptr::null_mut());
    }
}
