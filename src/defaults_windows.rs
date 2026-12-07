//! Windows: register bitcruncher under HKEY_CURRENT_USER as a handler for .torrent files and
//! magnet: links. No administrator rights are needed.
//!
//! Windows 10 and 11 do not let a program take over a file type or protocol that the user has
//! already assigned to another app. In that case the registration below makes bitcruncher
//! appear as a choice, and `set_handlers` opens the Default apps page of Settings so the user
//! can confirm it.
use crate::os::wide;
use std::io;
use std::path::PathBuf;
use winreg::enums::HKEY_CURRENT_USER;
use winreg::RegKey;

pub const BUNDLE_ID: &str = crate::os::APP_ID;
const TORRENT_PROGID: &str = "bitcruncher.torrent";
const MAGNET_PROGID: &str = "bitcruncher.magnet";

/// The program Windows would currently start for a file extension or URL scheme.
fn handler_of(what: &str) -> Option<String> {
    use windows_sys::Win32::UI::Shell::{AssocQueryStringW, ASSOCSTR_EXECUTABLE};
    let mut buf = [0u16; 1024];
    let mut len = buf.len() as u32;
    let hr = unsafe { AssocQueryStringW(0, ASSOCSTR_EXECUTABLE, wide(what).as_ptr(), std::ptr::null(), buf.as_mut_ptr(), &mut len) };
    if hr != 0 {
        return None;
    }
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    Some(String::from_utf16_lossy(&buf[..end]))
}

pub fn magnet_handler() -> Option<String> {
    handler_of("magnet")
}

pub fn torrent_handler() -> Option<String> {
    handler_of(".torrent")
}

fn is_us(handler: Option<String>) -> bool {
    let Some(handler) = handler else { return false };
    let Ok(exe) = std::env::current_exe() else { return false };
    let norm = |p: PathBuf| std::fs::canonicalize(&p).unwrap_or(p).to_string_lossy().to_lowercase();
    norm(PathBuf::from(handler)) == norm(exe)
}

/// (magnet links, .torrent files)
pub fn status() -> (bool, bool) {
    (is_us(magnet_handler()), is_us(torrent_handler()))
}

fn register(exe: &str) -> io::Result<()> {
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let classes = hkcu.create_subkey("Software\\Classes")?.0;
    let command = format!("\"{exe}\" \"%1\"");
    let icon = format!("\"{exe}\",0");
    let prog_id = |id: &str, name: &str, url: bool| -> io::Result<()> {
        let key = classes.create_subkey(id)?.0;
        key.set_value("", &name)?;
        if url {
            key.set_value("URL Protocol", &"")?;
        }
        key.create_subkey("DefaultIcon")?.0.set_value("", &icon)?;
        key.create_subkey("shell\\open\\command")?.0.set_value("", &command)?;
        Ok(())
    };
    prog_id(TORRENT_PROGID, "BitTorrent Document", false)?;
    prog_id(MAGNET_PROGID, "URL:Magnet Link", true)?;
    // The scheme key itself is what browsers and the shell consult when nothing else claimed it.
    prog_id("magnet", "URL:Magnet Link", true)?;

    let ext = classes.create_subkey(".torrent")?.0;
    ext.set_value("", &TORRENT_PROGID)?;
    ext.set_value("Content Type", &"application/x-bittorrent")?;
    ext.create_subkey("OpenWithProgids")?.0.set_value(TORRENT_PROGID, &"")?;

    // Makes bitcruncher show up under Settings > Apps > Default apps.
    let caps = hkcu.create_subkey("Software\\bitcruncher\\Capabilities")?.0;
    caps.set_value("ApplicationName", &"bitcruncher")?;
    caps.set_value("ApplicationDescription", &"A fast BitTorrent client")?;
    caps.create_subkey("FileAssociations")?.0.set_value(".torrent", &TORRENT_PROGID)?;
    caps.create_subkey("URLAssociations")?.0.set_value("magnet", &MAGNET_PROGID)?;
    hkcu.create_subkey("Software\\RegisteredApplications")?.0.set_value("bitcruncher", &"Software\\bitcruncher\\Capabilities")?;
    Ok(())
}

pub fn set_handlers(_id: &str) -> Result<(), String> {
    use windows_sys::Win32::UI::Shell::{SHChangeNotify, SHCNE_ASSOCCHANGED, SHCNF_IDLIST};
    let exe = std::env::current_exe().map_err(|e| format!("could not locate bitcruncher.exe: {e}"))?;
    register(&exe.to_string_lossy()).map_err(|e| format!("could not write to the registry: {e}"))?;
    unsafe { SHChangeNotify(SHCNE_ASSOCCHANGED as i32, SHCNF_IDLIST, std::ptr::null(), std::ptr::null()) };
    if status() != (true, true) {
        // Another app holds the association; only the user can switch it.
        let _ = std::process::Command::new("explorer.exe").arg("ms-settings:defaultapps?registeredAppUser=bitcruncher").spawn();
    }
    Ok(())
}
