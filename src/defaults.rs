//! Default-application registration for .torrent files and magnet: links.
//! Each platform module exposes `BUNDLE_ID`, `magnet_handler`, `torrent_handler`, `status`
//! and `set_handlers`.
#[cfg(target_os = "macos")]
#[path = "defaults_macos.rs"]
mod imp;
#[cfg(windows)]
#[path = "defaults_windows.rs"]
mod imp;

pub use imp::*;
