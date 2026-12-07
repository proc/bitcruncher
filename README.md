# bitcruncher

A fast, native BitTorrent client for macOS and Windows, written in Rust. The engine is implemented
from scratch in this repository (no libtorrent / librqbit).

## Build

macOS:

```bash
./scripts/bundle.sh          # release build + dist/bitcruncher.app
open dist/bitcruncher.app
```

Windows 10 or 11 (64-bit). Install [Rust](https://rustup.rs) with the default MSVC toolchain and
the "Desktop development with C++" workload of the Visual Studio Build Tools, then:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\bundle.ps1   # release build + dist\bitcruncher\bitcruncher.exe and a .zip
dist\bitcruncher\bitcruncher.exe
```

The app is a single `.exe`. It uses the WebView2 runtime, which ships with Windows 11 and current
Windows 10; on a machine without it, install the Evergreen runtime from Microsoft.

Releases: pushing a tag that matches the version in `Cargo.toml` (for example `v0.1.0`) runs
`.github/workflows/release.yml`, which tests and builds on macOS and Windows and publishes a GitHub
release with a universal macOS `.app` zip and a Windows x64 zip. Running the workflow manually
builds the same zips as workflow artifacts without publishing.

Headless / web-UI mode (same binary):

```bash
cargo run --release -- --headless --port 7878 --token secret
# then open http://127.0.0.1:7878/?token=secret
```

## What it does

- `.torrent` files and magnet links (BEP 9 metadata exchange), drag & drop, paste, Finder/browser hand-off
- HTTP(S) and UDP trackers, mainline DHT (BEP 5), peer exchange (BEP 11), local peer discovery (BEP 14)
- Protocol encryption (MSE/PE, RC4) in and out, fast extension (BEP 6), extension protocol (BEP 10)
- UPnP and NAT-PMP port forwarding, IPv4 + IPv6 peers
- Rarest-first / sequential piece picking, per-file priorities (skip / normal / high), endgame mode
- Tit-for-tat choking with optimistic unchoke, seeding, seed-ratio limit
- Global download / upload rate limits, connection limits
- Multi-core hash checking, fast resume, automatic re-verification after an unclean shutdown
- Bad-peer banning on hash failures, snubbed-peer handling
- One-click “make default app” for `.torrent` files and magnet links (Settings, or the app menu)
- Native window, completion notifications, keeps the computer awake while downloading
- macOS: menu bar, keeps running in the Dock when the window is closed
- Windows: keeps running in the notification area (system tray) when the window is closed; opening
  another `.torrent` or magnet link hands it to the running app

Not implemented: µTP transport, BitTorrent v2 (v1 and hybrid torrents work), web seeds, RSS, torrent creation.

## Layout

| Path | Purpose |
| --- | --- |
| `src/torrent.rs` | Per-torrent actor: peers, requests, choking, metadata, PEX, resume |
| `src/peer.rs` | Peer wire protocol and per-connection read/write tasks |
| `src/picker.rs` | Piece/block picker |
| `src/disk.rs` | Positional file I/O and parallel checker |
| `src/dht.rs`, `src/tracker.rs`, `src/mse.rs` | DHT, trackers, encryption handshake |
| `src/engine.rs` | Session: listener, LSD, port mapping, settings, persistence |
| `src/api.rs`, `ui/index.html` | Local HTTP API (loopback + per-launch token) and the UI |
| `src/gui.rs` | Window (WKWebView on macOS, WebView2 on Windows), menus, tray icon, file/URL open events |
| `src/os.rs` | Per-platform services: notifications, reveal in Finder/Explorer, sleep prevention, gateway lookup |
| `src/defaults.rs`, `src/defaults_macos.rs`, `src/defaults_windows.rs` | Default-app registration (Launch Services / registry) |
| `src/instance.rs` | Windows single-instance hand-off |
| `build.rs`, `assets/icon.ico` | Embeds the icon into the Windows `.exe` |

Settings and resume data live in `~/Library/Application Support/bitcruncher` on macOS and
`%APPDATA%\bitcruncher` on Windows.

On Windows, "make default app" registers bitcruncher for the current user. If another program
already owns `.torrent` files or magnet links, Windows only lets the user switch, so the Default
apps page of Settings opens for confirmation.
