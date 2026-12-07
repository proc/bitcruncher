// Release builds on Windows are GUI programs: no console window pops up behind the app.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

#[macro_use]
mod util;
mod api;
mod bencode;
mod defaults;
mod dht;
mod disk;
mod engine;
mod gui;
#[cfg(windows)]
mod instance;
mod metainfo;
mod mse;
mod os;
mod peer;
mod picker;
mod ratelimit;
mod torrent;
mod tracker;

use engine::{AddOpts, Session};
use std::path::PathBuf;
use std::sync::Arc;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn raise_fd_limit() {
    #[cfg(unix)]
    unsafe {
        let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 {
            lim.rlim_cur = lim.rlim_max.min(10240);
            libc::setrlimit(libc::RLIMIT_NOFILE, &lim);
        }
    }
}

/// Add a .torrent path, file:// URL or magnet link given on the command line / by the OS.
pub fn open_arg(s: &Arc<Session>, arg: &str) -> Result<String, String> {
    if arg.starts_with("magnet:") {
        return s.add_magnet(arg, AddOpts::default()).map_err(|e| e.to_string());
    }
    let path = match url::Url::parse(arg) {
        Ok(u) if u.scheme() == "file" => u.to_file_path().map_err(|_| "bad file url".to_string())?,
        _ => PathBuf::from(arg),
    };
    let data = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    s.add_torrent(&data, AddOpts::default()).map_err(|e| e.to_string())
}

fn main() {
    let mut headless = false;
    let mut port = 0u16;
    let mut token: Option<String> = None;
    let mut data_dir = dirs::data_dir().unwrap_or_else(|| PathBuf::from(".")).join("bitcruncher");
    let mut to_open = Vec::new();
    os::attach_console();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--headless" => headless = true,
            "--port" => port = args.next().and_then(|p| p.parse().ok()).unwrap_or(0),
            "--token" => token = args.next(),
            "--data-dir" => {
                if let Some(d) = args.next() {
                    data_dir = PathBuf::from(d);
                }
            }
            // Maintenance: print or set the default handlers, then exit.
            "--default-status" => {
                println!("magnet: {:?}\n.torrent: {:?}", defaults::magnet_handler(), defaults::torrent_handler());
                return;
            }
            "--set-default" => {
                let id = args.next().unwrap_or_else(|| defaults::BUNDLE_ID.to_string());
                match defaults::set_handlers(&id) {
                    Ok(()) => println!("default handler set to {id}"),
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(1);
                    }
                }
                return;
            }
            "--help" | "-h" => {
                println!("bitcruncher {}\n\nUsage: bitcruncher [--headless] [--port N] [--token T] [--data-dir DIR] [file.torrent | magnet:...]...", env!("CARGO_PKG_VERSION"));
                return;
            }
            x if x.starts_with("-psn") => {} // legacy Finder launch argument
            _ => to_open.push(a),
        }
    }
    // A second launch (for example Explorer opening a .torrent) hands over to the first.
    #[cfg(windows)]
    if !instance::acquire(&data_dir) {
        let args: Vec<String> = to_open
            .iter()
            .map(|a| {
                let is_link = a.starts_with("magnet:") || a.starts_with("file:");
                if is_link { a.clone() } else { std::path::absolute(a).map(|p| p.to_string_lossy().into_owned()).unwrap_or_else(|_| a.clone()) }
            })
            .collect();
        if !instance::forward(&data_dir, &args) {
            eprintln!("bitcruncher is already running but did not respond");
            std::process::exit(1);
        }
        return;
    }
    os::init(&data_dir);
    raise_fd_limit();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    let session = match rt.block_on(Session::start(data_dir.clone())) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("bitcruncher failed to start: {e}");
            std::process::exit(1);
        }
    };
    let token = token.unwrap_or_else(|| util::hex(&rand::random::<[u8; 16]>()));
    let addr = match rt.block_on(api::serve(session.clone(), port, token.clone())) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("bitcruncher could not start its local API: {e}");
            std::process::exit(1);
        }
    };
    let url = format!("http://{addr}/?token={token}");
    #[cfg(windows)]
    instance::publish(&data_dir, addr.port(), &token);
    for a in &to_open {
        let _guard = rt.enter();
        if let Err(e) = open_arg(&session, a) {
            log!("{e}");
        }
    }
    if headless {
        println!("bitcruncher web UI: {url}");
        rt.block_on(async {
            #[cfg(unix)]
            {
                let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
            log!("shutting down");
            session.shutdown().await;
        });
        #[cfg(windows)]
        instance::unpublish(&data_dir);
    } else {
        gui::run(rt, session, url);
    }
}
