//! Native shell: a window hosting the UI in the system web view (WKWebView on macOS,
//! WebView2 on Windows), plus menus and OS integration.
//!
//! macOS gets a menu bar and keeps running in the Dock when the window is closed. Windows has
//! no menu bar; closing the window leaves bitcruncher in the notification area (system tray),
//! from where it can be reopened or quit.
use crate::engine::Session;
use muda::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
use std::sync::Arc;
use std::time::Duration;
use tao::dpi::LogicalSize;
use tao::event::{Event, WindowEvent};
use tao::event_loop::{ControlFlow, EventLoopBuilder};
use tao::window::{Window, WindowBuilder};
use wry::WebViewBuilder;

enum UserEvent {
    Ipc(String),
    Menu(MenuEvent),
    /// Results of files/links handed over by another launch: (message, is_error).
    Opened(Vec<(String, bool)>),
    #[cfg(windows)]
    Tray(tray_icon::TrayIconEvent),
}

fn js_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

fn show(window: &Window) {
    window.set_visible(true);
    #[cfg(windows)]
    window.set_minimized(false);
    window.set_focus();
}

#[cfg(target_os = "macos")]
fn build_window(b: WindowBuilder) -> WindowBuilder {
    use tao::platform::macos::WindowBuilderExtMacOS;
    // The toolbar doubles as the title bar, with the traffic lights sitting over the sidebar.
    b.with_titlebar_transparent(true)
        .with_fullsize_content_view(true)
        .with_title_hidden(true)
        .with_traffic_light_inset(tao::dpi::LogicalPosition::new(18.0, 24.0))
}

#[cfg(windows)]
fn build_window(b: WindowBuilder) -> WindowBuilder {
    use tao::platform::windows::IconExtWindows;
    // Icon 1 is embedded in the .exe by build.rs.
    let icon = tao::window::Icon::from_resource(1, None).ok().or_else(|| {
        let (rgba, size) = fallback_icon();
        tao::window::Icon::from_rgba(rgba, size, size).ok()
    });
    b.with_window_icon(icon)
}

#[cfg(not(any(target_os = "macos", windows)))]
fn build_window(b: WindowBuilder) -> WindowBuilder {
    b
}

/// A plain rounded square in the brand colour, for builds without the embedded icon.
#[cfg(windows)]
fn fallback_icon() -> (Vec<u8>, u32) {
    const N: u32 = 32;
    let mut rgba = Vec::with_capacity((N * N * 4) as usize);
    for y in 0..N {
        for x in 0..N {
            let corner = |v: u32| if v < 6 { 6 - v } else if v >= N - 6 { v - (N - 7) } else { 0 };
            let (cx, cy) = (corner(x), corner(y));
            let inside = cx * cx + cy * cy <= 36;
            rgba.extend_from_slice(&[0xf9, 0x53, 0x2f, if inside { 0xff } else { 0 }]);
        }
    }
    (rgba, N)
}

/// The macOS menu bar. An Edit menu is what makes Cmd+C/V/X/A work inside the web view.
#[cfg(target_os = "macos")]
fn build_menu() -> Menu {
    use muda::accelerator::{Accelerator, Code, Modifiers};
    use muda::Submenu;
    let menu = Menu::new();
    let app_m = Submenu::new("bitcruncher", true);
    let prefs = MenuItem::with_id("prefs", "Settings…", true, Some(Accelerator::new(Modifiers::META, Code::Comma)));
    let make_default = MenuItem::with_id("default", "Make Default Torrent App", true, None);
    let _ = app_m.append_items(&[
        &PredefinedMenuItem::about(Some("About bitcruncher"), None),
        &PredefinedMenuItem::separator(),
        &prefs,
        &make_default,
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::hide(None),
        &PredefinedMenuItem::hide_others(None),
        &PredefinedMenuItem::show_all(None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::quit(None),
    ]);
    let file_m = Submenu::new("File", true);
    let add = MenuItem::with_id("add", "Add Torrent…", true, Some(Accelerator::new(Modifiers::META, Code::KeyO)));
    let magnet = MenuItem::with_id("magnet", "Add Magnet Link…", true, Some(Accelerator::new(Modifiers::META, Code::KeyU)));
    let _ = file_m.append_items(&[&add, &magnet, &PredefinedMenuItem::separator(), &PredefinedMenuItem::close_window(None)]);
    let edit_m = Submenu::new("Edit", true);
    let _ = edit_m.append_items(&[
        &PredefinedMenuItem::undo(None),
        &PredefinedMenuItem::redo(None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::cut(None),
        &PredefinedMenuItem::copy(None),
        &PredefinedMenuItem::paste(None),
        &PredefinedMenuItem::select_all(None),
    ]);
    let window_m = Submenu::new("Window", true);
    let _ = window_m.append_items(&[&PredefinedMenuItem::minimize(None), &PredefinedMenuItem::maximize(None), &PredefinedMenuItem::fullscreen(None)]);
    let _ = menu.append_items(&[&app_m, &file_m, &edit_m, &window_m]);
    menu.init_for_nsapp();
    window_m.set_as_windows_menu_for_nsapp();
    menu
}

/// The notification-area icon and its right-click menu.
#[cfg(windows)]
fn build_tray() -> Option<tray_icon::TrayIcon> {
    let menu = Menu::new();
    let _ = menu.append_items(&[
        &MenuItem::with_id("show", "Open bitcruncher", true, None),
        &MenuItem::with_id("add", "Add Torrent…", true, None),
        &MenuItem::with_id("prefs", "Settings…", true, None),
        &PredefinedMenuItem::separator(),
        &MenuItem::with_id("quit", "Quit bitcruncher", true, None),
    ]);
    let icon = tray_icon::Icon::from_resource(1, None).ok().or_else(|| {
        let (rgba, size) = fallback_icon();
        tray_icon::Icon::from_rgba(rgba, size, size).ok()
    })?;
    tray_icon::TrayIconBuilder::new()
        .with_icon(icon)
        .with_tooltip("bitcruncher")
        .with_menu(Box::new(menu))
        .with_menu_on_left_click(false)
        .build()
        .ok()
}

pub fn run(rt: tokio::runtime::Runtime, session: Arc<Session>, url: String) -> ! {
    let event_loop = EventLoopBuilder::<UserEvent>::with_user_event().build();
    let window = build_window(
        WindowBuilder::new()
            .with_title("bitcruncher")
            .with_inner_size(LogicalSize::new(1200.0, 780.0))
            .with_min_inner_size(LogicalSize::new(820.0, 520.0)),
    )
    .build(&event_loop)
    .expect("window");

    #[cfg(target_os = "macos")]
    let _menu = build_menu();
    #[cfg(windows)]
    let tray = build_tray();
    #[cfg(windows)]
    {
        let proxy = event_loop.create_proxy();
        tray_icon::TrayIconEvent::set_event_handler(Some(move |e| {
            let _ = proxy.send_event(UserEvent::Tray(e));
        }));
    }

    let proxy = event_loop.create_proxy();
    MenuEvent::set_event_handler(Some(move |e: MenuEvent| {
        let _ = proxy.send_event(UserEvent::Menu(e));
    }));
    let proxy = event_loop.create_proxy();
    let _ = crate::api::ON_OPEN.set(Box::new(move |results| {
        let _ = proxy.send_event(UserEvent::Opened(results));
    }));

    let proxy = event_loop.create_proxy();
    let origin = url.split("/?").next().unwrap_or("").to_string();
    // WebView2 keeps its profile on disk; put it with our data instead of next to the .exe,
    // which may be somewhere read-only. It has to outlive the web view, hence the leak.
    #[cfg(windows)]
    let builder = WebViewBuilder::new_with_web_context(Box::leak(Box::new(wry::WebContext::new(Some(session.ctx.data_dir.join("webview"))))));
    #[cfg(not(windows))]
    let builder = WebViewBuilder::new();
    let os = if cfg!(target_os = "macos") { "macos" } else if cfg!(windows) { "windows" } else { "linux" };
    let webview = builder
        .with_url(&url)
        .with_initialization_script(&format!("window.__BC_NATIVE = true; window.__BC_OS = '{os}';"))
        .with_ipc_handler(move |req: wry::http::Request<String>| {
            let _ = proxy.send_event(UserEvent::Ipc(req.into_body()));
        })
        // Never navigate away from the local UI.
        .with_navigation_handler(move |u: String| u.starts_with(&origin))
        .with_devtools(cfg!(debug_assertions))
        .build(&window)
        .expect("webview");

    let mut rt = Some(rt);
    #[cfg(windows)]
    let mut told_about_tray = false;
    event_loop.run(move |event, _, control_flow| {
        *control_flow = ControlFlow::Wait;
        #[cfg(windows)]
        let _ = &tray; // owned by the loop so the icon lives as long as the app
        match event {
            Event::WindowEvent { event: WindowEvent::CloseRequested, .. } => {
                // Keep transferring in the background; the Dock icon (macOS) or the
                // notification-area icon (Windows) brings the window back.
                #[cfg(windows)]
                if tray.is_none() {
                    *control_flow = ControlFlow::Exit;
                    return;
                } else if !told_about_tray {
                    told_about_tray = true;
                    crate::os::notify("bitcruncher is still running", "Transfers continue in the background. Use the icon in the notification area to reopen or quit.");
                }
                window.set_visible(false);
            }
            Event::Reopen { .. } => show(&window),
            Event::Opened { urls } => {
                let _guard = rt.as_ref().map(|r| r.enter());
                for u in urls {
                    let msg = match crate::open_arg(&session, u.as_str()) {
                        Ok(_) => "[\"Torrent added\", false]".to_string(),
                        Err(e) => format!("[{}, true]", js_str(&e)),
                    };
                    let _ = webview.evaluate_script(&format!("window.bcNative && window.bcNative('toast', {msg})"));
                }
                show(&window);
            }
            Event::UserEvent(UserEvent::Opened(results)) => {
                for (msg, is_err) in results {
                    let _ = webview.evaluate_script(&format!("window.bcNative && window.bcNative('toast', [{}, {is_err}])", js_str(&msg)));
                }
                show(&window);
            }
            #[cfg(windows)]
            Event::UserEvent(UserEvent::Tray(e)) => {
                use tray_icon::{MouseButton, MouseButtonState, TrayIconEvent};
                match e {
                    TrayIconEvent::Click { button: MouseButton::Left, button_state: MouseButtonState::Up, .. } | TrayIconEvent::DoubleClick { button: MouseButton::Left, .. } => show(&window),
                    _ => {}
                }
            }
            Event::UserEvent(UserEvent::Menu(e)) => {
                let id = e.id().0.as_str();
                match id {
                    "add" | "magnet" | "prefs" | "default" => {
                        show(&window);
                        let _ = webview.evaluate_script(&format!("window.bcNative && window.bcNative('menu', {})", js_str(id)));
                    }
                    "show" => show(&window),
                    "quit" => *control_flow = ControlFlow::Exit,
                    _ => {}
                }
            }
            Event::UserEvent(UserEvent::Ipc(msg)) => match msg.as_str() {
                "drag" => {
                    let _ = window.drag_window();
                }
                "zoom" => window.set_maximized(!window.is_maximized()),
                "pick_folder" => {
                    let start = session.ctx.settings.read().download_dir.clone();
                    let picked = rfd::FileDialog::new().set_title("Choose download folder").set_directory(start).set_parent(&window).pick_folder();
                    let arg = picked.map(|p| js_str(&p.to_string_lossy())).unwrap_or_else(|| "null".into());
                    let _ = webview.evaluate_script(&format!("window.bcNative && window.bcNative('folder', {arg})"));
                }
                _ => {}
            },
            Event::LoopDestroyed => {
                if let Some(rt) = rt.take() {
                    #[cfg(windows)]
                    crate::instance::unpublish(&session.ctx.data_dir);
                    rt.block_on(async {
                        let _ = tokio::time::timeout(Duration::from_secs(4), session.shutdown()).await;
                    });
                    rt.shutdown_background();
                }
            }
            _ => {}
        }
    })
}
