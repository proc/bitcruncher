//! Embeds the application icon and version details into bitcruncher.exe on Windows.
//! Does nothing for other targets.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=assets/icon.ico");
    #[cfg(windows)]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/icon.ico"); // resource id 1, which gui.rs loads for the window and tray
        res.set("ProductName", "bitcruncher");
        res.set("FileDescription", "bitcruncher");
        if let Err(e) = res.compile() {
            // The app still works without it: it falls back to a plain generated icon.
            println!("cargo:warning=could not embed the Windows icon: {e}");
        }
    }
}
