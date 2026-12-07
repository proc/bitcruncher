//! Default-application registration (.torrent files and magnet: links) through NSWorkspace.
//! The older LSSetDefault* calls report success but apply content-type changes unreliably.
use block2::RcBlock;
use objc2::rc::{autoreleasepool, Retained};
use objc2::runtime::AnyObject;
use objc2::{class, msg_send};
use objc2_foundation::{NSString, NSURL};
use std::sync::mpsc;
use std::time::Duration;

pub const BUNDLE_ID: &str = crate::os::APP_ID;

#[link(name = "AppKit", kind = "framework")]
extern "C" {}
#[link(name = "UniformTypeIdentifiers", kind = "framework")]
extern "C" {}

type Obj = Retained<AnyObject>;

fn workspace() -> Obj {
    unsafe { msg_send![class!(NSWorkspace), sharedWorkspace] }
}

fn torrent_type() -> Option<Obj> {
    unsafe { msg_send![class!(UTType), typeWithFilenameExtension: &*NSString::from_str("torrent")] }
}

fn bundle_id_at(url: &NSURL) -> Option<String> {
    unsafe {
        let bundle: Option<Obj> = msg_send![class!(NSBundle), bundleWithURL: url];
        let id: Option<Retained<NSString>> = msg_send![&*bundle?, bundleIdentifier];
        id.map(|s| s.to_string())
    }
}

pub fn magnet_handler() -> Option<String> {
    autoreleasepool(|_| -> Option<String> { unsafe {
        let probe = NSURL::URLWithString(&NSString::from_str("magnet:?xt=urn:btih:0000000000000000000000000000000000000000"))?;
        let url: Option<Retained<NSURL>> = msg_send![&*workspace(), URLForApplicationToOpenURL: &*probe];
        let url = url?;
        bundle_id_at(&url)
    } })
}

pub fn torrent_handler() -> Option<String> {
    autoreleasepool(|_| -> Option<String> { unsafe {
        let ty = torrent_type()?;
        let url: Option<Retained<NSURL>> = msg_send![&*workspace(), URLForApplicationToOpenContentType: &*ty];
        let url = url?;
        bundle_id_at(&url)
    } })
}

fn is_us(h: Option<String>) -> bool {
    h.is_some_and(|h| h.eq_ignore_ascii_case(BUNDLE_ID))
}

/// (magnet links, .torrent files)
pub fn status() -> (bool, bool) {
    (is_us(magnet_handler()), is_us(torrent_handler()))
}

/// Where the app to register lives: this running bundle if it is the one, else whatever
/// Launch Services knows under that identifier.
fn app_url(bundle_id: &str) -> Option<Retained<NSURL>> {
    unsafe {
        let main: Obj = msg_send![class!(NSBundle), mainBundle];
        let own: Option<Retained<NSURL>> = msg_send![&*main, bundleURL];
        if let Some(own) = own {
            if bundle_id_at(&own).is_some_and(|id| id.eq_ignore_ascii_case(bundle_id)) {
                return Some(own);
            }
        }
        msg_send![&*workspace(), URLForApplicationWithBundleIdentifier: &*NSString::from_str(bundle_id)]
    }
}

fn describe(err: *mut AnyObject) -> Option<String> {
    if err.is_null() {
        return None;
    }
    // macOS may ask the user to confirm the switch; declining surfaces as a generic Cocoa error 256.
    let code: isize = unsafe { msg_send![err, code] };
    if code == 256 {
        return Some("macOS asked for confirmation and the change was not approved".into());
    }
    let d: Option<Retained<NSString>> = unsafe { msg_send![err, localizedDescription] };
    Some(d.map(|s| s.to_string()).unwrap_or_else(|| "unknown error".into()))
}

pub fn set_handlers(bundle_id: &str) -> Result<(), String> {
    autoreleasepool(|_| {
        let app = app_url(bundle_id).ok_or_else(|| format!("macOS does not know an app with the identifier {bundle_id}. Open bitcruncher.app from /Applications once and try again."))?;
        let ty = torrent_type().ok_or("macOS does not recognise the .torrent file type")?;
        let ws = workspace();
        let (tx, rx) = mpsc::channel::<(&'static str, Option<String>)>();
        let done = |what: &'static str| {
            let tx = tx.clone();
            RcBlock::new(move |err: *mut AnyObject| {
                let _ = tx.send((what, describe(err)));
            })
        };
        let (b1, b2) = (done(".torrent files"), done("magnet links"));
        unsafe {
            let _: () = msg_send![&*ws, setDefaultApplicationAtURL: &*app, toOpenContentType: &*ty, completionHandler: &*b1];
            let _: () = msg_send![&*ws, setDefaultApplicationAtURL: &*app, toOpenURLsWithScheme: &*NSString::from_str("magnet"), completionHandler: &*b2];
        }
        let mut errors = Vec::new();
        for _ in 0..2 {
            match rx.recv_timeout(Duration::from_secs(20)) {
                Ok((_, None)) => {}
                Ok((what, Some(e))) => errors.push(format!("{what}: {e}")),
                Err(_) => errors.push("macOS did not answer in time".into()),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!("macOS refused the change ({})", errors.join("; ")))
        }
    })
}
