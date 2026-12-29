//! ADR-028: fullscreen-app detection and the suspend/resume watchdog.
//!
//! Mirrors the behaviour of `start-llama-swap.ps1`: poll the foreground /
//! on-screen windows, and when a *non-excluded* application covers a whole
//! display for `fullscreen.stable` seconds, suspend every managed backend
//! (stop the child processes); when no fullscreen app has been present for
//! the same stable window, resume them.
//!
//! Detection is platform-specific and implemented with raw FFI (no new
//! crates):
//!
//! - **macOS**: CoreGraphics window list (`CGWindowListCopyWindowInfo`),
//!   layer-0 windows whose bounds cover any active display.
//! - **Windows**: `EnumWindows` + per-window monitor rect
//!   (`MonitorFromWindow`/`GetMonitorInfo`), 2px tolerance like the
//!   reference script; process name via `QueryFullProcessImageNameW`.
//! - **Linux (X11, feature `fullscreen-x11`, off by default)**: the active
//!   window's `_NET_WM_STATE` contains `_NET_WM_STATE_FULLSCREEN`; process
//!   name from `/proc/<pid>/comm`. Best-effort: no EWMH support or no
//!   display => detection disabled.
//!
//! The debounce (`FullscreenGate`) is pure logic and unit-tested with a
//! fake detector; the whole watchdog runs against any
//! [`FullscreenDetector`], so the pause/resume orchestration is covered by
//! tests on every platform.

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::FullscreenConfig;
use crate::process::ProcessManager;
use std::sync::Arc;

/// One detected fullscreen application.
#[derive(Debug, Clone)]
pub struct FullscreenApp {
    /// Process/app name (case-insensitively matched against
    /// `fullscreen.exclude_processes`).
    pub name: String,
    /// Process id, when the platform could determine it (diagnostics).
    pub pid: u32,
}

/// Platform-specific fullscreen detection. Implementations must be cheap
/// enough to call at the configured poll interval (they are synchronous
/// FFI calls; the watchdog runs them on its own task).
pub trait FullscreenDetector: Send + Sync {
    /// Human-readable detector name for logs.
    fn name(&self) -> &'static str;
    /// False when this platform/session cannot detect fullscreen at all
    /// (e.g. Linux without the `fullscreen-x11` feature): the watchdog
    /// disables itself instead of suspending nothing.
    fn supported(&self) -> bool;
    /// The first non-excluded fullscreen app, if any. Exclusion matching
    /// happens inside the detector so an excluded fullscreen app (browser
    /// video) does not mask a game behind it.
    fn detect(&self) -> Option<FullscreenApp>;
}

/// Collapse naming differences across platforms: case, spaces, dashes,
/// underscores and dots are not significant ("Google Chrome",
/// "google-chrome", "google_chrome" all normalize to "googlechrome").
fn normalize_name(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '-' | '_' | '.'))
        .flat_map(char::to_lowercase)
        .collect()
}

/// True when `app` matches any entry of the exclude list (normalized
/// exact match).
fn is_excluded(app: &str, excludes: &[String]) -> bool {
    let n = normalize_name(app);
    !n.is_empty() && excludes.iter().any(|e| normalize_name(e) == n)
}

/// Gate state transitions produced by [`FullscreenGate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateEvent {
    /// A fullscreen app has been present for the stable window: suspend.
    Pause,
    /// No fullscreen app for the stable window: resume.
    Resume,
}

/// Pure debounce state machine: an app must be *stably* fullscreen (or
/// stably absent) for `stable` seconds before a transition fires, so
/// alt-tabs, transient overlays and quick game-to-game switches do not
/// churn the managed processes.
///
/// Tick-based: the watchdog feeds it one detection result per poll; the
/// tick count is derived from `stable / poll_interval`.
#[derive(Debug)]
pub struct FullscreenGate {
    stable_ticks: u32,
    fullscreen_ticks: u32,
    absent_ticks: u32,
    paused: bool,
    current: Option<FullscreenApp>,
}

impl FullscreenGate {
    pub fn new(stable: Duration, poll: Duration) -> Self {
        let poll_ms = poll.as_millis().max(1) as u64;
        let stable_ticks = (stable.as_millis().max(1) as u64).div_ceil(poll_ms);
        Self {
            stable_ticks: stable_ticks.max(1) as u32,
            fullscreen_ticks: 0,
            absent_ticks: 0,
            paused: false,
            current: None,
        }
    }

    /// Feed one detection result. Returns `Some` only on an actual
    /// transition.
    pub fn update(&mut self, detected: Option<&FullscreenApp>) -> Option<GateEvent> {
        match detected {
            Some(app) => {
                self.absent_ticks = 0;
                self.fullscreen_ticks += 1;
                self.current = Some(app.clone());
            }
            None => {
                self.fullscreen_ticks = 0;
                self.absent_ticks += 1;
            }
        }
        if !self.paused && self.fullscreen_ticks >= self.stable_ticks {
            self.paused = true;
            return Some(GateEvent::Pause);
        }
        if self.paused && self.absent_ticks >= self.stable_ticks {
            self.paused = false;
            self.current = None;
            return Some(GateEvent::Resume);
        }
        None
    }

    /// Whether the gate currently considers the system "paused".
    pub fn paused(&self) -> bool {
        self.paused
    }

    /// The app that triggered the current pause, if any.
    pub fn current(&self) -> Option<&FullscreenApp> {
        self.current.as_ref()
    }
}

/// Build the platform detector.
pub fn platform_detector(excludes: Vec<String>) -> Box<dyn FullscreenDetector> {
    Box::new(platform::Detector::new(excludes))
}

/// Start the fullscreen watchdog. Returns `None` (and logs why) when
/// disabled or unsupported; the caller keeps running without process
/// supervision in that case.
///
/// Two tasks: a detector loop (pure polling + gate, never blocks on
/// process work) and a coordinator (applies Pause/Resume to the process
/// manager). Keeping them separate means a slow drain during a pause can
/// never delay detection — and therefore the resume debounce — of the
/// next transition.
pub fn spawn_watchdog(
    pm: Arc<ProcessManager>,
    config: &FullscreenConfig,
    shutdown: CancellationToken,
) -> Option<JoinHandle<()>> {
    if !config.enabled {
        return None;
    }
    spawn_watchdog_with(
        pm,
        config,
        shutdown,
        platform_detector(config.exclude_processes.clone()),
    )
}

/// Testable core of [`spawn_watchdog`] with an injected detector.
pub fn spawn_watchdog_with(
    pm: Arc<ProcessManager>,
    config: &FullscreenConfig,
    shutdown: CancellationToken,
    detector: Box<dyn FullscreenDetector>,
) -> Option<JoinHandle<()>> {
    if !detector.supported() {
        warn!(
            detector = detector.name(),
            "fullscreen detection unsupported on this platform; watchdog disabled"
        );
        return None;
    }
    let detector_name = detector.name();
    let poll = config.poll_interval;
    let gate = FullscreenGate::new(config.stable, poll);
    let excludes = config.exclude_processes.clone();

    // Detector task: poll + debounce, emit transitions.
    let (tx, mut rx) = mpsc::unbounded_channel::<(GateEvent, Option<FullscreenApp>)>();
    let detect_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(poll);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut gate = gate;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let detected = detector.detect()
                        .filter(|app| !is_excluded(&app.name, &excludes));
                    if let Some(event) = gate.update(detected.as_ref())
                        && tx.send((event, detected)).is_err()
                    {
                        break; // coordinator gone
                    }
                }
                _ = detect_shutdown.cancelled() => break,
            }
        }
    });

    // Coordinator task: apply transitions to the process manager.
    let coord_shutdown = shutdown.clone();
    let stable_secs = config.stable.as_secs();
    Some(tokio::spawn(async move {
        info!(
            detector = detector_name,
            poll_interval_ms = poll.as_millis(),
            stable_secs,
            "fullscreen watchdog started"
        );
        loop {
            tokio::select! {
                item = rx.recv() => {
                    let Some((event, app)) = item else { break };
                    match event {
                        GateEvent::Pause => {
                            match &app {
                                Some(a) => info!(app = %a.name, pid = a.pid,
                                    "fullscreen app detected; suspending managed backends"),
                                None => info!("fullscreen app detected; suspending managed backends"),
                            }
                            pm.stop_all().await;
                        }
                        GateEvent::Resume => {
                            info!("fullscreen app gone; resuming managed backends");
                            pm.start_all().await;
                        }
                    }
                }
                _ = coord_shutdown.cancelled() => break,
            }
        }
    }))
}

// ---------------------------------------------------------------------------
// Platform detectors
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
mod platform {
    use super::{FullscreenApp, FullscreenDetector, is_excluded};
    use std::ffi::{CStr, c_char, c_void};

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CGPoint {
        x: f64,
        y: f64,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CGSize {
        width: f64,
        height: f64,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CGRect {
        origin: CGPoint,
        size: CGSize,
    }

    // CoreGraphics window list + display bounds.
    #[link(name = "CoreGraphics", kind = "framework")]
    unsafe extern "C" {
        fn CGMainDisplayID() -> u32;
        fn CGDisplayBounds(display: u32) -> CGRect;
        fn CGGetActiveDisplayList(
            max_displays: u32,
            active_displays: *mut u32,
            count: *mut u32,
        ) -> i32;
        fn CGWindowListCopyWindowInfo(option: u32, relative_to: u32) -> *const c_void;
        static kCGWindowLayer: *const c_void;
        static kCGWindowBounds: *const c_void;
        static kCGWindowOwnerPID: *const c_void;
        static kCGWindowOwnerName: *const c_void;
    }

    // CoreFoundation accessors for the window-info dictionary.
    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        fn CFArrayGetCount(array: *const c_void) -> isize;
        fn CFArrayGetValueAtIndex(array: *const c_void, idx: isize) -> *const c_void;
        fn CFDictionaryGetValue(dict: *const c_void, key: *const c_void) -> *const c_void;
        fn CFStringCreateWithCString(
            alloc: *const c_void,
            c_str: *const c_char,
            encoding: u32,
        ) -> *const c_void;
        fn CFStringGetCString(
            a_string: *const c_void,
            buffer: *mut c_char,
            buffer_size: isize,
            encoding: u32,
        ) -> u8;
        fn CFNumberGetValue(number: *const c_void, the_type: i32, value_ptr: *mut c_void) -> u8;
        fn CFRelease(cf: *const c_void);
    }

    /// kCGWindowListOptionOnScreenOnly | kCGWindowListExcludeDesktopElements.
    const LIST_OPTIONS: u32 = (1 << 0) | (1 << 4);
    /// kCFStringEncodingUTF8.
    const UTF8: u32 = 0x0800_0100;
    /// kCFNumberSInt32Type / kCFNumberFloat64Type.
    const CF_INT32: i32 = 3;
    const CF_F64: i32 = 6;
    /// Window "covers display" tolerance in points (reference script: 2).
    const TOL: f64 = 2.0;

    pub struct Detector {
        excludes: Vec<String>,
    }

    unsafe fn cf_key(s: &str) -> *const c_void {
        // SAFETY: caller guarantees `s` is a valid NUL-terminated str;
        // the returned +1 reference is released by the caller.
        unsafe { CFStringCreateWithCString(std::ptr::null(), s.as_ptr() as *const c_char, UTF8) }
    }

    unsafe fn cf_i32(value: *const c_void) -> i32 {
        if value.is_null() {
            return 0;
        }
        let mut out: i32 = 0;
        // SAFETY: `value` is a CFNumberRef owned by the caller for the
        // duration of the call; `out` is a valid i32 slot of the right type.
        unsafe {
            CFNumberGetValue(
                value,
                CF_INT32,
                std::ptr::addr_of_mut!(out).cast::<c_void>(),
            )
        };
        out
    }

    unsafe fn cf_f64(value: *const c_void) -> f64 {
        if value.is_null() {
            return 0.0;
        }
        let mut out: f64 = 0.0;
        // SAFETY: as cf_i32; the f64 slot matches kCFNumberFloat64Type.
        unsafe { CFNumberGetValue(value, CF_F64, std::ptr::addr_of_mut!(out).cast::<c_void>()) };
        out
    }

    unsafe fn cf_string(value: *const c_void) -> String {
        if value.is_null() {
            return String::new();
        }
        let mut buf = [0i8; 512];
        // SAFETY: `value` is a CFStringRef owned by the caller; `buf` is a
        // zeroed 512-byte slot, so the NUL-terminated result stays in bounds
        // and CStr::from_ptr sees a terminator (buffer was zero-filled).
        let ok =
            unsafe { CFStringGetCString(value, buf.as_mut_ptr(), buf.len() as isize, UTF8) } != 0;
        if ok {
            let cstr = unsafe { CStr::from_ptr(buf.as_ptr()) };
            String::from_utf8_lossy(cstr.to_bytes()).into_owned()
        } else {
            String::new()
        }
    }

    impl Detector {
        pub fn new(excludes: Vec<String>) -> Self {
            Self { excludes }
        }
    }

    impl FullscreenDetector for Detector {
        fn name(&self) -> &'static str {
            "coregraphics"
        }

        fn supported(&self) -> bool {
            true
        }

        fn detect(&self) -> Option<FullscreenApp> {
            // SAFETY: all pointers here are either owned by CoreFoundation
            // for the duration of the call or stack-local; every +1 object
            // (window list, key strings) is released below.
            unsafe {
                // Active display bounds in global display coordinates.
                let mut displays = [0u32; 16];
                let mut count: u32 = 0;
                if CGGetActiveDisplayList(16, displays.as_mut_ptr(), &mut count) != 0 {
                    return None;
                }
                let count = (count as usize).min(displays.len());
                let mut bounds: Vec<CGRect> = displays[..count]
                    .iter()
                    .map(|d| CGDisplayBounds(*d))
                    .collect();
                if bounds.is_empty() {
                    // Fallback: the main display.
                    bounds.push(CGDisplayBounds(CGMainDisplayID()));
                }

                let key_layer = cf_key("kCGWindowLayer");
                let key_bounds = cf_key("kCGWindowBounds");
                let key_pid = cf_key("kCGWindowOwnerPID");
                let key_name = cf_key("kCGWindowOwnerName");
                let key_x = cf_key("X");
                let key_y = cf_key("Y");
                let key_w = cf_key("Width");
                let key_h = cf_key("Height");

                let list = CGWindowListCopyWindowInfo(LIST_OPTIONS, 0);
                if list.is_null() {
                    CFRelease(key_layer);
                    CFRelease(key_bounds);
                    CFRelease(key_pid);
                    CFRelease(key_name);
                    CFRelease(key_x);
                    CFRelease(key_y);
                    CFRelease(key_w);
                    CFRelease(key_h);
                    return None;
                }

                let mut result = None;
                let n = CFArrayGetCount(list);
                for i in 0..n {
                    let window = CFArrayGetValueAtIndex(list, i);
                    if window.is_null() {
                        continue;
                    }
                    // Layer 0 = normal application windows (no docks,
                    // menu bars, or screen-saver overlays).
                    let layer = CFDictionaryGetValue(window, key_layer);
                    if cf_i32(layer) != 0 {
                        continue;
                    }
                    let wb = CFDictionaryGetValue(window, key_bounds);
                    if wb.is_null() {
                        continue;
                    }
                    let x = cf_f64(CFDictionaryGetValue(wb, key_x));
                    let y = cf_f64(CFDictionaryGetValue(wb, key_y));
                    let w = cf_f64(CFDictionaryGetValue(wb, key_w));
                    let h = cf_f64(CFDictionaryGetValue(wb, key_h));
                    let covers = |b: &CGRect| {
                        x <= b.origin.x + TOL
                            && y <= b.origin.y + TOL
                            && x + w >= b.origin.x + b.size.width - TOL
                            && y + h >= b.origin.y + b.size.height - TOL
                    };
                    if !bounds.iter().any(covers) {
                        continue;
                    }
                    let pid = cf_i32(CFDictionaryGetValue(window, key_pid)) as u32;
                    let name = cf_string(CFDictionaryGetValue(window, key_name));
                    if is_excluded(&name, &self.excludes) {
                        continue;
                    }
                    result = Some(FullscreenApp { name, pid });
                    break;
                }

                CFRelease(list);
                CFRelease(key_layer);
                CFRelease(key_bounds);
                CFRelease(key_pid);
                CFRelease(key_name);
                CFRelease(key_x);
                CFRelease(key_y);
                CFRelease(key_w);
                CFRelease(key_h);
                result
            }
        }
    }
}

#[cfg(windows)]
// Windows SDK type names keep their canonical spelling (RECT, HWND, ...).
#[allow(clippy::upper_case_acronyms)]
mod platform {
    use super::{FullscreenApp, FullscreenDetector, is_excluded};
    use std::ffi::c_void;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct RECT {
        left: i32,
        top: i32,
        right: i32,
        bottom: i32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct MONITORINFO {
        cb_size: u32,
        rc_monitor: RECT,
        rc_work: RECT,
        dw_flags: u32,
    }

    type HWND = *mut c_void;
    type HMONITOR = *mut c_void;
    type HANDLE = *mut c_void;

    const MONITOR_DEFAULTTONEAREST: u32 = 2;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    /// Window-vs-monitor tolerance in pixels (reference script: 2).
    const TOL: i32 = 2;

    // Library directives belong on the extern BLOCK: a per-function
    // `#[link]` is ignored by the linker (and lints as an error under
    // `-D warnings`), which left the user32 symbols unresolved on MSVC.
    #[link(name = "user32")]
    unsafe extern "C" {
        fn EnumWindows(
            proc: Option<unsafe extern "C" fn(HWND, isize) -> i32>,
            lparam: isize,
        ) -> i32;
        fn IsWindowVisible(hwnd: HWND) -> i32;
        fn IsIconic(hwnd: HWND) -> i32;
        fn GetWindowRect(hwnd: HWND, rect: *mut RECT) -> i32;
        fn GetWindowThreadProcessId(hwnd: HWND, pid: *mut u32) -> u32;
        fn MonitorFromWindow(hwnd: HWND, flags: u32) -> HMONITOR;
        fn GetMonitorInfoA(monitor: HMONITOR, info: *mut MONITORINFO) -> i32;
        fn GetWindowTextW(hwnd: HWND, buf: *mut u16, max: i32) -> i32;
    }

    #[link(name = "kernel32")]
    unsafe extern "C" {
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> HANDLE;
        fn QueryFullProcessImageNameW(
            proc: HANDLE,
            flags: u32,
            name: *mut u16,
            size: *mut u32,
        ) -> i32;
        fn CloseHandle(obj: HANDLE) -> i32;
    }

    struct Collector {
        hits: Vec<HWND>,
    }

    /// Keep windows that are visible, not minimized, and cover their own
    /// monitor's full rect (maximized windows stop at the work area and
    /// therefore do not qualify).
    unsafe extern "C" fn collect(hwnd: HWND, lparam: isize) -> i32 {
        // SAFETY: lparam is the Collector pointer passed to EnumWindows;
        // the callback runs synchronously inside that call.
        let collector = unsafe { &mut *(lparam as *mut Collector) };
        if unsafe { IsWindowVisible(hwnd) } == 0 || unsafe { IsIconic(hwnd) } != 0 {
            return 1;
        }
        let mut rect = RECT::default();
        if unsafe { GetWindowRect(hwnd, &mut rect) } == 0 {
            return 1;
        }
        let monitor = unsafe { MonitorFromWindow(hwnd, MONITOR_DEFAULTTONEAREST) };
        let mut info = MONITORINFO {
            cb_size: std::mem::size_of::<MONITORINFO>() as u32,
            rc_monitor: RECT::default(),
            rc_work: RECT::default(),
            dw_flags: 0,
        };
        if unsafe { GetMonitorInfoA(monitor, &mut info) } == 0 {
            return 1;
        }
        let m = info.rc_monitor;
        let fullscreen = rect.left <= m.left + TOL
            && rect.top <= m.top + TOL
            && rect.right >= m.right - TOL
            && rect.bottom >= m.bottom - TOL;
        if fullscreen {
            collector.hits.push(hwnd);
        }
        1 // continue enumeration
    }

    pub struct Detector {
        excludes: Vec<String>,
    }

    impl Detector {
        pub fn new(excludes: Vec<String>) -> Self {
            Self { excludes }
        }
    }

    /// Process image base name (no extension) for a window's pid; falls
    /// back to the window title when the process cannot be queried.
    ///
    /// # Safety
    /// `hwnd` must be a valid window handle.
    unsafe fn window_process(hwnd: HWND) -> (String, u32) {
        let mut pid = 0u32;
        unsafe { GetWindowThreadProcessId(hwnd, &mut pid) };
        if pid == 0 {
            return (String::new(), 0);
        }
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return (String::new(), pid);
        }
        let mut buf = [0u16; 512];
        let mut len = buf.len() as u32;
        let mut name = String::new();
        if unsafe { QueryFullProcessImageNameW(handle, 0, buf.as_mut_ptr(), &mut len) } != 0 {
            let wide = &buf[..len as usize];
            name = String::from_utf16_lossy(wide);
            if let Some(pos) = name.rfind('\\') {
                name = name[pos + 1..].to_string();
            }
            if let Some(dot) = name.rfind('.') {
                name.truncate(dot);
            }
        }
        unsafe { CloseHandle(handle) };
        if name.is_empty() {
            // Title fallback: unmatchable against the exclude list, so it
            // counts as a game — better a false pause than a missed one.
            let mut tbuf = [0u16; 256];
            let tlen = unsafe { GetWindowTextW(hwnd, tbuf.as_mut_ptr(), 255) };
            if tlen > 0 {
                name = String::from_utf16_lossy(&tbuf[..tlen as usize]);
                name.truncate(64);
            }
        }
        (name, pid)
    }

    impl FullscreenDetector for Detector {
        fn name(&self) -> &'static str {
            "win32"
        }

        fn supported(&self) -> bool {
            true
        }

        fn detect(&self) -> Option<FullscreenApp> {
            let mut collector = Collector { hits: Vec::new() };
            // SAFETY: EnumWindows invokes `collect` synchronously with the
            // Collector pointer; both live on this stack frame.
            unsafe { EnumWindows(Some(collect), &mut collector as *mut Collector as isize) };
            for &hwnd in &collector.hits {
                let (name, pid) = unsafe { window_process(hwnd) };
                if name.is_empty() {
                    continue;
                }
                if is_excluded(&name, &self.excludes) {
                    continue;
                }
                return Some(FullscreenApp { name, pid });
            }
            None
        }
    }
}

#[cfg(all(feature = "fullscreen-x11", unix, not(target_os = "macos")))]
mod platform {
    use super::{FullscreenApp, FullscreenDetector, is_excluded};
    use std::ffi::{c_char, c_void};
    use std::sync::Mutex;

    type Display = *mut c_void;
    type Window = u64;
    type Atom = u64;

    /// Raw Xlib connection handle. Xlib connections are not thread-safe,
    /// but the Detector only dereferences this pointer while holding its
    /// own mutex. A raw pointer is not `Send`, so wrapping it in a newtype
    /// with a sound `Send` impl is what makes `Mutex<Option<DisplayPtr>>`
    /// `Sync` and satisfies the `FullscreenDetector: Send + Sync` bound.
    struct DisplayPtr(*mut c_void);

    // SAFETY: the pointer is only dereferenced under the Detector's mutex;
    // moving the wrapper across threads moves ownership of the mutex-guarded
    // handle, and two threads can never touch the connection at once.
    unsafe impl Send for DisplayPtr {}

    const ANY_PROPERTY: Atom = 0;

    #[link(name = "X11")]
    unsafe extern "C" {
        fn XOpenDisplay(name: *const c_char) -> Display;
        fn XCloseDisplay(dpy: Display) -> i32;
        fn XDefaultRootWindow(dpy: Display) -> Window;
        fn XInternAtom(dpy: Display, atom_name: *const c_char, only_if_exists: i32) -> Atom;
        #[allow(clippy::too_many_arguments)]
        fn XGetWindowProperty(
            dpy: Display,
            w: Window,
            property: Atom,
            long_offset: i64,
            long_length: u64,
            delete: i32,
            req_type: Atom,
            actual_type: *mut Atom,
            actual_format: *mut i32,
            nitems: *mut u64,
            bytes_after: *mut u64,
            prop: *mut *mut u8,
        ) -> i32;
        fn XFree(ptr: *mut c_void);
    }

    pub struct Detector {
        excludes: Vec<String>,
        /// Cached connection; reopened lazily if the X server restarted.
        display: Mutex<Option<DisplayPtr>>,
        supported: bool,
    }

    impl Detector {
        pub fn new(excludes: Vec<String>) -> Self {
            // Probe once at startup: no DISPLAY => detection unsupported.
            // SAFETY: XOpenDisplay(NULL) reads the environment and returns
            // null on failure; nothing else is in play at construction.
            let probe = unsafe { XOpenDisplay(std::ptr::null()) };
            let supported = !probe.is_null();
            if supported {
                // The watchdog reopens on demand; drop the probe connection.
                unsafe { XCloseDisplay(probe) };
            }
            Self {
                excludes,
                display: Mutex::new(None),
                supported,
            }
        }

        /// Read a 32-bit-format property as raw u64 values.
        ///
        /// # Safety
        /// `dpy` must be an open connection.
        unsafe fn read_u64s(dpy: Display, window: Window, prop: Atom) -> Vec<u64> {
            let mut actual_type: Atom = 0;
            let mut format: i32 = 0;
            let mut nitems: u64 = 0;
            let mut bytes_after: u64 = 0;
            let mut data: *mut u8 = std::ptr::null_mut();
            let status = unsafe {
                XGetWindowProperty(
                    dpy,
                    window,
                    prop,
                    0,
                    1024,
                    0,
                    ANY_PROPERTY,
                    &mut actual_type,
                    &mut format,
                    &mut nitems,
                    &mut bytes_after,
                    &mut data,
                )
            };
            if status != 0 || data.is_null() || format != 32 {
                if !data.is_null() {
                    unsafe { XFree(data.cast::<c_void>()) };
                }
                return Vec::new();
            }
            // SAFETY: on Success Xlib allocates `nitems` values of
            // `actual_format`/8 bytes each; format 32 => nitems u64s.
            let values =
                unsafe { std::slice::from_raw_parts(data.cast::<u64>(), nitems as usize) }.to_vec();
            unsafe { XFree(data.cast::<c_void>()) };
            values
        }

        /// Read a string property (UTF-8 `_NET_WM_NAME` or legacy `WM_NAME`).
        ///
        /// # Safety
        /// `dpy` must be an open connection.
        unsafe fn read_string(dpy: Display, window: Window, prop: Atom) -> String {
            let mut actual_type: Atom = 0;
            let mut format: i32 = 0;
            let mut nitems: u64 = 0;
            let mut bytes_after: u64 = 0;
            let mut data: *mut u8 = std::ptr::null_mut();
            let status = unsafe {
                XGetWindowProperty(
                    dpy,
                    window,
                    prop,
                    0,
                    1024,
                    0,
                    ANY_PROPERTY,
                    &mut actual_type,
                    &mut format,
                    &mut nitems,
                    &mut bytes_after,
                    &mut data,
                )
            };
            if status != 0 || data.is_null() {
                return String::new();
            }
            // SAFETY: Xlib allocated `nitems` bytes for the property value.
            let bytes = unsafe { std::slice::from_raw_parts(data, nitems as usize) }.to_vec();
            unsafe { XFree(data.cast::<c_void>()) };
            String::from_utf8_lossy(&bytes).into_owned()
        }
    }

    impl FullscreenDetector for Detector {
        fn name(&self) -> &'static str {
            "x11"
        }

        fn supported(&self) -> bool {
            self.supported
        }

        fn detect(&self) -> Option<FullscreenApp> {
            if !self.supported {
                return None;
            }
            // SAFETY: Xlib calls below use the cached (or freshly opened)
            // display pointer; property buffers are freed on every path.
            let mut guard = self.display.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                // SAFETY: XOpenDisplay(NULL) reads the environment and
                // returns null on failure; nothing else is in play here.
                let ptr = unsafe { XOpenDisplay(std::ptr::null()) };
                *guard = if ptr.is_null() {
                    None
                } else {
                    Some(DisplayPtr(ptr))
                };
            }
            let dpy = match *guard {
                Some(DisplayPtr(dpy)) if !dpy.is_null() => dpy,
                _ => return None,
            };

            let root = unsafe { XDefaultRootWindow(dpy) };
            let active_atom =
                unsafe { XInternAtom(dpy, b"_NET_ACTIVE_WINDOW\0".as_ptr() as *const c_char, 0) };
            let active = unsafe { Self::read_u64s(dpy, root, active_atom) };
            let window = match active.first().copied() {
                Some(w) if w != 0 => w,
                _ => return None,
            };

            let state_atom =
                unsafe { XInternAtom(dpy, b"_NET_WM_STATE\0".as_ptr() as *const c_char, 0) };
            let fullscreen_atom = unsafe {
                XInternAtom(
                    dpy,
                    b"_NET_WM_STATE_FULLSCREEN\0".as_ptr() as *const c_char,
                    0,
                )
            };
            let states = unsafe { Self::read_u64s(dpy, window, state_atom) };
            if !states.contains(&fullscreen_atom) {
                return None;
            }

            let pid_atom =
                unsafe { XInternAtom(dpy, b"_NET_WM_PID\0".as_ptr() as *const c_char, 0) };
            let pids = unsafe { Self::read_u64s(dpy, window, pid_atom) };
            let pid = pids.first().copied().unwrap_or(0) as u32;

            // Process name from /proc (matches the exclude list shape);
            // window title as a last resort.
            let mut name = String::new();
            if pid > 0 {
                if let Ok(comm) = std::fs::read_to_string(format!("/proc/{pid}/comm")) {
                    name = comm.trim().to_string();
                }
            }
            if name.is_empty() {
                let name_atom =
                    unsafe { XInternAtom(dpy, b"_NET_WM_NAME\0".as_ptr() as *const c_char, 0) };
                name = unsafe { Self::read_string(dpy, window, name_atom) };
                if name.is_empty() {
                    let wm_name =
                        unsafe { XInternAtom(dpy, b"WM_NAME\0".as_ptr() as *const c_char, 0) };
                    name = unsafe { Self::read_string(dpy, window, wm_name) };
                }
            }
            if is_excluded(&name, &self.excludes) {
                return None;
            }
            Some(FullscreenApp { name, pid })
        }
    }
}

/// Platforms without a detector (e.g. Linux without `fullscreen-x11`):
/// the watchdog disables itself with a warning.
#[cfg(not(any(
    target_os = "macos",
    windows,
    all(feature = "fullscreen-x11", unix, not(target_os = "macos"))
)))]
mod platform {
    pub struct Detector {
        #[allow(dead_code)]
        excludes: Vec<String>,
    }

    impl Detector {
        pub fn new(excludes: Vec<String>) -> Self {
            Self { excludes }
        }
    }

    impl super::FullscreenDetector for Detector {
        fn name(&self) -> &'static str {
            "unsupported"
        }

        fn supported(&self) -> bool {
            false
        }

        fn detect(&self) -> Option<super::FullscreenApp> {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn normalize_matches_across_naming_styles() {
        assert_eq!(normalize_name("Google Chrome"), "googlechrome");
        assert_eq!(normalize_name("google-chrome"), "googlechrome");
        assert_eq!(normalize_name("GOOGLE_CHROME"), "googlechrome");
        assert_eq!(normalize_name("Video.UI"), normalize_name("video ui"));
    }

    #[test]
    fn exclusion_is_exact_after_normalization() {
        let excludes: Vec<String> = ["chrome", "vlc", "Video.UI"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert!(is_excluded("Chrome", &excludes));
        assert!(is_excluded("vlc", &excludes));
        assert!(is_excluded("Video.UI", &excludes));
        // Prefix/suffix lookalikes do NOT match (predictable semantics).
        assert!(!is_excluded("chromedriver", &excludes));
        assert!(!is_excluded("vlc-player", &excludes));
        assert!(!is_excluded("", &excludes));
    }

    #[test]
    fn gate_pauses_after_stable_fullscreen_and_resumes_after_stable_absence() {
        // stable 3s @ 500ms poll => 6 ticks.
        let mut gate = FullscreenGate::new(Duration::from_secs(3), Duration::from_millis(500));
        let app = || FullscreenApp {
            name: "game".into(),
            pid: 42,
        };

        // Transient blips never pause.
        for _ in 0..5 {
            assert_eq!(gate.update(Some(&app())), None);
        }
        assert_eq!(gate.update(Some(&app())), Some(GateEvent::Pause));
        assert!(gate.paused());
        assert_eq!(gate.current().map(|a| a.name.as_str()), Some("game"));

        // Still fullscreen: no repeated events.
        assert_eq!(gate.update(Some(&app())), None);

        // Transient absence does not resume.
        for _ in 0..5 {
            assert_eq!(gate.update(None), None);
        }
        assert_eq!(gate.update(None), Some(GateEvent::Resume));
        assert!(!gate.paused());

        // Nothing to resume from when never paused.
        assert_eq!(gate.update(None), None);
    }

    #[test]
    fn gate_switching_apps_stays_paused() {
        // stable 100ms @ 50ms poll => 2 ticks per transition.
        let mut gate = FullscreenGate::new(Duration::from_millis(100), Duration::from_millis(50));
        let a = FullscreenApp {
            name: "game-a".into(),
            pid: 1,
        };
        let b = FullscreenApp {
            name: "game-b".into(),
            pid: 2,
        };
        assert_eq!(gate.update(Some(&a)), None);
        assert_eq!(gate.update(Some(&a)), Some(GateEvent::Pause));
        // game-a closes, game-b opens within the absence window: no resume.
        assert_eq!(gate.update(None), None);
        assert_eq!(gate.update(Some(&b)), None);
        assert!(gate.paused());
        assert_eq!(gate.current().map(|a| a.name.as_str()), Some("game-b"));
        // Sustained absence after the switch resumes normally.
        assert_eq!(gate.update(None), None);
        assert_eq!(gate.update(None), Some(GateEvent::Resume));
    }

    /// Fake detector: scripted sequence of Some/None results, one per poll.
    struct FakeDetector {
        script: Vec<Option<FullscreenApp>>,
        calls: AtomicUsize,
    }

    impl FakeDetector {
        fn new(script: Vec<Option<FullscreenApp>>) -> Self {
            Self {
                script,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl FullscreenDetector for FakeDetector {
        fn name(&self) -> &'static str {
            "fake"
        }
        fn supported(&self) -> bool {
            true
        }
        fn detect(&self) -> Option<FullscreenApp> {
            let i = self.calls.fetch_add(1, Ordering::SeqCst);
            self.script.get(i).cloned().flatten()
        }
    }

    fn fullscreen_cfg(poll_ms: u64, stable_ms: u64) -> FullscreenConfig {
        FullscreenConfig {
            enabled: true,
            poll_interval: Duration::from_millis(poll_ms),
            stable: Duration::from_millis(stable_ms),
            exclude_processes: Vec::new(),
        }
    }

    /// End-to-end: the watchdog pauses managed backends when a fullscreen
    /// app appears and resumes them when it goes away.
    #[cfg(unix)]
    #[tokio::test]
    async fn watchdog_pauses_and_resumes_managed_backends() {
        use crate::config::RawConfig;
        use crate::monitor::NodeStates;
        use crate::process::ProcessState;
        use crate::scheduler;

        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "sleep 30"]
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        let raw: RawConfig = serde_yaml_ng::from_str(y).unwrap();
        let cfg = Arc::new(raw.validate().unwrap());
        let shutdown = CancellationToken::new();
        let ids: Vec<String> = cfg.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        let (sched, sched_join) = scheduler::spawn(
            cfg.clone(),
            states.clone(),
            None,
            shutdown.clone(),
            Duration::from_millis(100),
        );
        let pm = ProcessManager::new(&cfg, states.clone(), sched.clone(), shutdown.clone());
        pm.autostart().await;

        // 50ms poll, 100ms stable => 2 ticks per transition.
        let config = fullscreen_cfg(50, 100);
        let game = || {
            Some(FullscreenApp {
                name: "game".into(),
                pid: 7,
            })
        };
        // 4 polls fullscreen (pause at tick 2), then 4 polls absent
        // (resume at tick 2), then a few idle polls.
        let script: Vec<Option<FullscreenApp>> = (0..4)
            .map(|_| game())
            .chain((0..4).map(|_| None))
            .chain((0..4).map(|_| None))
            .collect();
        let detector = FakeDetector::new(script);
        let handle = spawn_watchdog_with(pm.clone(), &config, shutdown.clone(), Box::new(detector))
            .expect("fake detector is supported");

        // Wait for the pause to land: backend suspended + stopped.
        let stopped = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let info = pm.status().await.into_iter().next();
                if let Some(i) = info
                    && i.state == ProcessState::Stopped
                    && states.is_suspended("b1").await
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(stopped.is_ok(), "watchdog did not pause the backend");

        // Wait for the resume to land: backend running again, not suspended.
        let resumed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let info = pm.status().await.into_iter().next();
                if let Some(i) = info
                    && matches!(i.state, ProcessState::Running { .. })
                    && !states.is_suspended("b1").await
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(resumed.is_ok(), "watchdog did not resume the backend");

        shutdown.cancel();
        handle.abort();
        sched_join.abort();
    }
}
