//! Every panic in the process, recorded so the driver can fail the step it happened in.
//!
//! A node's Raft loop runs in a spawned task. When it panics, the runtime catches the panic and
//! the node just stops; no check sees a stopped node as a broken rule. Without this record the
//! run would go on, and the panic would show only when the cluster stops, without its seed.
//!
//! The record is per process, and nextest runs each test in its own process, so a panic in
//! another test is never counted here.

use std::sync::Mutex;
use std::sync::OnceLock;

static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Starts recording panics. Only the first call installs the hook; the hook it replaces still
/// runs, so every panic is printed as before.
pub fn record() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let thread = std::thread::current().name().unwrap_or("unnamed").to_string();
            lock().push(format!("thread '{thread}' {info}"));
            previous(info);
        }));
    });
}

/// How many panics have been recorded so far.
pub fn count() -> usize {
    lock().len()
}

/// The panics recorded after the first `seen`.
pub fn since(seen: usize) -> Vec<String> {
    lock().get(seen..).unwrap_or_default().to_vec()
}

/// A panic while the lock is held must not hide every later panic.
fn lock() -> std::sync::MutexGuard<'static, Vec<String>> {
    PANICS.lock().unwrap_or_else(|e| e.into_inner())
}
