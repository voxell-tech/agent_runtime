//! The Claude program pi runs a plan's calls in, and where it keeps
//! the plan's sign-in, for a host that signs in outside pi.

use std::path::{Path, PathBuf};

/// The folder pi's Claude program keeps its sign-in in, for the store
/// `store`: `claude` beside it.
pub fn claude_folder(store: &Path) -> PathBuf {
    store.parent().unwrap_or(Path::new(".")).join("claude")
}

/// The Claude program installed with pi in the folder `pi`, as the
/// Agent SDK's package for this machine ships it.
pub fn claude_program(pi: &Path) -> Option<PathBuf> {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        other => other,
    };
    let file = if cfg!(windows) {
        "claude.exe"
    } else {
        "claude"
    };
    let package = format!("claude-agent-sdk-{os}-{arch}");
    [package.clone(), format!("{package}-musl")]
        .into_iter()
        .map(|package| {
            pi.join("node_modules/@anthropic-ai")
                .join(package)
                .join(file)
        })
        .find(|program| program.is_file())
}
