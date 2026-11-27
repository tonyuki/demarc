//! Bakes the source revision into `demarc_build_info{git_sha}`. `DEMARC_GIT_SHA` set in the
//! build environment wins (for builds without `.git`, such as a Docker context); otherwise
//! `git rev-parse`. With neither, the variable stays unset and the label reads `unknown`.
//!
//! Rerun triggers name only files that exist: Cargo treats a missing `rerun-if-changed`
//! path as always changed, which would rebuild the crate on every compile.
use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DEMARC_GIT_SHA");
    if std::env::var_os("DEMARC_GIT_SHA").is_some_and(|v| !v.is_empty()) {
        return; // already in rustc's environment, so `option_env!` sees it
    }
    let Some(sha) = git(&["rev-parse", "--short=12", "HEAD"]) else {
        return;
    };
    println!("cargo:rustc-env=DEMARC_GIT_SHA={sha}");

    // HEAD changes on checkout; a commit moves the branch ref (a loose file, or
    // packed-refs after `git gc`). `--git-path` resolves both for linked worktrees too.
    let mut watch = vec!["HEAD".to_string(), "packed-refs".to_string()];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watch.push(branch);
    }
    for name in watch {
        if let Some(path) = git(&["rev-parse", "--git-path", &name]) {
            if Path::new(&path).exists() {
                println!("cargo:rerun-if-changed={path}");
            }
        }
    }
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (out.status.success() && !s.is_empty()).then_some(s)
}
