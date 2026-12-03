use std::{
    env,
    path::Path,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

fn git_bytes(args: &[&str]) -> Option<Vec<u8>> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(output.stdout)
}

fn git(args: &[&str]) -> Option<String> {
    String::from_utf8(git_bytes(args)?)
        .ok()
        .map(|value| value.trim().to_owned())
}

fn utc_timestamp(seconds: u64) -> String {
    // Gregorian civil date from days since the Unix epoch, entirely at build time.
    let days = (seconds / 86_400) as i64 + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = month_index + if month_index < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    let hour = seconds % 86_400 / 3_600;
    let minute = seconds % 3_600 / 60;
    let second = seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn watch_git_path(name: &str) {
    if let Some(path) = git(&["rev-parse", "--git-path", name]) {
        println!("cargo:rerun-if-changed={path}");
    }
}

fn main() {
    // Include direct paths for ordinary checkouts, and resolved paths for worktrees.
    for path in [".git/HEAD", ".git/logs/HEAD", ".git/index"] {
        if Path::new(path).exists() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    for name in ["HEAD", "logs/HEAD", "index"] {
        watch_git_path(name);
    }
    if let Some(reference) = git(&["symbolic-ref", "--quiet", "HEAD"]) {
        watch_git_path(&reference);
    }
    // Refresh dirty state when inputs change without requiring a new commit.
    // Git's tracked-file list excludes target/, node_modules/ and local artifacts.
    if let Some(files) = git_bytes(&["ls-files", "-z"]) {
        for path in files.split(|byte| *byte == 0) {
            if let Ok(path) = std::str::from_utf8(path) {
                if !path.is_empty() && Path::new(path).exists() {
                    println!("cargo:rerun-if-changed={path}");
                }
            }
        }
    }
    println!("cargo:rerun-if-changed=build.rs");

    let short = git(&["rev-parse", "--short=12", "HEAD"]);
    let full = git(&["rev-parse", "HEAD"]);
    let (short, full) = match (short, full) {
        (Some(short), Some(full))
            if short.len() >= 12
                && matches!(full.len(), 40 | 64)
                && full.starts_with(&short)
                && full.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            (short, full)
        }
        _ => ("unknown".to_owned(), "unknown".to_owned()),
    };
    // Failure is conservatively dirty; an unavailable Git executable is not clean evidence.
    let dirty = git(&["status", "--porcelain"])
        .map(|status| !status.is_empty())
        .unwrap_or(true);
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let profile = if env::var("PROFILE").as_deref() == Ok("release") {
        "release"
    } else {
        "debug"
    };
    let target = env::var("TARGET").unwrap_or_else(|_| "unknown".to_owned());
    println!("cargo:rustc-env=RUDIS_GIT_SHA={short}");
    println!("cargo:rustc-env=RUDIS_GIT_SHA_FULL={full}");
    println!("cargo:rustc-env=RUDIS_GIT_DIRTY={dirty}");
    println!(
        "cargo:rustc-env=RUDIS_BUILD_TIMESTAMP={}",
        utc_timestamp(seconds)
    );
    println!("cargo:rustc-env=RUDIS_BUILD_PROFILE={profile}");
    println!("cargo:rustc-env=RUDIS_BUILD_TARGET={target}");
}
