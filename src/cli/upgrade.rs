use anyhow::{Context, Result};
use std::env;
use std::fs;
use std::path::Path;
use std::process::Command;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

pub fn run() -> Result<()> {
    let os = detect_os()?;
    let arch = detect_arch()?;
    let asset = format!("tidx-{os}-{arch}");
    let url = format!("https://github.com/tempoxyz/tidx/releases/download/latest/{asset}");

    println!("Updating tidx...");
    println!("Downloading from {url}...");

    let current_exe = env::current_exe().context("Failed to get current executable path")?;
    // Resolve symlinks so the real binary is replaced, not a link pointing to it.
    let current_exe = fs::canonicalize(&current_exe).with_context(|| {
        format!(
            "Failed to resolve executable path {}",
            current_exe.display()
        )
    })?;
    // Download next to the executable and rename it into place, so the
    // running binary is never written to and a broken download replaces nothing.
    let download = current_exe.with_extension("download");

    let output = Command::new("curl")
        .args(["-fsSL", &url, "-o"])
        .arg(&download)
        .output()
        .context("Failed to download update")?;

    if !output.status.success() {
        let _ = fs::remove_file(&download);
        anyhow::bail!(
            "Failed to download update: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let version = install(&download, &current_exe)?;
    println!("Updated tidx successfully!");
    print!("{version}");

    Ok(())
}

/// Makes `download` executable, checks that `download --version` succeeds and
/// renames it over `target`. Returns the version output. On failure the
/// download is removed and `target` is left unchanged.
fn install(download: &Path, target: &Path) -> Result<String> {
    let result = verify(download).and_then(|version| {
        fs::rename(download, target)
            .with_context(|| format!("Failed to replace {}", target.display()))?;
        Ok(version)
    });
    if result.is_err() {
        let _ = fs::remove_file(download);
    }
    result
}

fn verify(download: &Path) -> Result<String> {
    #[cfg(unix)]
    fs::set_permissions(download, fs::Permissions::from_mode(0o755))
        .context("Failed to set executable permissions")?;

    let output = Command::new(download)
        .arg("--version")
        .output()
        .context("Failed to run the downloaded binary")?;
    if !output.status.success() {
        anyhow::bail!(
            "The downloaded binary failed to run ({}); keeping the current version: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn detect_os() -> Result<&'static str> {
    match env::consts::OS {
        "linux" => Ok("linux"),
        "macos" => Ok("darwin"),
        os => anyhow::bail!("Unsupported OS: {os}"),
    }
}

fn detect_arch() -> Result<&'static str> {
    match env::consts::ARCH {
        "x86_64" => Ok("amd64"),
        "aarch64" => Ok("arm64"),
        arch => anyhow::bail!("Unsupported architecture: {arch}"),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        fs::write(
            &path,
            format!(
                "#!/bin/sh
{body}
"
            ),
        )
        .unwrap();
        path
    }

    #[test]
    fn install_replaces_target_only_when_the_download_runs() {
        let dir = env::temp_dir().join(format!("tidx-upgrade-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let target = script(&dir, "tidx", "echo 'tidx 0.0.1'");

        let broken = script(
            &dir,
            "broken.download",
            "echo 'cannot start' >&2
exit 3",
        );
        let err = install(&broken, &target).unwrap_err().to_string();
        assert!(
            err.contains("exit status: 3") && err.contains("cannot start"),
            "{err}"
        );
        assert!(!broken.exists(), "failed download was not removed");
        assert!(fs::read_to_string(&target).unwrap().contains("tidx 0.0.1"));

        let good = script(&dir, "good.download", "echo 'tidx 9.9.9'");
        assert_eq!(
            install(&good, &target).unwrap(),
            "tidx 9.9.9
"
        );
        assert!(!good.exists());
        let output = Command::new(&target).arg("--version").output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "tidx 9.9.9
"
        );

        fs::remove_dir_all(&dir).ok();
    }
}
