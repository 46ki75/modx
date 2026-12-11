//! Startup validation for filesystem-free sign-in.

#![cfg(unix)]

use std::{fs::File, process::Command};

#[test]
fn login_requires_an_environment_host_id_without_accessing_home() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    // A file cannot contain the old config directory. This also prevents the old
    // implementation from continuing to the live OAuth endpoint in this test.
    let blocked_home = dir.path().join("not-a-directory");
    File::create(&blocked_home)?;
    let output = Command::new(env!("CARGO_BIN_EXE_modx"))
        .current_dir(dir.path())
        .env("HOME", &blocked_home)
        .env("XDG_CONFIG_HOME", &blocked_home)
        .env_remove("MODX_HOST_ID")
        .arg("login")
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr)?;
    assert!(
        error.contains("Set MODX_HOST_ID"),
        "unexpected startup error: {error}"
    );
    Ok(())
}
