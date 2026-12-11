//! Startup checks for the Redis import command.

#![cfg(unix)]

use std::{
    io::Write,
    process::{Command, Stdio},
};

use anyhow::Context;

#[test]
fn redis_requires_a_refresh_token_in_piped_credentials() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_modx"))
        .current_dir(dir.path())
        .env("REDIS_URL", "redis://127.0.0.1:0")
        .arg("redis")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .context("missing command stdin")?
        .write_all(br#"{"client_id":"oaiapp_test","access_token":"synthetic-access"}"#)?;
    let output = child.wait_with_output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr)?;
    assert!(error.contains("Expected credential JSON with client_id and refresh_token"));
    assert!(!error.contains("synthetic-access"));
    Ok(())
}
