//! Startup checks for the local inference server.

#![cfg(unix)]

use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    process::Command,
};

#[test]
fn serve_exits_before_binding_without_proxy_api_key() -> anyhow::Result<()> {
    assert_startup_fails(&[], "MODX_PROXY_TOKEN is required")
}

#[test]
fn serve_rejects_disabling_client_auth_on_a_wildcard_address() -> anyhow::Result<()> {
    assert_startup_fails(
        &["--address", "0.0.0.0", "--dangerously-disable-client-auth"],
        "--dangerously-disable-client-auth requires a loopback address",
    )
}

#[test]
fn standalone_serve_uses_redis_url() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let output = Command::new(env!("CARGO_BIN_EXE_modx"))
        .current_dir(dir.path())
        .env_remove("MODX_ACCESS_TOKEN")
        .env_remove("KV_URL")
        .env("MODX_PROXY_TOKEN", "synthetic-proxy-key-0123456789abcdef")
        .env("REDIS_URL", "https://not-a-redis-url.invalid")
        .arg("serve")
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8(output.stderr)?;
    assert!(
        error.contains("REDIS_URL must be a redis:// or rediss:// URL"),
        "unexpected startup error: {error}"
    );
    Ok(())
}

fn assert_startup_fails(args: &[&str], expected_error: &str) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    // An unusable .env must not affect a command configured by its process environment.
    fs::create_dir(dir.path().join(".env"))?;
    // An unavailable port makes this test fail promptly even if serve tries to bind.
    let occupied = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = occupied.local_addr()?.port().to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_modx"))
        .current_dir(dir.path())
        .env_remove("MODX_PROXY_TOKEN")
        .env("MODX_ACCESS_TOKEN", "synthetic-upstream-token")
        .args(["serve", "--port", &port])
        .args(args)
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr)?;
    assert!(
        error.contains(expected_error),
        "unexpected startup error: {error}"
    );
    assert!(!error.contains("Cannot listen"));
    Ok(())
}
