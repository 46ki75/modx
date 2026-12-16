//! Startup checks for the local inference server.

#![cfg(unix)]

use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    process::Command,
};

const MANUAL: (&str, &str) = ("MODX_ACCESS_TOKEN", "synthetic-upstream-token");
const INVALID_URL: &str = "https://not-a-redis-url.invalid";
const URL_ERROR: &str = "REDIS_URL must be a redis:// or rediss:// URL";

#[test]
fn serve_exits_before_binding_without_proxy_api_key() -> anyhow::Result<()> {
    assert_startup_fails(&[], &[MANUAL], "MODX_PROXY_TOKEN is required")
}

#[test]
fn serve_rejects_disabling_client_auth_on_a_wildcard_address() -> anyhow::Result<()> {
    assert_startup_fails(
        &["--address", "0.0.0.0", "--dangerously-disable-client-auth"],
        &[MANUAL],
        "--dangerously-disable-client-auth requires a loopback address",
    )
}

#[test]
fn standalone_serve_uses_redis_url() -> anyhow::Result<()> {
    assert_startup_fails(
        &[],
        &[
            ("MODX_PROXY_TOKEN", "synthetic-proxy-key-0123456789abcdef"),
            ("REDIS_URL", INVALID_URL),
        ],
        URL_ERROR,
    )
}

#[test]
fn shared_history_requires_a_redis_url_even_with_a_manual_token() -> anyhow::Result<()> {
    let args = &["--dangerously-disable-client-auth"];
    let shared = ("MODX_HISTORY_USE_SHARED_REDIS", "true");
    assert_startup_fails(args, &[MANUAL, shared], "REDIS_URL or KV_URL")?;
    assert_startup_fails(args, &[MANUAL, shared, ("KV_URL", INVALID_URL)], URL_ERROR)
}

fn assert_startup_fails(
    args: &[&str],
    settings: &[(&str, &str)],
    expected_error: &str,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    // An unusable .env must not affect a command configured by its process environment.
    fs::create_dir(dir.path().join(".env"))?;
    // An unavailable port makes this test fail promptly even if serve tries to bind.
    let occupied = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = occupied.local_addr()?.port().to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_modx"))
        .current_dir(dir.path())
        .env_clear()
        .envs(settings.iter().copied())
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
