//! Vercel startup checks for both entry points.

#![cfg(unix)]

use std::{fs, process::Command};

#[test]
fn vercel_requires_a_proxy_key_and_does_not_load_dotenv() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join(".env"))?;
    for (executable, args) in [
        (env!("CARGO_BIN_EXE_modx"), &["vercel"][..]),
        (env!("CARGO_BIN_EXE_bridge"), &[][..]),
    ] {
        let output = Command::new(executable)
            .current_dir(dir.path())
            .env_remove("MODX_PROXY_TOKEN")
            .args(args)
            .output()?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr)?;
        assert!(
            error.contains("MODX_PROXY_TOKEN is required"),
            "unexpected startup error: {error}"
        );
    }
    Ok(())
}
