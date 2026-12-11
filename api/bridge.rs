//! Native Vercel Functions entry point for the inference proxy.

use std::process::ExitCode;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match modx::serve_vercel().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("modx: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> ExitCode {
    eprintln!("modx: the Vercel adapter requires a Unix host");
    ExitCode::FAILURE
}
