//! Native Vercel Functions entry point for the inference proxy.

use std::process::ExitCode;

#[cfg(unix)]
use anyhow::{Context, Result};
#[cfg(unix)]
use modx::{InferenceProxy, RefreshSpawner};
#[cfg(unix)]
use tower::ServiceBuilder;
#[cfg(unix)]
use vercel_runtime::{AppState, axum::VercelLayer};

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match serve().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("modx: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
async fn serve() -> Result<()> {
    let proxy = InferenceProxy::from_env().await?;
    let service = ServiceBuilder::new()
        .map_request(
            |(state, mut request): (AppState, vercel_runtime::Request)| {
                // Preserve the invocation lifetime when VercelLayer converts the request.
                let invocation = state.clone();
                request
                    .extensions_mut()
                    .insert(RefreshSpawner::new(move |task| invocation.wait_until(task)));
                (state, request)
            },
        )
        .layer(VercelLayer::new())
        .service(proxy.router());
    let result = vercel_runtime::run(service)
        .await
        .map_err(anyhow::Error::from_boxed)
        .context("Vercel runtime failed");
    proxy.close().await?;
    result
}

#[cfg(not(unix))]
fn main() -> ExitCode {
    eprintln!("modx: the Vercel adapter requires a Unix host");
    ExitCode::FAILURE
}
