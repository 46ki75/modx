//! Native Vercel Functions entry point for the inference proxy.

#[cfg(unix)]
use std::net::IpAddr;
use std::process::ExitCode;

#[cfg(unix)]
use anyhow::{Context, Result};
#[cfg(unix)]
use axum::http::HeaderMap;
#[cfg(unix)]
use modx::{InferenceProxy, RefreshSpawner};
#[cfg(unix)]
use tower::ServiceBuilder;
#[cfg(unix)]
use vercel_runtime::{AppState, axum::VercelLayer};

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "modx=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    match serve().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("modx: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn source_ip(headers: &HeaderMap) -> Option<IpAddr> {
    let mut values = headers.get_all("x-vercel-forwarded-for").iter();
    let (Some(ip), None) = (values.next(), values.next()) else {
        return None;
    };
    ip.to_str().ok()?.parse().ok()
}

#[cfg(unix)]
async fn serve() -> Result<()> {
    let proxy = InferenceProxy::from_env().await?;
    let service = ServiceBuilder::new()
        .map_request(
            |(state, mut request): (AppState, vercel_runtime::Request)| {
                if let Some(ip) = source_ip(request.headers()) {
                    request.extensions_mut().insert(ip);
                }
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

#[cfg(all(test, unix))]
#[test]
fn accepts_only_a_single_vercel_ip() -> Result<()> {
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", "192.0.2.1".parse()?);
    assert_eq!(source_ip(&headers), None);
    for value in ["192.0.2.2", "2001:db8::1"] {
        headers.insert("x-vercel-forwarded-for", value.parse()?);
        assert_eq!(source_ip(&headers), Some(value.parse()?));
    }
    headers.append("x-vercel-forwarded-for", "192.0.2.3".parse()?);
    assert_eq!(source_ip(&headers), None);
    headers.insert("x-vercel-forwarded-for", "192.0.2.1, 192.0.2.2".parse()?);
    assert_eq!(source_ip(&headers), None);
    Ok(())
}

#[cfg(not(unix))]
fn main() -> ExitCode {
    eprintln!("modx: the Vercel adapter requires a Unix host");
    ExitCode::FAILURE
}
