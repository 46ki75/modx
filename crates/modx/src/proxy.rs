//! A single-user streaming Responses proxy over HTTP.

use std::{
    convert::Infallible,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{ConnectInfo, FromRequestParts, Request, State, rejection::JsonRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use subtle::ConstantTimeEq;
use tokio::signal::unix::{SignalKind, signal};
use url::Url;

pub use auth::seed_redis;
use auth::{Authorization, Failure, PROXY_TOKEN};

const PATH: &str = "/v1/responses";
const REQUEST_ID: &str = "x-request-id";

mod auth;
mod chat;
mod history;
mod input;
mod messages;
mod output;
mod redis_store;
#[cfg(test)]
mod tests;

struct Proxy {
    http: reqwest::Client,
    upstream: Url,
    authorization: Authorization,
    history: Option<history::Store>,
}

impl Proxy {
    fn new(authorization: Authorization, history: Option<history::Store>) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(120))
                .build()
                .context("Cannot initialize the Responses HTTP client")?,
            upstream: Url::parse(&format!("{}/responses", super::RESOURCE))?,
            authorization,
            history,
        })
    }
}

/// Schedules refresh work independently of the lifetime of the client request.
///
/// Hosts can put this in a request extension. Without one, the proxy uses Tokio.
#[derive(Clone)]
pub struct RefreshSpawner(Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>);

impl RefreshSpawner {
    /// Wraps a scheduler that starts the task and keeps it alive after a disconnect.
    pub fn new(spawn: impl Fn(BoxFuture<'static, ()>) + Send + Sync + 'static) -> Self {
        Self(Arc::new(spawn))
    }

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        (self.0)(Box::pin(task));
    }
}

/// The proxy router and its shared OAuth state.
pub struct InferenceProxy {
    router: Router,
    authorization: Authorization,
}

impl InferenceProxy {
    /// Loads settings from the environment and requires a downstream API key.
    pub async fn from_env() -> Result<Self> {
        Self::configured(false).await
    }

    async fn configured(disable_client_auth: bool) -> Result<Self> {
        let mut settings = auth::load_process_settings(&history::SETTINGS)?;
        let token = settings.remove(PROXY_TOKEN);
        let client_auth = if disable_client_auth {
            ClientAuth::LoopbackWithoutKey
        } else {
            ClientAuth::ApiKey(ProxyKey::new(token)?)
        };
        let history = history::Store::from_settings(&settings, &client_auth)?;
        let proxy = Proxy::new(Authorization::from_settings(settings).await?, history)?;
        let authorization = proxy.authorization.clone();
        Ok(Self {
            router: router(proxy, client_auth),
            authorization,
        })
    }

    /// Returns a router sharing this instance's token cache and refresh state.
    ///
    /// Invocation logs use `ConnectInfo<SocketAddr>` or, if absent, an `IpAddr`
    /// request extension supplied by a trusted host.
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    /// Lets an in-flight token rotation finish before the host runtime stops.
    pub async fn close(&self) -> Result<()> {
        self.authorization.close().await
    }
}

/// Serves the inference proxy as a standalone HTTP server.
pub async fn serve(address: SocketAddr, disable_client_auth: bool) -> Result<()> {
    ensure!(
        !disable_client_auth || address.ip().is_loopback(),
        "--dangerously-disable-client-auth requires a loopback address"
    );
    let proxy = InferenceProxy::configured(disable_client_auth).await?;
    let mut interrupt =
        signal(SignalKind::interrupt()).context("Cannot register SIGINT handler")?;
    let mut terminate =
        signal(SignalKind::terminate()).context("Cannot register SIGTERM handler")?;
    let listener = super::bind_tcp(address).await?;
    if disable_client_auth {
        eprintln!(
            "Warning: Client authentication is disabled. Other local processes can use this proxy."
        );
    } else if !address.ip().is_loopback() {
        eprintln!(
            "Non-loopback HTTP is unencrypted. Use a TLS proxy or tunnel on untrusted networks."
        );
    }
    let bound = listener.local_addr()?;
    eprintln!("Serving POST http://{bound}{PATH}");
    eprintln!("Serving POST http://{bound}{}", chat::PATH);
    eprintln!("Serving POST http://{bound}{}", messages::PATH);
    let service = proxy
        .router()
        .into_make_service_with_connect_info::<SocketAddr>();
    let result = tokio::select! {
        result = axum::serve(listener, service) => result.context("Responses server failed"),
        _ = interrupt.recv() => Ok(()),
        _ = terminate.recv() => Ok(()),
    };
    proxy.close().await?;
    result
}

#[derive(Clone)]
enum ClientAuth {
    ApiKey(ProxyKey),
    LoopbackWithoutKey,
}

#[derive(Clone)]
struct ProxyKey(HeaderValue);

impl ProxyKey {
    fn new(token: Option<String>) -> Result<Self> {
        let token = token.context(
            "MODX_PROXY_TOKEN is required; set a separate proxy API key in the process environment",
        )?;
        ensure!(
            token.len() >= 32 && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "MODX_PROXY_TOKEN must be at least 32 printable ASCII characters without spaces"
        );
        let mut token = HeaderValue::from_str(&token).context("Invalid MODX_PROXY_TOKEN")?;
        token.set_sensitive(true);
        Ok(Self(token))
    }

    fn authorizes(&self, headers: &HeaderMap, messages: bool) -> bool {
        if messages && let Some(key) = headers.get("x-api-key") {
            return bool::from(key.as_bytes().ct_eq(self.0.as_bytes()));
        }
        headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .is_some_and(|(scheme, token)| {
                scheme.eq_ignore_ascii_case("Bearer")
                    && bool::from(token.as_bytes().ct_eq(self.0.as_bytes()))
            })
    }
}

fn has_loopback_host(headers: &HeaderMap) -> bool {
    // A loopback bind alone does not protect against browser DNS rebinding.
    headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok())
        .is_some_and(|authority| {
            let host = authority.host();
            host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

async fn authorize_client(
    State(auth): State<ClientAuth>,
    request: Request,
    next: Next,
) -> Response {
    let messages = request.uri().path() == messages::PATH;
    match auth {
        ClientAuth::ApiKey(key) if !key.authorizes(request.headers(), messages) => {
            missing_proxy_key(messages)
        }
        ClientAuth::LoopbackWithoutKey if !has_loopback_host(request.headers()) => {
            let message = "Expected a loopback Host header";
            if messages {
                messages::error(StatusCode::FORBIDDEN, message)
            } else {
                api_error(StatusCode::FORBIDDEN, "permission_error", message)
            }
        }
        _ => next.run(request).await,
    }
}

fn missing_proxy_key(messages: bool) -> Response {
    let mut response = if messages {
        messages::error(
            StatusCode::UNAUTHORIZED,
            "Provide the configured proxy API key in x-api-key or as a bearer token",
        )
    } else {
        api_error(
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "Provide the configured proxy API key as a bearer token",
        )
    };
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer realm=\"modx\""),
    );
    response
}

fn router(proxy: Proxy, auth: ClientAuth) -> Router {
    Router::new()
        .route(PATH, post(responses))
        .merge(chat::router())
        .merge(messages::router())
        .route_layer(middleware::from_fn_with_state(auth, authorize_client))
        .with_state(Arc::new(proxy))
}

struct Invocation {
    source_ip: Option<IpAddr>,
    refresh: Option<RefreshSpawner>,
}

impl<S: Sync> FromRequestParts<S> for Invocation {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        let source_ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.ip())
            .or_else(|| parts.extensions.get::<IpAddr>().copied());
        Ok(Self {
            source_ip,
            refresh: parts.extensions.get::<RefreshSpawner>().cloned(),
        })
    }
}

async fn responses(
    State(proxy): State<Arc<Proxy>>,
    invocation: Invocation,
    body: Result<Json<Map<String, Value>>, JsonRejection>,
) -> Response {
    let mut request = match body {
        Ok(Json(request)) => request,
        Err(error) => {
            return api_error(
                error.status(),
                "invalid_request_error",
                "Expected a JSON object",
            );
        }
    };
    for (field, required) in [("stream", true), ("store", false)] {
        if let Some(value) = request.insert(field.to_owned(), Value::Bool(required))
            && value != Value::Bool(required)
        {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &format!("{field} must be {required}"),
            );
        }
    }

    match upstream_response(&proxy, PATH, &request, invocation).await {
        Ok(response) => passthrough(response),
        Err(error) => error,
    }
}

async fn upstream_response(
    proxy: &Proxy,
    endpoint: &'static str,
    request: &Map<String, Value>,
    invocation: Invocation,
) -> Result<reqwest::Response, Response> {
    let authorization = proxy
        .authorization
        .header(invocation.refresh.as_ref())
        .await
        .map_err(auth_error)?;
    tracing::info!(
        source_ip = invocation.source_ip.map(tracing::field::display),
        endpoint,
        model = request.get("model").and_then(log_label),
        reasoning_effort = request
            .get("reasoning")
            .and_then(|r| r.get("effort"))
            .and_then(log_label),
        "inference"
    );
    match proxy
        .http
        .post(proxy.upstream.clone())
        .header(header::AUTHORIZATION, authorization)
        .json(request)
        .send()
        .await
    {
        Ok(response) => Ok(response),
        Err(error) if error.is_timeout() => Err(api_error(
            StatusCode::GATEWAY_TIMEOUT,
            "server_error",
            "OpenAI did not respond in time",
        )),
        Err(_) => Err(api_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "Could not reach OpenAI",
        )),
    }
}

// Both labels are arbitrary client input; keep log records bounded and single-line.
fn log_label(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| {
        !s.is_empty() && s.len() <= 256 && s.bytes().all(|byte| byte.is_ascii_graphic())
    })
}

fn passthrough(upstream: reqwest::Response) -> Response {
    (
        upstream.status(),
        response_headers(upstream.headers()),
        Body::from_stream(upstream.bytes_stream()),
    )
        .into_response()
}

fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for name in [
        header::CONTENT_TYPE,
        header::RETRY_AFTER,
        header::HeaderName::from_static(REQUEST_ID),
    ] {
        if let Some(value) = upstream.get(&name) {
            headers.insert(name, value.clone());
        }
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers
}

fn auth_error(error: Failure) -> Response {
    let (status, kind, message) = match error {
        Failure::Reauthorize => (
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "The ChatGPT session has expired or been revoked. Run modx login | modx redis and restart the proxy.",
        ),
        Failure::InvalidClient => (
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "OpenAI rejected the stored OAuth client ID. Run modx login | modx redis and restart the proxy.",
        ),
        Failure::MissingPlanPermission => (
            StatusCode::FORBIDDEN,
            "permission_error",
            "ChatGPT plan usage was not granted. Sign in again and grant it.",
        ),
        Failure::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "Could not refresh the ChatGPT access token. Try again shortly.",
        ),
        Failure::Storage => (
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "Redis OAuth session storage is unavailable.",
        ),
        Failure::RefreshInProgress => (
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "Another refresh is in progress. Retry shortly. If it was interrupted, run modx login | modx redis and restart the proxy.",
        ),
        Failure::RefreshUncertain => (
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "Could not confirm token rotation. Run modx login | modx redis and restart the proxy.",
        ),
    };
    api_error(status, kind, message)
}

fn api_error(status: StatusCode, kind: &str, message: &str) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "error": { "type": kind, "message": message } })),
    )
        .into_response()
}
