//! Sign in with ChatGPT and serve streaming Responses over HTTP.

use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri, header},
    response::IntoResponse,
    routing::get,
};
use clap::{Parser, Subcommand};
use directories::ProjectDirs;
use openidconnect::{
    AccessTokenHash, AsyncHttpClient, AuthType, AuthorizationCode, ClientId, CsrfToken, IssuerUrl,
    Nonce, OAuth2TokenResponse, PkceCodeChallenge, RedirectUrl, Scope, TokenResponse,
    core::{CoreAuthenticationFlow, CoreClient, CoreProviderMetadata, CoreTokenResponse},
};
use serde::Serialize;
use tokio::{
    net::TcpListener,
    sync::{Mutex, oneshot},
    time::timeout,
};
use url::Url;
use uuid::Uuid;

const ISSUER: &str = "https://auth.openai.com";
const RESOURCE: &str = "https://api.openai.com/v1";
const REGISTRATION_CLIENT: &str = "dynamic_agent_client";
const PLAN_SCOPE: &str = "chatgpt.tokens.use.direct";
const CALLBACK_PATH: &str = "/auth/callback";

#[cfg(unix)]
mod proxy;
#[cfg(test)]
mod tests;

#[derive(Parser)]
#[command(
    about = "Sign in with ChatGPT and serve streaming Responses locally",
    version
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Open browser sign-in and print credential JSON to stdout.
    Login,
    /// Serve /v1/responses and /v1/chat/completions over HTTP.
    ///
    /// Set MODX_PROXY_TOKEN to a separate API key in the environment or a
    /// private .env. Clients send it as an Authorization bearer token unless
    /// --dangerously-disable-client-auth is used.
    ///
    /// Set the issued MODX_CLIENT_ID and MODX_REFRESH_TOKEN in the environment
    /// or a private .env. On later runs, only MODX_CLIENT_ID is needed: the latest
    /// refresh token is saved locally and access tokens are kept in memory.
    /// To serve without automatic refresh, set only MODX_ACCESS_TOKEN.
    #[cfg(unix)]
    Serve {
        /// IP address to bind.
        #[arg(long, value_name = "IP", default_value = "127.0.0.1")]
        address: std::net::IpAddr,
        /// TCP port. Use 0 to let the OS choose a free port.
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Allow requests without a proxy API key. Only permitted on loopback addresses.
        #[arg(long)]
        dangerously_disable_client_auth: bool,
    },
}

#[derive(Serialize)]
struct Credentials {
    client_id: ClientId,
    #[serde(flatten)]
    tokens: CoreTokenResponse,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Login => login().await,
        #[cfg(unix)]
        Command::Serve {
            address,
            port,
            dangerously_disable_client_auth,
        } => {
            proxy::serve(
                SocketAddr::new(address, port),
                dangerously_disable_client_auth,
            )
            .await
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // OAuth and .env errors can contain credentials. Print only the context.
            eprintln!("modx: {error}");
            ExitCode::FAILURE
        }
    }
}

fn app_dirs() -> Result<ProjectDirs> {
    ProjectDirs::from("", "", "modx").context("Cannot locate the app config directory")
}

async fn login() -> Result<()> {
    let dirs = app_dirs()?;
    let host_id = load_host_id(dirs.config_dir()).context("Cannot load or create the host ID")?;
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .context("Cannot initialize the HTTP client")?;
    let credentials = sign_in(&http, host_id, open_browser).await?;

    if !credentials
        .tokens
        .scopes()
        .is_some_and(|scopes| scopes.iter().any(|scope| scope.as_str() == PLAN_SCOPE))
    {
        eprintln!("Signed in, but ChatGPT plan usage was not granted.");
    }

    let mut stdout = io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, &credentials)
        .context("Cannot write credential JSON")?;
    writeln!(stdout).context("Cannot write to stdout")?;
    Ok(())
}

async fn open_browser(url: Url) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        eprintln!(
            "Opening your browser to sign in with ChatGPT. Credential JSON will go to stdout."
        );
        if open::that_detached_with_timeout(url.as_str(), Duration::from_secs(5)).is_err() {
            eprintln!("Open this URL in your browser:\n{url}");
        }
    })
    .await
    .context("Browser launcher task failed")
}

fn load_host_id(dir: &Path) -> Result<Uuid> {
    fs::create_dir_all(dir)?;
    let path = dir.join("host-id");
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    match options.open(&path) {
        Ok(mut file) => {
            let host_id = Uuid::new_v4();
            writeln!(file, "{host_id}")?;
            Ok(host_id)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let host_id = Uuid::parse_str(fs::read_to_string(path)?.trim())?;
            ensure!(host_id.get_version_num() == 4, "Host ID must be a UUIDv4");
            Ok(host_id)
        }
        Err(error) => Err(error.into()),
    }
}

async fn bind_tcp(address: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .with_context(|| format!("Cannot listen on {address}"))
}

async fn sign_in<C, F>(
    http: &C,
    host_id: Uuid,
    launch: impl FnOnce(Url) -> F,
) -> Result<Credentials>
where
    C: for<'a> AsyncHttpClient<'a, Error: Send + Sync>,
    F: Future<Output = Result<()>>,
{
    let issuer = IssuerUrl::new(ISSUER.to_owned())?;
    let provider = CoreProviderMetadata::discover_async(issuer, http)
        .await
        .context("Cannot load OpenAI's OpenID configuration and signing keys")?;

    let listener = bind_tcp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
    let callback = Url::parse(&format!("http://{}{CALLBACK_PATH}", listener.local_addr()?))?;
    let redirect_uri = RedirectUrl::from_url(callback.clone());

    let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
    let (url, state, nonce) = CoreClient::from_provider_metadata(
        provider.clone(),
        ClientId::new(REGISTRATION_CLIENT.to_owned()),
        None,
    )
    .set_redirect_uri(redirect_uri.clone())
    .authorize_url(
        CoreAuthenticationFlow::AuthorizationCode,
        CsrfToken::new_random,
        Nonce::new_random,
    )
    .add_scopes(
        [
            "profile",
            "email",
            "offline_access",
            "resource.invoke",
            PLAN_SCOPE,
        ]
        .map(|scope| Scope::new(scope.to_owned())),
    )
    .set_pkce_challenge(challenge)
    .add_extra_param("resource", RESOURCE)
    .add_extra_param("agent_name_hint", env!("CARGO_PKG_NAME"))
    .add_extra_param("ext_agent_host_id", host_id.urn().to_string())
    .url();
    let (code, client_id) = wait_for_callback(listener, callback, state, launch(url)).await?;

    // The registration entrypoint is not the client ID used in the code exchange or ID token.
    let client = CoreClient::from_provider_metadata(provider, client_id.clone(), None)
        .set_redirect_uri(redirect_uri)
        .set_auth_type(AuthType::RequestBody);
    let tokens = client
        .exchange_code(code)
        .context("OpenAI's discovery document has no token endpoint")?
        .set_pkce_verifier(verifier)
        .add_extra_param("resource", RESOURCE)
        .request_async(http)
        .await
        .context("Authorization code exchange failed")?;

    let id_token = tokens
        .id_token()
        .context("OpenAI did not return an ID token")?;
    let id_verifier = client.id_token_verifier();
    let claims = id_token
        .claims(&id_verifier, &nonce)
        .context("ID token validation failed")?;
    if let Some(expected) = claims.access_token_hash() {
        let actual = AccessTokenHash::from_token(
            tokens.access_token(),
            id_token
                .signing_alg()
                .context("Cannot determine ID token signing algorithm")?,
            id_token
                .signing_key(&id_verifier)
                .context("Cannot determine ID token signing key")?,
        )
        .map_err(|_| anyhow!("Cannot verify access token hash"))?;
        ensure!(
            &actual == expected,
            "Access token hash does not match the ID token"
        );
    }
    Ok(Credentials { client_id, tokens })
}

type CallbackResult = Result<(AuthorizationCode, ClientId)>;

struct CallbackState {
    url: Url,
    expected_state: CsrfToken,
    sender: Mutex<Option<oneshot::Sender<CallbackResult>>>,
}

async fn wait_for_callback(
    listener: TcpListener,
    callback: Url,
    state: CsrfToken,
    launch: impl Future<Output = Result<()>>,
) -> CallbackResult {
    let (sender, receiver) = oneshot::channel();
    let router = Router::new()
        .route(
            CALLBACK_PATH,
            // Axum otherwise runs the GET handler for HEAD, consuming the callback.
            get(handle_callback)
                .head(|| async { (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")]) }),
        )
        .with_state(Arc::new(CallbackState {
            url: callback,
            expected_state: state,
            sender: Mutex::new(Some(sender)),
        }));
    let (shutdown, shutdown_requested) = oneshot::channel::<()>();
    let server = axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = shutdown_requested.await;
        })
        .into_future();
    tokio::pin!(server);

    let result = tokio::select! {
        result = async {
            launch.await?;
            timeout(Duration::from_secs(300), receiver)
                .await
                .context("Sign-in timed out")?
                .context("Callback server stopped before sign-in")?
        } => result,
        result = &mut server => {
            result.context("OAuth callback server failed")?;
            bail!("Callback server stopped before sign-in");
        }
    };
    let _ = shutdown.send(());
    // Let the browser receive its response without waiting indefinitely for other connections.
    let _ = timeout(Duration::from_secs(1), server).await;
    result
}

async fn handle_callback(State(state): State<Arc<CallbackState>>, uri: Uri) -> impl IntoResponse {
    let result = state
        .url
        .join(&uri.to_string())
        .ok()
        .and_then(|url| parse_callback(&url, &state.url, &state.expected_state));
    let (status, message) = if let Some(result) = result
        && let Some(sender) = state.sender.lock().await.take()
    {
        let response = if result.is_ok() {
            (
                StatusCode::OK,
                "Callback received. Return to the terminal for the result.",
            )
        } else {
            (
                StatusCode::BAD_REQUEST,
                "Sign-in did not complete. Return to the terminal.",
            )
        };
        let _ = sender.send(result);
        response
    } else {
        (
            StatusCode::BAD_REQUEST,
            "Not a callback for this sign-in attempt.",
        )
    };
    (status, [(header::CACHE_CONTROL, "no-store")], message)
}

fn parse_callback(url: &Url, callback: &Url, expected_state: &CsrfToken) -> Option<CallbackResult> {
    let one = |key| {
        let mut values = url
            .query_pairs()
            .filter_map(|(name, value)| (name == key).then_some(value));
        let value = values.next()?;
        (values.next().is_none() && !value.is_empty()).then(|| value.into_owned())
    };
    if url.origin() != callback.origin()
        || url.path() != callback.path()
        || one("state").map(CsrfToken::new).as_ref() != Some(expected_state)
    {
        return None;
    }
    Some((|| {
        if url.query_pairs().any(|(key, _)| key == "error") {
            if one("error").as_deref() == Some("access_denied") {
                bail!("Authorization was declined or denied");
            }
            bail!("OpenAI returned an authorization error");
        }
        let code =
            one("code").context("Callback did not include exactly one authorization code")?;
        let client_id = one("client_id")
            .filter(|id| id != REGISTRATION_CLIENT)
            .context("Callback did not include an issued client ID")?;
        Ok((AuthorizationCode::new(code), ClientId::new(client_id)))
    })())
}
