//! Per-registration refresh state and in-memory access tokens for the proxy.

use std::{
    collections::BTreeMap,
    env,
    io::{self, IsTerminal, Read, Write},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use axum::http::HeaderValue;
use serde::Deserialize;
use tokio::{
    sync::{Mutex, oneshot},
    time::Instant,
};
use url::Url;
use uuid::Uuid;

use store::{Attempt, Claim, Seed, Store, Update};

use super::RefreshSpawner;
use crate::{ISSUER, PLAN_SCOPE, RESOURCE};

const ACCESS_TOKEN: &str = "MODX_ACCESS_TOKEN";
pub(super) const PROXY_TOKEN: &str = "MODX_PROXY_TOKEN";
pub(super) const REDIS_URL: &str = "REDIS_URL";
const KV_URL: &str = "KV_URL";
const SETTINGS: [&str; 4] = [ACCESS_TOKEN, PROXY_TOKEN, REDIS_URL, KV_URL];
const MAX_IMPORT_BYTES: u64 = 1024 * 1024;
const RETRY_DELAY: Duration = Duration::from_secs(10);
const CONTENTION_DELAY: Duration = Duration::from_secs(1);

mod store;
#[cfg(test)]
mod tests;

#[derive(Clone)]
pub(super) struct Authorization(Mode);

#[derive(Clone)]
enum Mode {
    Static(HeaderValue),
    Refresh(Arc<Mutex<Session>>),
}

impl Authorization {
    pub(super) async fn from_settings(mut settings: BTreeMap<String, String>) -> Result<Self> {
        if let Some(token) = settings.remove(ACCESS_TOKEN) {
            return Self::from_access_token(&token);
        }
        let redis_url = settings
            .remove(REDIS_URL)
            .context("Set REDIS_URL for automatic refresh, or MODX_ACCESS_TOKEN for manual mode")?;
        let store = Store::active(&redis_url).await?;
        let endpoint = Url::parse(&format!("{ISSUER}/api/accounts/oauth/token"))?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(15))
            .build()
            .context("Cannot initialize the refresh HTTP client")?;
        Ok(Self(Mode::Refresh(Arc::new(Mutex::new(Session::new(
            store, http, endpoint,
        ))))))
    }

    pub(super) fn from_access_token(token: &str) -> Result<Self> {
        Ok(Self(Mode::Static(
            bearer_header(token).context("MODX_ACCESS_TOKEN is invalid")?,
        )))
    }

    pub(super) async fn header(
        &self,
        spawner: Option<&RefreshSpawner>,
    ) -> Result<HeaderValue, Failure> {
        match &self.0 {
            Mode::Static(header) => Ok(header.clone()),
            Mode::Refresh(session) => {
                if let Some(header) = session.lock().await.usable_now() {
                    return Ok(header);
                }
                let session = session.clone();
                // A downstream disconnect must not cancel an exchange that may rotate the token.
                let (send, receive) = oneshot::channel();
                let refresh = async move {
                    let result = session.lock().await.header().await;
                    let _ = send.send(result);
                };
                if let Some(spawner) = spawner {
                    spawner.spawn(refresh);
                } else {
                    drop(tokio::spawn(refresh));
                }
                receive.await.map_err(|_| Failure::Unavailable)?
            }
        }
    }

    pub(super) async fn close(&self) -> Result<()> {
        if let Mode::Refresh(session) = &self.0 {
            let mut session = session.lock().await;
            session.closed = true;
            session.flush().await?;
        }
        Ok(())
    }
}

/// Imports login JSON from stdin, storing only the issued client ID and refresh token in Redis.
pub async fn seed_redis() -> Result<()> {
    let stdin = io::stdin();
    ensure!(
        !stdin.is_terminal(),
        "Pipe the credential JSON from modx login: modx login | modx redis"
    );
    let mut settings = load_process_settings(&[])?;
    let url = settings
        .remove(REDIS_URL)
        .context("Set REDIS_URL or KV_URL")?;
    let credentials = read_import(stdin.lock())?;
    let status = Store::activate(&url, &credentials.client_id, &credentials.refresh_token).await?;
    if status == Seed::Existing {
        eprintln!("Selected the existing Redis session without overwriting its refresh token.");
    }
    writeln!(io::stdout().lock(), "{}", credentials.client_id)
        .context("Cannot write the selected client ID to stdout")?;
    Ok(())
}

#[derive(Deserialize)]
struct ImportedCredentials {
    client_id: String,
    refresh_token: String,
    scope: Option<String>,
}

fn read_import(input: impl Read) -> Result<ImportedCredentials> {
    let mut json = Vec::new();
    input
        .take(MAX_IMPORT_BYTES + 1)
        .read_to_end(&mut json)
        .context("Cannot read credential JSON from stdin")?;
    ensure!(
        json.len() as u64 <= MAX_IMPORT_BYTES,
        "Credential JSON is too large"
    );
    let credentials: ImportedCredentials = serde_json::from_slice(&json)
        .context("Expected credential JSON with client_id and refresh_token from modx login")?;
    ensure!(
        credentials.scope.as_deref().is_none_or(|scope| scope
            .split_ascii_whitespace()
            .any(|scope| scope == PLAN_SCOPE)),
        "ChatGPT plan usage was not granted; sign in again and grant it"
    );
    Ok(credentials)
}

pub(super) fn load_process_settings(extra: &[&str]) -> Result<BTreeMap<String, String>> {
    let mut settings = BTreeMap::new();
    for &key in SETTINGS.iter().chain(extra) {
        match env::var(key) {
            Ok(value) => {
                settings.insert(key.to_owned(), value);
            }
            Err(env::VarError::NotPresent) => {}
            Err(error) => return Err(error).with_context(|| format!("Cannot read {key}")),
        }
    }
    apply_redis_url_fallback(&mut settings);
    Ok(settings)
}

fn apply_redis_url_fallback(settings: &mut BTreeMap<String, String>) {
    // KV_URL is the alternate TCP URL supplied by the Upstash Marketplace integration.
    let redis_url = settings.remove(REDIS_URL).filter(|url| !url.is_empty());
    let kv_url = settings.remove(KV_URL).filter(|url| !url.is_empty());
    if let Some(url) = redis_url.or(kv_url) {
        settings.insert(REDIS_URL.to_owned(), url);
    }
}

fn bearer_header(token: &str) -> Result<HeaderValue> {
    let token = token.trim();
    ensure!(
        !token.is_empty() && !token.contains(char::is_whitespace),
        "Expected one nonempty access token"
    );
    let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
        .context("Access token cannot be used as a bearer token")?;
    header.set_sensitive(true);
    Ok(header)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Failure {
    Reauthorize,
    InvalidClient,
    MissingPlanPermission,
    Unavailable,
    Storage,
    RefreshInProgress,
    RefreshUncertain,
}

struct Session {
    store: Store,
    http: reqwest::Client,
    endpoint: Url,
    access: Option<CachedAccess>,
    blocked: Option<Failure>,
    retry_at: Instant,
    acquiring: Option<Attempt>,
    pending: Option<(Uuid, Update)>,
    closed: bool,
}

impl Session {
    fn new(store: Store, http: reqwest::Client, endpoint: Url) -> Self {
        Self {
            store,
            http,
            endpoint,
            access: None,
            blocked: None,
            retry_at: Instant::now(),
            acquiring: None,
            pending: None,
            closed: false,
        }
    }

    fn usable_now(&self) -> Option<HeaderValue> {
        let now = Instant::now();
        self.access
            .as_ref()
            .filter(|token| {
                self.pending.is_none()
                    && !self.closed
                    && now < token.expires_at
                    && (now < token.refresh_at || now < self.retry_at)
            })
            .map(|token| token.header.clone())
    }

    async fn header(&mut self) -> Result<HeaderValue, Failure> {
        if self.closed {
            return Err(Failure::Unavailable);
        }
        self.flush().await.map_err(|_| Failure::Storage)?;
        if let Some(error) = self.blocked {
            return Err(error);
        }
        if let Some(header) = self.usable_now() {
            return Ok(header);
        }
        if Instant::now() < self.retry_at {
            return Err(Failure::Unavailable);
        }

        // Redis may have granted the claim even if the reply was lost. Retry with
        // the same owner until we know whether we can start the OAuth exchange.
        let attempt = match self.acquiring.take() {
            Some(attempt) => attempt,
            None => match self.store.prepare_claim().await {
                Ok(attempt) => attempt,
                Err(_) => return self.defer(Failure::Storage, RETRY_DELAY),
            },
        };
        let claim = match self.store.claim(&attempt).await {
            Ok(claim) => claim,
            Err(_) => {
                self.acquiring = Some(attempt);
                return self.defer(Failure::Storage, RETRY_DELAY);
            }
        };
        let refresh_token = match claim {
            Claim::Acquired(token) => token,
            Claim::Busy | Claim::Changed => {
                return self.defer(Failure::RefreshInProgress, CONTENTION_DELAY);
            }
            Claim::NoToken => return self.block(Failure::Reauthorize),
        };

        let started = Instant::now();
        let (update, result) = match self.exchange(&refresh_token).await {
            Ok(response) => {
                let (replacement, access) = response.into_tokens(started);
                self.access = None;
                let result = match access {
                    Ok(access) => {
                        let header = access.header.clone();
                        self.access = Some(access);
                        Ok(header)
                    }
                    Err(Failure::MissingPlanPermission) => {
                        self.block(Failure::MissingPlanPermission)
                    }
                    Err(error) => {
                        self.retry_at = Instant::now() + RETRY_DELAY;
                        Err(error)
                    }
                };
                (Update::Rotate(replacement), result)
            }
            Err(Failure::Reauthorize) => (Update::Revoke, self.block(Failure::Reauthorize)),
            Err(Failure::InvalidClient) => (Update::Keep, self.block(Failure::InvalidClient)),
            // The issuer may already have consumed the token. Leave the Redis claim
            // in place rather than letting another process replay the same token.
            Err(Failure::RefreshUncertain) => return self.block(Failure::RefreshUncertain),
            Err(error) => (Update::Keep, self.defer(error, RETRY_DELAY)),
        };
        self.pending = Some((attempt.owner, update));
        self.flush().await.map_err(|_| Failure::Storage)?;
        result
    }

    async fn exchange(&self, refresh_token: &str) -> Result<RefreshResponse, Failure> {
        let response = self
            .http
            .post(self.endpoint.clone())
            .form(&[
                ("grant_type", "refresh_token"),
                ("client_id", self.store.client_id()),
                ("refresh_token", refresh_token),
                ("resource", RESOURCE),
            ])
            .send()
            .await
            .map_err(|error| {
                if error.is_connect() {
                    Failure::Unavailable
                } else {
                    Failure::RefreshUncertain
                }
            })?;
        if response.status().is_success() {
            let response: RefreshResponse = response
                .json()
                .await
                .map_err(|_| Failure::RefreshUncertain)?;
            if response.refresh_token.trim().is_empty() {
                return Err(Failure::RefreshUncertain);
            }
            return Ok(response);
        }
        if response.status().is_client_error() {
            let error = response
                .json::<OAuthError>()
                .await
                .map_err(|_| Failure::Unavailable)?;
            return Err(match error.error.as_str() {
                "invalid_client" => Failure::InvalidClient,
                "invalid_grant"
                | "invalid_refresh_token"
                | "token_expired"
                | "refresh_token_expired"
                | "refresh_token_invalidated"
                | "refresh_token_reused" => Failure::Reauthorize,
                _ => Failure::Unavailable,
            });
        } else if response.status().is_server_error() {
            // A gateway error may hide a successful exchange. Only a definite
            // OAuth error lets us safely release the claim for another attempt.
            return match response.json::<OAuthError>().await {
                Ok(error)
                    if matches!(
                        error.error.as_str(),
                        "temporarily_unavailable" | "server_error"
                    ) =>
                {
                    Err(Failure::Unavailable)
                }
                _ => Err(Failure::RefreshUncertain),
            };
        }
        Err(Failure::Unavailable)
    }

    fn defer(&mut self, error: Failure, delay: Duration) -> Result<HeaderValue, Failure> {
        self.retry_at = Instant::now() + delay;
        self.usable_now().ok_or(error)
    }

    fn block(&mut self, error: Failure) -> Result<HeaderValue, Failure> {
        self.access = None;
        self.blocked = Some(error);
        Err(error)
    }

    async fn flush(&mut self) -> Result<()> {
        if let Some((owner, update)) = &self.pending {
            let committed = self.store.finish(*owner, update).await?;
            self.pending = None;
            if !committed {
                self.access = None;
                self.blocked = Some(Failure::RefreshUncertain);
                bail!("Redis no longer owns this refresh claim; sign in again");
            }
        }
        Ok(())
    }
}

struct CachedAccess {
    header: HeaderValue,
    refresh_at: Instant,
    expires_at: Instant,
}

#[derive(Deserialize)]
struct RefreshResponse {
    refresh_token: String,
    access_token: String,
    expires_in: u64,
    token_type: String,
    scope: Option<String>,
}

impl RefreshResponse {
    fn into_tokens(self, started: Instant) -> (String, Result<CachedAccess, Failure>) {
        let access = self.access(started);
        (self.refresh_token, access)
    }

    fn access(&self, started: Instant) -> Result<CachedAccess, Failure> {
        if self.scope.as_ref().is_some_and(|scope| {
            !scope
                .split_ascii_whitespace()
                .any(|scope| scope == PLAN_SCOPE)
        }) {
            return Err(Failure::MissingPlanPermission);
        }
        if self.expires_in == 0 || !self.token_type.eq_ignore_ascii_case("bearer") {
            return Err(Failure::Unavailable);
        }
        let lifetime = Duration::from_secs(self.expires_in);
        let expires_at = started.checked_add(lifetime).ok_or(Failure::Unavailable)?;
        if Instant::now() >= expires_at {
            return Err(Failure::Unavailable);
        }
        Ok(CachedAccess {
            header: bearer_header(&self.access_token).map_err(|_| Failure::Unavailable)?,
            refresh_at: expires_at - (lifetime / 10).min(Duration::from_secs(60)),
            expires_at,
        })
    }
}

#[derive(Deserialize)]
struct OAuthError {
    error: String,
}
