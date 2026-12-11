//! Per-registration refresh state and in-memory access tokens for the proxy.

use std::{
    collections::BTreeMap,
    env,
    fs::{DirBuilder, File, Metadata, OpenOptions},
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::http::{HeaderValue, StatusCode};
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, time::Instant};
use url::Url;

use crate::{ISSUER, PLAN_SCOPE, REGISTRATION_CLIENT, RESOURCE};

const CLIENT_ID: &str = "MODX_CLIENT_ID";
const REFRESH_TOKEN: &str = "MODX_REFRESH_TOKEN";
const ACCESS_TOKEN: &str = "MODX_ACCESS_TOKEN";
pub(super) const PROXY_TOKEN: &str = "MODX_PROXY_TOKEN";
const SETTINGS: [&str; 4] = [CLIENT_ID, REFRESH_TOKEN, ACCESS_TOKEN, PROXY_TOKEN];
const RETRY_DELAY: Duration = Duration::from_secs(10);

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
    pub(super) fn from_settings(mut settings: BTreeMap<String, String>) -> Result<Self> {
        if settings.contains_key(CLIENT_ID) || settings.contains_key(REFRESH_TOKEN) {
            let client_id = settings
                .remove(CLIENT_ID)
                .context("Set MODX_CLIENT_ID to the issued OAuth client ID")?;
            let dirs = ProjectDirs::from("", "", "modx")
                .context("Cannot locate the app config directory")?;
            let dir = dirs.config_dir().join("sessions");
            let endpoint = Url::parse(&format!("{ISSUER}/api/accounts/oauth/token"))?;
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(15))
                .build()
                .context("Cannot initialize the refresh HTTP client")?;
            let session = Session::open(
                &dir,
                &client_id,
                settings.remove(REFRESH_TOKEN),
                http,
                endpoint,
            )?;
            Ok(Self(Mode::Refresh(Arc::new(Mutex::new(session)))))
        } else {
            let token = settings.remove(ACCESS_TOKEN).context("Set MODX_CLIENT_ID and MODX_REFRESH_TOKEN, or set MODX_ACCESS_TOKEN for manual mode")?;
            Self::from_access_token(&token)
        }
    }

    pub(super) fn from_access_token(token: &str) -> Result<Self> {
        Ok(Self(Mode::Static(
            bearer_header(token).context("MODX_ACCESS_TOKEN is invalid")?,
        )))
    }

    pub(super) async fn header(&self) -> Result<HeaderValue, Failure> {
        match &self.0 {
            Mode::Static(header) => Ok(header.clone()),
            Mode::Refresh(session) => {
                if let Some(header) = session.lock().await.usable_now() {
                    return Ok(header);
                }
                let session = session.clone();
                // A downstream disconnect must not cancel an exchange that may rotate the token.
                tokio::spawn(async move { session.lock().await.header().await })
                    .await
                    .map_err(|_| Failure::Unavailable)?
            }
        }
    }

    pub(super) async fn close(&self) -> Result<()> {
        if let Mode::Refresh(session) = &self.0 {
            let mut session = session.lock().await;
            session.closed = true;
            session.flush()?;
        }
        Ok(())
    }
}

pub(super) fn load_settings() -> Result<BTreeMap<String, String>> {
    let mut settings = read_dotenv(Path::new(".env"))?;
    for key in SETTINGS {
        match env::var(key) {
            Ok(value) => {
                settings.insert(key.to_owned(), value);
            }
            Err(env::VarError::NotPresent) => {}
            Err(error) => return Err(error).with_context(|| format!("Cannot read {key}")),
        }
    }
    Ok(settings)
}

fn read_dotenv(path: &Path) -> Result<BTreeMap<String, String>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error).context("Cannot open .env"),
    };
    let metadata = file.metadata().context("Cannot inspect .env permissions")?;
    ensure!(
        metadata.is_file() && is_private(&metadata),
        ".env must be a private file owned by the current user (chmod 600 .env)"
    );
    let mut settings = BTreeMap::new();
    for entry in dotenvy::from_read_iter(file) {
        let (key, value) = entry.context("Cannot parse .env")?;
        if SETTINGS.contains(&key.as_str()) {
            settings.entry(key).or_insert(value);
        }
    }
    Ok(settings)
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
}

struct Session {
    store: Store,
    record: Record,
    http: reqwest::Client,
    endpoint: Url,
    access: Option<CachedAccess>,
    blocked: Option<Failure>,
    retry_at: Instant,
    dirty: bool,
    closed: bool,
}

impl Session {
    fn open(
        dir: &Path,
        client_id: &str,
        initial: Option<String>,
        http: reqwest::Client,
        endpoint: Url,
    ) -> Result<Self> {
        ensure!(
            !client_id.is_empty()
                && client_id.len() <= 200
                && client_id != REGISTRATION_CLIENT
                && client_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)),
            "MODX_CLIENT_ID must be the issued OAuth client ID"
        );
        let store = Store::lock(dir, client_id)?;
        let record = match store.load()? {
            Some(record) => {
                ensure!(
                    record.client_id == client_id,
                    "Saved refresh session does not match MODX_CLIENT_ID"
                );
                record
            }
            None => {
                let initial = initial
                    .filter(|token| !token.trim().is_empty())
                    .context("Set MODX_REFRESH_TOKEN to initialize this session")?;
                let record = Record {
                    client_id: client_id.to_owned(),
                    refresh_token: Some(initial),
                };
                store.save(&record)?;
                record
            }
        };
        Ok(Self {
            store,
            record,
            http,
            endpoint,
            access: None,
            blocked: None,
            retry_at: Instant::now(),
            dirty: false,
            closed: false,
        })
    }

    fn usable_now(&self) -> Option<HeaderValue> {
        let now = Instant::now();
        self.access
            .as_ref()
            .filter(|token| {
                !self.dirty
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
        self.flush().map_err(|_| Failure::Storage)?;
        if let Some(error) = self.blocked {
            return Err(error);
        }
        if let Some(header) = self.usable_now() {
            return Ok(header);
        }
        let refresh_token = self
            .record
            .refresh_token
            .as_deref()
            .ok_or(Failure::Reauthorize)?;
        let started = Instant::now();
        if started < self.retry_at {
            return Err(Failure::Unavailable);
        }
        let result = self.exchange(refresh_token).await;
        match result {
            Ok(response) => {
                let (replacement, access) = response.into_tokens(started);
                self.record.refresh_token = Some(replacement);
                self.access = None;
                self.dirty = true;
                let result = match access {
                    Ok(access) => {
                        let header = access.header.clone();
                        self.access = Some(access);
                        Ok(header)
                    }
                    Err(Failure::MissingPlanPermission) => {
                        self.blocked = Some(Failure::MissingPlanPermission);
                        Err(Failure::MissingPlanPermission)
                    }
                    Err(error) => {
                        self.retry_at = Instant::now() + RETRY_DELAY;
                        Err(error)
                    }
                };
                self.flush().map_err(|_| Failure::Storage)?;
                result
            }
            Err(Failure::Reauthorize) => {
                self.record.refresh_token = None;
                self.access = None;
                self.dirty = true;
                self.flush().map_err(|_| Failure::Storage)?;
                Err(Failure::Reauthorize)
            }
            Err(Failure::InvalidClient) => {
                self.access = None;
                self.blocked = Some(Failure::InvalidClient);
                Err(Failure::InvalidClient)
            }
            Err(error) => {
                self.retry_at = Instant::now() + RETRY_DELAY;
                self.usable_now().ok_or(error)
            }
        }
    }

    async fn exchange(&self, refresh_token: &str) -> Result<RefreshResponse, Failure> {
        let response = self
            .http
            .post(self.endpoint.clone())
            .form(&[
                ("grant_type", "refresh_token"),
                ("client_id", &self.record.client_id),
                ("refresh_token", refresh_token),
                ("resource", RESOURCE),
            ])
            .send()
            .await
            .map_err(|_| Failure::Unavailable)?;
        if response.status() == StatusCode::OK {
            let response: RefreshResponse =
                response.json().await.map_err(|_| Failure::Unavailable)?;
            if response.refresh_token.trim().is_empty() {
                return Err(Failure::Unavailable);
            }
            return Ok(response);
        }
        if response.status().is_client_error()
            && let Ok(error) = response.json::<OAuthError>().await
        {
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
        }
        Err(Failure::Unavailable)
    }

    fn flush(&mut self) -> Result<()> {
        if self.dirty {
            self.store.save(&self.record)?;
            self.dirty = false;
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

#[derive(Deserialize, Serialize)]
struct Record {
    client_id: String,
    refresh_token: Option<String>,
}

fn create_private_dir(dir: &Path) -> Result<()> {
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(dir)
        .with_context(|| format!("Cannot create private directory {}", dir.display()))?;
    let metadata = dir
        .metadata()
        .with_context(|| format!("Cannot inspect directory {}", dir.display()))?;
    ensure!(
        metadata.is_dir() && is_private(&metadata),
        "Directory {} must be owned by the current user with mode 0700",
        dir.display()
    );
    Ok(())
}

fn is_private(metadata: &Metadata) -> bool {
    metadata.uid() == rustix::process::geteuid().as_raw() && metadata.mode() & 0o077 == 0
}

struct Store {
    path: PathBuf,
    _lock: File,
}

impl Store {
    fn lock(dir: &Path, client_id: &str) -> Result<Self> {
        create_private_dir(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join(format!("{client_id}.lock")))
            .context("Cannot open the refresh-session lock")?;
        ensure!(
            is_private(
                &lock
                    .metadata()
                    .context("Cannot inspect the refresh-session lock")?
            ),
            "Refresh-session lock must be private"
        );
        lock.try_lock().context(
            "Cannot lock this refresh session; check if another modx serve process is using it",
        )?;
        Ok(Self {
            path: dir.join(format!("{client_id}.json")),
            _lock: lock,
        })
    }

    fn load(&self) -> Result<Option<Record>> {
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("Cannot open the refresh session"),
        };
        let metadata = file
            .metadata()
            .context("Cannot inspect the saved refresh session")?;
        ensure!(
            metadata.is_file() && is_private(&metadata),
            "Saved refresh session must be private"
        );
        Ok(Some(
            serde_json::from_reader(file).context("Cannot read the saved refresh session")?,
        ))
    }

    fn save(&self, record: &Record) -> Result<()> {
        let parent = self
            .path
            .parent()
            .context("Refresh session has no parent directory")?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)
            .context("Cannot create a private refresh-session file")?;
        serde_json::to_writer(&mut temp, record).context("Cannot write the refresh session")?;
        temp.as_file()
            .sync_all()
            .context("Cannot sync the refresh session")?;
        temp.persist(&self.path)
            .context("Cannot replace the saved refresh session")?;
        File::open(parent)
            .and_then(|dir| dir.sync_all())
            .context("Cannot sync the refresh-session directory")?;
        Ok(())
    }
}
