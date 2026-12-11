use std::{collections::VecDeque, io::Write, os::unix::fs::PermissionsExt};

use axum::{Json, Router, body::Bytes, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::Notify, time::timeout};

use super::*;

const ID: &str = "oaiapp_test";
const INITIAL: &str = "initial-refresh";

fn private_dir() -> Result<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?)
}

#[test]
fn reads_credentials_from_private_dotenv() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new()?;
    writeln!(
        file,
        "{CLIENT_ID}={ID}\n{REFRESH_TOKEN}='{INITIAL}'\nIGNORED=value"
    )?;
    let settings = read_dotenv(file.path())?;
    assert_eq!(settings[CLIENT_ID], ID);
    assert_eq!(settings[REFRESH_TOKEN], INITIAL);
    assert_eq!(settings.len(), 2);
    file.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o644))?;
    assert!(read_dotenv(file.path()).is_err());
    Ok(())
}

#[tokio::test]
async fn shares_cached_access_and_resumes_with_the_latest_rotation() -> Result<()> {
    let upstream = MockEndpoint::start([
        Step::success(INITIAL, "access-1", "refresh-1"),
        Step::success("refresh-1", "access-2", "refresh-2"),
        Step::success("refresh-2", "access-3", "refresh-3"),
    ])
    .await?;
    let dir = private_dir()?;
    let session = upstream.session(dir.path(), Some(INITIAL))?;
    assert!(
        upstream.session(dir.path(), Some(INITIAL)).is_err(),
        "another process must not share the refresh token"
    );
    let auth = Authorization(Mode::Refresh(session.clone()));
    let (first, second) = tokio::join!(auth.header(), auth.header());
    assert_eq!(first, Ok(HeaderValue::from_static("Bearer access-1")));
    assert_eq!(second, first);
    assert!(second.expect("cached header").is_sensitive());
    assert_eq!(upstream.remaining().await, 2);

    let path = dir.path().join(format!("{ID}.json"));
    assert_eq!(path.metadata()?.permissions().mode() & 0o777, 0o600);
    assert_eq!(
        serde_json::from_reader::<_, Value>(File::open(&path)?)?,
        json!({"client_id": ID, "refresh_token": "refresh-1"})
    );
    session
        .lock()
        .await
        .access
        .as_mut()
        .expect("cached access exists")
        .refresh_at = Instant::now();
    assert_eq!(
        auth.header().await,
        Ok(HeaderValue::from_static("Bearer access-2"))
    );
    drop(auth);
    drop(session);

    let resumed = Authorization(Mode::Refresh(upstream.session(dir.path(), Some(INITIAL))?));
    assert_eq!(
        resumed.header().await,
        Ok(HeaderValue::from_static("Bearer access-3"))
    );
    assert_eq!(upstream.remaining().await, 0);
    Ok(())
}

#[tokio::test]
async fn preserves_credentials_on_temporary_failure_and_clears_revoked_token() -> Result<()> {
    let upstream = MockEndpoint::start([
        Step::error(
            INITIAL,
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
        ),
        Step::error(INITIAL, StatusCode::BAD_REQUEST, "refresh_token_reused"),
    ])
    .await?;
    let dir = private_dir()?;
    let session = upstream.session(dir.path(), Some(INITIAL))?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    assert_eq!(auth.header().await, Err(Failure::Unavailable));
    assert_eq!(auth.header().await, Err(Failure::Unavailable));
    assert_eq!(
        upstream.remaining().await,
        1,
        "temporary failures must be backed off"
    );
    assert_eq!(
        session
            .lock()
            .await
            .store
            .load()?
            .and_then(|r| r.refresh_token)
            .as_deref(),
        Some(INITIAL)
    );
    session.lock().await.retry_at = Instant::now();
    assert_eq!(auth.header().await, Err(Failure::Reauthorize));
    assert!(
        session
            .lock()
            .await
            .store
            .load()?
            .context("expected session marker")?
            .refresh_token
            .is_none()
    );
    drop(auth);
    drop(session);

    let resumed = Authorization(Mode::Refresh(upstream.session(dir.path(), Some(INITIAL))?));
    assert_eq!(resumed.header().await, Err(Failure::Reauthorize));
    Ok(())
}

#[tokio::test]
async fn saves_rotation_even_if_the_requester_disconnects() -> Result<()> {
    let arrived = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut step = Step::success(INITIAL, "access", "rotated");
    step.pause = Some((arrived.clone(), resume.clone()));
    let upstream = MockEndpoint::start([step]).await?;
    let dir = private_dir()?;
    let session = upstream.session(dir.path(), Some(INITIAL))?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    let caller = tokio::spawn({
        let auth = auth.clone();
        async move { auth.header().await }
    });
    timeout(Duration::from_secs(2), arrived.notified()).await?;
    caller.abort();
    let _ = caller.await;
    resume.notify_one();
    auth.close().await?;
    assert_eq!(
        session
            .lock()
            .await
            .store
            .load()?
            .and_then(|r| r.refresh_token)
            .as_deref(),
        Some("rotated")
    );
    Ok(())
}

struct Step {
    refresh_token: &'static str,
    status: StatusCode,
    body: Value,
    pause: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl Step {
    fn success(refresh_token: &'static str, access_token: &str, next_refresh_token: &str) -> Self {
        Self {
            refresh_token,
            status: StatusCode::OK,
            body: json!({"refresh_token": next_refresh_token, "access_token": access_token, "expires_in": 3600, "token_type": "Bearer", "scope": PLAN_SCOPE}),
            pause: None,
        }
    }

    fn error(refresh_token: &'static str, status: StatusCode, code: &str) -> Self {
        Self {
            refresh_token,
            status,
            body: json!({"error": code}),
            pause: None,
        }
    }
}

struct MockEndpoint {
    endpoint: Url,
    steps: Arc<Mutex<VecDeque<Step>>>,
}

impl MockEndpoint {
    async fn start(steps: impl IntoIterator<Item = Step>) -> Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let endpoint = Url::parse(&format!("http://{}/token", listener.local_addr()?))?;
        let steps = Arc::new(Mutex::new(steps.into_iter().collect::<VecDeque<_>>()));
        let expected = steps.clone();
        let router = Router::new().route(
            "/token",
            post(move |body: Bytes| async move {
                let step = expected
                    .lock()
                    .await
                    .pop_front()
                    .expect("unexpected refresh attempt");
                let form: BTreeMap<_, _> = url::form_urlencoded::parse(&body).collect();
                assert_eq!(form.len(), 4);
                assert_eq!(form["grant_type"], "refresh_token");
                assert_eq!(form["client_id"], ID);
                assert_eq!(form["refresh_token"], step.refresh_token);
                assert_eq!(form["resource"], RESOURCE);
                if let Some((arrived, resume)) = step.pause {
                    arrived.notify_one();
                    resume.notified().await;
                }
                (step.status, Json(step.body)).into_response()
            }),
        );
        tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self { endpoint, steps })
    }

    fn session(&self, dir: &Path, token: Option<&str>) -> Result<Arc<Mutex<Session>>> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        Ok(Arc::new(Mutex::new(Session::open(
            dir,
            ID,
            token.map(str::to_owned),
            http,
            self.endpoint.clone(),
        )?)))
    }

    async fn remaining(&self) -> usize {
        self.steps.lock().await.len()
    }
}
