use std::collections::VecDeque;

use axum::{Json, Router, body::Bytes, http::StatusCode, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::Notify, time::timeout};

use super::*;

const INITIAL: &str = "initial-refresh";

#[test]
fn redis_url_prefers_the_canonical_value_then_kv_url() {
    for (entries, expected) in [
        (vec![(REDIS_URL, "redis"), (KV_URL, "kv")], "redis"),
        (vec![(REDIS_URL, ""), (KV_URL, "kv")], "kv"),
        (vec![(KV_URL, "kv")], "kv"),
    ] {
        let mut settings = entries
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        apply_redis_url_fallback(&mut settings);
        assert_eq!(
            settings,
            BTreeMap::from([(REDIS_URL.to_owned(), expected.to_owned())])
        );
    }
}

#[tokio::test]
async fn automatic_refresh_requires_redis_but_manual_mode_does_not() -> Result<()> {
    let error = Authorization::from_settings(BTreeMap::new())
        .await
        .err()
        .context("Expected missing Redis configuration")?;
    assert_eq!(
        error.to_string(),
        "Set REDIS_URL for automatic refresh, or MODX_ACCESS_TOKEN for manual mode"
    );
    let manual_settings = [
        (ACCESS_TOKEN.to_owned(), "manual-access".to_owned()),
        (REDIS_URL.to_owned(), "unused".to_owned()),
    ]
    .into();
    let auth = Authorization::from_settings(manual_settings).await?;
    assert_eq!(
        auth.header(None).await,
        Ok(HeaderValue::from_static("Bearer manual-access"))
    );
    Ok(())
}

#[test]
fn imports_only_credentials_needed_for_refresh() -> Result<()> {
    let input = json!({
        "client_id": "oaiapp_test", "refresh_token": "latest-refresh", "scope": PLAN_SCOPE,
        "access_token": "not-persisted", "id_token": "not-persisted"
    });
    let credentials = read_import(input.to_string().as_bytes())?;
    assert_eq!(credentials.client_id, "oaiapp_test");
    assert_eq!(credentials.refresh_token, "latest-refresh");
    assert!(
        read_import(br#"{"client_id":"oaiapp_test","refresh_token":null}"#.as_slice()).is_err()
    );
    assert!(read_import(br#"{"client_id":"oaiapp_test","refresh_token":"token","scope":"openid offline_access"}"#.as_slice()).is_err());
    Ok(())
}

#[test]
fn access_cache_refreshes_before_expiry() -> Result<()> {
    let response: RefreshResponse =
        serde_json::from_value(Step::success(INITIAL, "access", "replacement").body)?;
    let started = Instant::now();
    let (rotated, access) = response.into_tokens(started);
    let access = access.expect("valid test access token");
    assert_eq!(rotated, "replacement");
    assert_eq!(access.header, "Bearer access");
    assert!(access.header.is_sensitive());
    assert_eq!(access.expires_at, started + Duration::from_secs(3600));
    assert_eq!(access.refresh_at, started + Duration::from_secs(3540));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn shares_cached_access_and_resumes_with_the_latest_rotation() -> Result<()> {
    let redis = TestRedis::from_env()?;
    let upstream = MockEndpoint::start(
        &redis.client_id,
        [
            Step::success(INITIAL, "access-1", "refresh-1"),
            Step::success("refresh-1", "access-2", "refresh-2"),
            Step::success("refresh-2", "access-3", "refresh-3"),
        ],
    )
    .await?;
    let session = upstream.session(&redis, Some(INITIAL)).await?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    let (first, second) = tokio::join!(auth.header(None), auth.header(None));
    assert_eq!(first, Ok(HeaderValue::from_static("Bearer access-1")));
    assert_eq!(second, first);
    assert_eq!(upstream.remaining().await, 2);

    let fields = session.lock().await.store.fields().await?;
    assert_eq!(fields["refresh_token"], "refresh-1");
    assert!(!fields.values().any(|value| value.contains("access-1")));
    session
        .lock()
        .await
        .access
        .as_mut()
        .expect("cached access exists")
        .refresh_at = Instant::now();
    assert_eq!(
        auth.header(None).await,
        Ok(HeaderValue::from_static("Bearer access-2"))
    );
    drop(auth);
    drop(session);

    let resumed = upstream.session(&redis, Some(INITIAL)).await?;
    let auth = Authorization(Mode::Refresh(resumed.clone()));
    assert_eq!(
        auth.header(None).await,
        Ok(HeaderValue::from_static("Bearer access-3"))
    );
    assert_eq!(upstream.remaining().await, 0);
    resumed.lock().await.store.delete().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn preserves_credentials_on_temporary_failure_and_clears_revoked_token() -> Result<()> {
    let redis = TestRedis::from_env()?;
    let upstream = MockEndpoint::start(
        &redis.client_id,
        [
            Step::error(
                INITIAL,
                StatusCode::SERVICE_UNAVAILABLE,
                "temporarily_unavailable",
            ),
            Step::error(INITIAL, StatusCode::BAD_REQUEST, "refresh_token_reused"),
        ],
    )
    .await?;
    let session = upstream.session(&redis, Some(INITIAL)).await?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    assert_eq!(auth.header(None).await, Err(Failure::Unavailable));
    assert_eq!(auth.header(None).await, Err(Failure::Unavailable));
    assert_eq!(
        upstream.remaining().await,
        1,
        "temporary failures must be backed off"
    );
    let fields = session.lock().await.store.fields().await?;
    assert_eq!(fields["refresh_token"], INITIAL);
    assert!(fields["claim"].is_empty());
    session.lock().await.retry_at = Instant::now();
    assert_eq!(auth.header(None).await, Err(Failure::Reauthorize));
    assert!(session.lock().await.store.fields().await?["refresh_token"].is_empty());
    drop(auth);
    drop(session);

    let resumed = upstream.session(&redis, Some(INITIAL)).await?;
    let auth = Authorization(Mode::Refresh(resumed.clone()));
    assert_eq!(auth.header(None).await, Err(Failure::Reauthorize));
    resumed.lock().await.store.delete().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn serializes_refreshes_across_servers_even_if_the_caller_disconnects() -> Result<()> {
    let redis = TestRedis::from_env()?;
    let arrived = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut step = Step::success(INITIAL, "access-1", "rotated-1");
    step.pause = Some((arrived.clone(), resume.clone()));
    let upstream = MockEndpoint::start(
        &redis.client_id,
        [step, Step::success("rotated-1", "access-2", "rotated-2")],
    )
    .await?;
    let session = upstream.session(&redis, Some(INITIAL)).await?;
    let competitor = upstream.session(&redis, None).await?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    let other = Authorization(Mode::Refresh(competitor.clone()));
    let (scheduled, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let spawner = RefreshSpawner::new(move |task| {
        let _ = scheduled.send(task);
    });
    let caller = tokio::spawn({
        let auth = auth.clone();
        async move { auth.header(Some(&spawner)).await }
    });
    let task = timeout(Duration::from_secs(2), tasks.recv())
        .await?
        .context("Refresh must be handed off to the host")?;
    let refresh = tokio::spawn(task);
    timeout(Duration::from_secs(2), arrived.notified()).await?;
    assert_eq!(other.header(None).await, Err(Failure::RefreshInProgress));
    assert_eq!(upstream.remaining().await, 1);
    caller.abort();
    let _ = caller.await;
    resume.notify_one();
    timeout(Duration::from_secs(2), refresh).await??;
    auth.close().await?;
    assert_eq!(
        session.lock().await.store.fields().await?["refresh_token"],
        "rotated-1"
    );
    competitor.lock().await.retry_at = Instant::now();
    assert_eq!(
        other.header(None).await,
        Ok(HeaderValue::from_static("Bearer access-2"))
    );
    assert_eq!(upstream.remaining().await, 0);
    session.lock().await.store.delete().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn an_uncertain_exchange_leaves_a_claim_and_does_not_replay_the_token() -> Result<()> {
    let redis = TestRedis::from_env()?;
    let step = Step {
        refresh_token: INITIAL,
        status: StatusCode::OK,
        body: json!({"access_token":"missing-replacement"}),
        pause: None,
    };
    let upstream = MockEndpoint::start(&redis.client_id, [step]).await?;
    let session = upstream.session(&redis, Some(INITIAL)).await?;
    let auth = Authorization(Mode::Refresh(session.clone()));
    assert_eq!(auth.header(None).await, Err(Failure::RefreshUncertain));
    drop(auth);
    drop(session);

    let resumed = upstream.session(&redis, Some(INITIAL)).await?;
    let fields = resumed.lock().await.store.fields().await?;
    assert_eq!(fields["refresh_token"], INITIAL);
    assert!(!fields["claim"].is_empty());
    let auth = Authorization(Mode::Refresh(resumed.clone()));
    assert_eq!(auth.header(None).await, Err(Failure::RefreshInProgress));
    resumed.lock().await.store.delete().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn redis_commit_is_owner_checked_and_idempotent() -> Result<()> {
    let redis = TestRedis::from_env()?;
    let store = Store::open_for_test(&redis.url, &redis.client_id, Some(INITIAL)).await?;
    let attempt = store.prepare_claim().await?;
    assert!(matches!(store.claim(&attempt).await?, Claim::Acquired(token) if token == INITIAL));
    assert!(matches!(store.claim(&attempt).await?, Claim::Acquired(token) if token == INITIAL));
    assert!(!store.finish(Uuid::new_v4(), &Update::Revoke).await?);
    assert!(
        store
            .finish(attempt.owner, &Update::Rotate("rotated".into()))
            .await?
    );
    assert!(
        store
            .finish(attempt.owner, &Update::Rotate("stale-retry".into()))
            .await?
    );
    assert!(matches!(store.claim(&attempt).await?, Claim::Changed));
    let fresh = store.prepare_claim().await?;
    assert!(matches!(store.claim(&fresh).await?, Claim::Acquired(token) if token == "rotated"));
    assert!(store.finish(fresh.owner, &Update::Keep).await?);
    assert!(matches!(store.claim(&attempt).await?, Claim::Changed));
    assert_eq!(store.fields().await?["refresh_token"], "rotated");
    store.delete().await?;
    Ok(())
}

struct TestRedis {
    url: String,
    client_id: String,
}

impl TestRedis {
    fn from_env() -> Result<Self> {
        Ok(Self {
            url: env::var("MODX_TEST_REDIS_URL")
                .context("Set MODX_TEST_REDIS_URL to a test Redis database")?,
            client_id: format!("oaiapp_modx_test_{}", Uuid::new_v4().simple()),
        })
    }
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
    async fn start(client_id: &str, steps: impl IntoIterator<Item = Step>) -> Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let endpoint = Url::parse(&format!("http://{}/token", listener.local_addr()?))?;
        let steps = Arc::new(Mutex::new(steps.into_iter().collect::<VecDeque<_>>()));
        let expected = steps.clone();
        let client_id = client_id.to_owned();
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
                assert_eq!(form["client_id"], client_id);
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

    async fn session(&self, redis: &TestRedis, token: Option<&str>) -> Result<Arc<Mutex<Session>>> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let store = Store::open_for_test(&redis.url, &redis.client_id, token).await?;
        let session = Session::new(store, http, self.endpoint.clone());
        Ok(Arc::new(Mutex::new(session)))
    }

    async fn remaining(&self) -> usize {
        self.steps.lock().await.len()
    }
}
