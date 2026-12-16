use std::{convert::Infallible, future::ready, net::Ipv4Addr};

use futures_util::{StreamExt, stream};
use tokio::sync::Notify;

use super::*;
use crate::bind_tcp;

const FIRST: &str = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n";
const LAST: &str = "data: {\"type\":\"response.completed\"}\n\n";
pub(super) const PROXY_SECRET: &str = "test-proxy-secret-0123456789abcdef";

pub(super) struct MockProxy {
    pub(super) client: reqwest::Client,
    address: SocketAddr,
    tasks: [tokio::task::JoinHandle<std::io::Result<()>>; 2],
}

impl MockProxy {
    pub(super) async fn start(upstream_app: Router) -> Result<Self> {
        let key = ProxyKey::new(Some(PROXY_SECRET.into()))?;
        Self::start_with_auth(upstream_app, ClientAuth::ApiKey(key), None).await
    }

    pub(super) async fn start_with_history(upstream_app: Router, url: &str) -> Result<Self> {
        let auth = ClientAuth::ApiKey(ProxyKey::new(Some(PROXY_SECRET.into()))?);
        let history = history::Store::new(url, &auth)?;
        Self::start_with_auth(upstream_app, auth, Some(history)).await
    }

    async fn start_with_auth(
        upstream_app: Router,
        auth: ClientAuth,
        history: Option<history::Store>,
    ) -> Result<Self> {
        let upstream_listener = bind_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;
        let upstream = Url::parse(&format!("http://{}{PATH}", upstream_listener.local_addr()?))?;
        let listener = bind_tcp((Ipv4Addr::LOCALHOST, 0).into()).await?;
        let address = listener.local_addr()?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let proxy = Proxy {
            upstream,
            http: client.clone(),
            authorization: Authorization::from_access_token("test-token")?,
            history,
        };
        Ok(Self {
            client,
            address,
            tasks: [
                tokio::spawn(async move { axum::serve(upstream_listener, upstream_app).await }),
                tokio::spawn(async move {
                    let service =
                        router(proxy, auth).into_make_service_with_connect_info::<SocketAddr>();
                    axum::serve(listener, service).await
                }),
            ],
        })
    }

    pub(super) fn endpoint(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    pub(super) fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.client
            .post(self.endpoint(path))
            .bearer_auth(PROXY_SECRET)
    }
}

impl Drop for MockProxy {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[tokio::test]
async fn invocation_uses_the_host_ip_extension_but_not_raw_headers() -> Result<()> {
    let (mut parts, _) = Request::builder()
        .header("x-vercel-forwarded-for", "192.0.2.1")
        .body(())?
        .into_parts();
    let invocation = Invocation::from_request_parts(&mut parts, &()).await?;
    assert_eq!(invocation.source_ip, None);

    let ip: IpAddr = "2001:db8::1".parse()?;
    parts.extensions.insert(ip);
    let invocation = Invocation::from_request_parts(&mut parts, &()).await?;
    assert_eq!(invocation.source_ip, Some(ip));
    Ok(())
}

#[tokio::test]
async fn logs_only_invocation_metadata_once_per_upstream_attempt() -> Result<()> {
    let logs = tempfile::NamedTempFile::new()?;
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(logs.reopen()?)
        .with_env_filter("modx=info")
        .finish();
    // With only one dispatcher, tracing can cache a parallel test thread's lack
    // of interest when that thread reaches the shared callsite first.
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let _guard = tracing::subscriber::set_default(subscriber);
    let upstream = Router::new().route(PATH, post(|| async { StatusCode::TOO_MANY_REQUESTS }));
    let proxy = MockProxy::start(upstream).await?;

    let rejected = proxy.post(PATH).json(&json!({"store":true})).send().await?;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    for (path, body) in [
        (
            PATH,
            json!({"model":"one", "input":"private", "reasoning":{"effort":"high"}}),
        ),
        (
            chat::PATH,
            json!({
                "model":"two", "messages":[{"role":"user", "content":"private"}],
                "reasoning_effort":"low"
            }),
        ),
        (
            messages::PATH,
            json!({"model":"pi", "max_tokens":8192, "messages":[{"role":"user","content":"private"}],
                "thinking":{"type":"adaptive"}, "output_config":{"effort":"high"}}),
        ),
        (PATH, json!({"model":"three"})),
        (
            PATH,
            json!({"model":"bad\nlabel", "reasoning":{"effort":"a".repeat(257)}}),
        ),
    ] {
        let response = proxy
            .post(path)
            .header("x-vercel-forwarded-for", "192.0.2.1")
            .header("x-forwarded-for", "192.0.2.2")
            .query(&[("key", "private")])
            .json(&body)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    let output = std::fs::read_to_string(logs.path())?;
    let mut lines = output.lines();
    for mut expected in [
        json!({"endpoint":PATH, "model":"one", "reasoning_effort":"high"}),
        json!({"endpoint":chat::PATH, "model":"two", "reasoning_effort":"low"}),
        json!({"endpoint":messages::PATH, "model":"pi", "reasoning_effort":"high"}),
        json!({"endpoint":PATH, "model":"three"}),
        json!({"endpoint":PATH}),
    ] {
        expected["message"] = json!("inference");
        expected["source_ip"] = json!("127.0.0.1");
        let event: Value = serde_json::from_str(lines.next().context("missing invocation")?)?;
        assert_eq!(event["level"], "INFO");
        assert_eq!(event["fields"], expected);
    }
    assert_eq!(lines.next(), None);
    Ok(())
}

#[tokio::test]
async fn proxies_sse_and_errors_over_tcp_with_a_separate_bearer() -> Result<()> {
    let finish = Arc::new(Notify::new());
    let events = finish.clone();
    let upstream_app = Router::new().route(
        PATH,
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
                assert_eq!(body["stream"], true);
                assert_eq!(body["store"], false);
                if body["model"] == "rate-limited" {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, "10")],
                        Json(json!({"error": {"code": "rate_limit"}})),
                    )
                        .into_response();
                }
                assert_eq!(body["model"], "test-model");
                assert_eq!(
                    body["input"],
                    json!([{ "role": "user", "content": "say hello" }])
                );
                let stream = stream::once(ready(Ok::<_, Infallible>(FIRST))).chain(stream::once(
                    async move {
                        events.notified().await;
                        Ok(LAST)
                    },
                ));
                (
                    [
                        ("content-type", "text/event-stream"),
                        (REQUEST_ID, "req_test"),
                    ],
                    Body::from_stream(stream),
                )
                    .into_response()
            },
        ),
    );
    let proxy = MockProxy::start(upstream_app).await?;
    for request in [json!({"stream": false}), json!({"store": true})] {
        let rejected = proxy.post(PATH).json(&request).send().await?;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    }

    let mut response = proxy
        .post(PATH)
        .json(&json!({"model": "test-model", "input": [{"role": "user", "content": "say hello"}]}))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    assert_eq!(response.headers()[REQUEST_ID], "req_test");
    let mut first = Vec::new();
    while first.len() < FIRST.len() {
        first.extend_from_slice(
            &response
                .chunk()
                .await?
                .context("stream ended before first event")?,
        );
    }
    assert_eq!(first, FIRST.as_bytes());
    finish.notify_one();
    assert_eq!(response.text().await?, LAST);

    let limited = proxy
        .post(PATH)
        .json(&json!({"model": "rate-limited"}))
        .send()
        .await?;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()[header::RETRY_AFTER], "10");
    assert_eq!(
        limited.json::<Value>().await?["error"]["code"],
        "rate_limit"
    );

    Ok(())
}

#[tokio::test]
async fn adapters_decode_responses_sse_without_a_content_type() -> Result<()> {
    let upstream = Router::new().route(
        PATH,
        post(|| async {
            let mut response = json!({"id":"resp_1", "model":"test-model", "created_at":1});
            let created = json!({"type":"response.created", "response":response});
            response["output"] =
                json!([{"type":"message","content":[{"type":"output_text","text":"hello"}]}]);
            let done = json!({"type":"response.completed", "response":response});
            // A bare Body, unlike a String response, does not set Content-Type.
            Body::from(format!("data: {created}\n\n{FIRST}data: {done}\n\n"))
        }),
    );
    let proxy = MockProxy::start(upstream).await?;
    let mut request = json!({"model":"test-model", "messages":[{"role":"user","content":"Hi"}]});
    let chat = proxy
        .post(chat::PATH)
        .json(&request)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        chat.json::<Value>().await?["choices"][0]["message"]["content"],
        "hello"
    );

    request["max_tokens"] = json!(4096);
    request["stream"] = json!(true);
    let response = proxy
        .post(messages::PATH)
        .query(&[("beta", "true")])
        .json(&request)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = response.text().await?;
    assert!(body.contains("event: message_start"));
    assert!(body.contains(r#""text":"hello""#));
    assert!(body.contains("event: message_stop"));
    Ok(())
}

#[tokio::test]
async fn loopback_escape_hatch_accepts_all_routes_without_a_key() -> Result<()> {
    let upstream = Router::new().route(
        PATH,
        post(|headers: HeaderMap| async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
            StatusCode::TOO_MANY_REQUESTS
        }),
    );
    let proxy = MockProxy::start_with_auth(upstream, ClientAuth::LoopbackWithoutKey, None).await?;
    for (path, body) in [
        (PATH, json!({"model":"test-model","input":[]})),
        (
            messages::PATH,
            json!({"model":"test-model","max_tokens":256,"messages":[{"role":"user","content":"Hi"}]}),
        ),
        (
            chat::PATH,
            json!({"model":"test-model","messages":[{"role":"user","content":"Hi"}]}),
        ),
    ] {
        let request = || proxy.client.post(proxy.endpoint(path)).json(&body);
        assert_eq!(
            request().send().await?.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        let rejected = request()
            .header(header::HOST, "other.example")
            .send()
            .await?;
        assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    }
    Ok(())
}

#[tokio::test]
async fn all_routes_reject_missing_and_incorrect_keys() -> Result<()> {
    let proxy = MockProxy::start(Router::new()).await?;
    for path in [PATH, chat::PATH, messages::PATH] {
        for token in [None, Some("wrong-key")] {
            let mut request = proxy.client.post(proxy.endpoint(path)).json(&json!({}));
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            let response = request.send().await?;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.headers()[header::WWW_AUTHENTICATE],
                "Bearer realm=\"modx\""
            );
        }
    }
    Ok(())
}
