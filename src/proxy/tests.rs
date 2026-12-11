use std::{convert::Infallible, future::ready, net::Ipv4Addr};

use futures_util::{StreamExt, stream};
use tokio::sync::Notify;

use super::*;
use crate::bind_tcp;

const FIRST: &str = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n";
const LAST: &str = "data: {\"type\":\"response.completed\"}\n\n";
const PROXY_SECRET: &str = "test-proxy-secret-0123456789abcdef";

pub(super) struct MockProxy {
    pub(super) client: reqwest::Client,
    address: SocketAddr,
    tasks: [tokio::task::JoinHandle<std::io::Result<()>>; 2],
}

impl MockProxy {
    pub(super) async fn start(upstream_app: Router) -> Result<Self> {
        let key = ProxyKey::new(Some(PROXY_SECRET.into()))?;
        Self::start_with_auth(upstream_app, ClientAuth::ApiKey(key)).await
    }

    async fn start_with_auth(upstream_app: Router, auth: ClientAuth) -> Result<Self> {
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
        };
        Ok(Self {
            client,
            address,
            tasks: [
                tokio::spawn(async move { axum::serve(upstream_listener, upstream_app).await }),
                tokio::spawn(async move { axum::serve(listener, router(proxy, auth)).await }),
            ],
        })
    }

    fn endpoint(&self, path: &str) -> String {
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
async fn loopback_escape_hatch_accepts_both_routes_without_a_key() -> Result<()> {
    let upstream = Router::new().route(
        PATH,
        post(|headers: HeaderMap| async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
            StatusCode::TOO_MANY_REQUESTS
        }),
    );
    let proxy = MockProxy::start_with_auth(upstream, ClientAuth::LoopbackWithoutKey).await?;
    for (path, body) in [
        (PATH, json!({"model":"test-model","input":[]})),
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
async fn both_loopback_routes_reject_missing_and_incorrect_keys() -> Result<()> {
    let proxy = MockProxy::start(Router::new()).await?;
    for path in [PATH, chat::PATH] {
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
