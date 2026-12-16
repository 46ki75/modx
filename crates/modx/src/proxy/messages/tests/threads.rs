use tokio::sync::mpsc;

use super::*;

fn create() -> Value {
    let mut body = input();
    body["thread"] = json!({"type":"create"});
    body
}

fn continuation(id: &str) -> Value {
    let mut body = input();
    body["thread"] = json!({"type":"continue","previous_message_id":id});
    body
}

fn post_thread(proxy: &MockProxy, body: &Value) -> reqwest::RequestBuilder {
    proxy
        .post(PATH)
        .header("anthropic-beta", THREADS_BETA)
        .json(body)
}

async fn rejected(proxy: &MockProxy, body: &Value, code: &str) -> Result<Value> {
    let response = post_thread(proxy, body).send().await?;
    let (status, kind) = if code == "thread_not_found" {
        (StatusCode::NOT_FOUND, "not_found_error")
    } else {
        (StatusCode::BAD_REQUEST, "invalid_request_error")
    };
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = response.json::<Value>().await?;
    assert_eq!(body["error"]["type"], kind);
    assert_eq!(body["error"]["details"]["error_code"], code);
    Ok(body)
}

#[tokio::test]
async fn rejects_invalid_threads_before_inference() -> Result<()> {
    // No Redis operation is needed for malformed or unknown cursors.
    let proxy = MockProxy::start_with_history(Router::new(), "redis://127.0.0.1:0").await?;
    for thread in [
        json!({"type":"continue"}),
        json!({"type":"continue","previous_message_id":""}),
        json!({"type":"create","previous_message_id":"msg_1"}),
        json!({"type":"branch"}),
        Value::Null,
    ] {
        let mut body = input();
        body["thread"] = thread;
        let response = post_thread(&proxy, &body).send().await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    for field in ["system", "tools"] {
        let mut body = continuation("msg_1");
        body[field] = Value::Null;
        assert_eq!(
            post_thread(&proxy, &body).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    rejected(&proxy, &continuation("msg_unknown"), "thread_not_found").await?;
    Ok(())
}

#[tokio::test]
async fn unavailable_storage_preserves_the_reply_and_requests_full_replay() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("redis://{}", listener.local_addr()?);
    let unavailable = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    let app = Router::new().route(RESPONSES, post(|| async { upstream(&[completion()]) }));
    let proxy = MockProxy::start_with_history(app, &url).await?;
    let reply = post_thread(&proxy, &create())
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(reply["content"][0]["text"], "héllo");
    let next = continuation(reply["id"].as_str().expect("threaded reply"));
    rejected(&proxy, &next, "thread_not_found").await?;
    unavailable.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn replays_tools_and_text_across_streamed_and_buffered_turns() -> Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        RESPONSES,
        post(move |Json(body): Json<Value>| {
            let tx = tx.clone();
            async move {
                tx.send(body).expect("request recorder");
                upstream(&[
                    json!({"type":"response.created","response":identity()}),
                    completion(),
                ])
            }
        }),
    );
    let url = std::env::var("MODX_TEST_REDIS_URL")?;
    let proxy = MockProxy::start_with_history(app.clone(), &url).await?;
    let peer = MockProxy::start_with_history(app, &url).await?;
    let mut body = create();
    body["stream"] = json!(true);
    body["system"] = json!("Instructions");
    body["tools"] = json!([{"name":"read","input_schema":{"type":"object"}}]);
    body["tool_choice"] = json!({"type":"tool", "name":"read"});
    body["thinking"] = json!({"type":"adaptive"});
    let response = post_thread(&proxy, &body)
        .header("anthropic-beta", "extra-beta")
        .send()
        .await?
        .error_for_status()?;
    let mut events = Box::pin(response.bytes_stream().eventsource());
    let start = events.next().await.expect("message_start")?;
    let start: Value = serde_json::from_str(&start.data)?;
    let first_id = start["message"]["id"].as_str().expect("message id");
    assert!(first_id.starts_with("msg_"));
    let mut next = continuation(first_id);
    next["max_tokens"] = json!(100);
    next["tool_choice"] = body["tool_choice"].clone();
    next["thinking"] = body["thinking"].clone();
    next["messages"] = json!([{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"file contents"}]}]);
    while events.next().await.expect("message_stop")?.event != "message_stop" {}
    let second = peer
        .post(PATH)
        .header("anthropic-beta", format!("extra-beta, {THREADS_BETA}"))
        .json(&next)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let second_id = second["id"].as_str().expect("second id");
    assert_ne!(first_id, second_id);
    rejected(&proxy, &next, "thread_already_continued").await?;
    let first = rx.try_recv()?;
    let mut expected = first.clone();
    expected["input"] = json!([
        {"role":"developer","content":"Instructions"},
        {"role":"user","content":[{"type":"input_text","text":"Hi"}]},
        {"role":"assistant","content":"héllo"},
        {"type":"function_call","name":"read","call_id":"call_1","namespace":"modx","arguments":"{\"path\":\"file\"}"},
        {"type":"function_call_output","call_id":"call_1","output":"file contents"}
    ]);
    assert_eq!(rx.try_recv()?, expected);
    assert_eq!(first["tools"][0]["tools"][0]["name"], "read");
    assert_eq!(first["store"], false);
    assert_eq!(first["stream"], true);
    for field in [
        "thread",
        "previous_response_id",
        "conversation",
        "max_output_tokens",
    ] {
        assert!(first.get(field).is_none());
    }
    next["thread"]["previous_message_id"] = json!(second_id);
    let mut changed = next.clone();
    changed["thinking"] = json!({"type":"enabled","budget_tokens":8192});
    let mismatch = rejected(&proxy, &changed, "thread_fingerprint_mismatch").await?;
    let message = mismatch["error"]["message"].as_str().expect("message");
    assert!(message.contains("anthropic-beta") && message.contains("thinking"));
    post_thread(&proxy, &next)
        .header("anthropic-beta", "extra-beta")
        .send()
        .await?
        .error_for_status()?;
    let third = rx.try_recv()?;
    assert_eq!(third["input"].as_array().expect("input").len(), 8);
    assert_eq!(third["input"][5], expected["input"][2]);
    assert_eq!(third["input"][6], expected["input"][3]);
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a test Redis database at MODX_TEST_REDIS_URL"]
async fn failed_continuations_leave_the_previous_message_retryable() -> Result<()> {
    let finish = Arc::new(Notify::new());
    let signal = finish.clone();
    let app = Router::new().route(
        RESPONSES,
        post(move |Json(body): Json<Value>| {
            let signal = signal.clone();
            async move {
                let input = body["input"].as_array().expect("input");
                match input.last().expect("new message")["content"][0]["text"].as_str() {
                    Some("http error") => StatusCode::TOO_MANY_REQUESTS.into_response(),
                    Some("broken") => {
                        let start =
                            sse(&[json!({"type":"response.created","response":identity()})]);
                        let stream = async_stream::stream! {
                            yield Ok::<_, Infallible>(start);
                            signal.notified().await;
                        };
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from_stream(stream),
                        )
                            .into_response()
                    }
                    _ => upstream(&[completion()]),
                }
            }
        }),
    );
    let proxy = MockProxy::start_with_history(app, &std::env::var("MODX_TEST_REDIS_URL")?).await?;
    let first = post_thread(&proxy, &create())
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let mut next = continuation(first["id"].as_str().expect("id"));
    next["messages"][0]["content"] = json!("http error");
    assert_eq!(
        post_thread(&proxy, &next).send().await?.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    next["messages"][0]["content"] = json!("broken");
    next["stream"] = json!(true);
    let response = post_thread(&proxy, &next)
        .send()
        .await?
        .error_for_status()?;
    let mut events = Box::pin(response.bytes_stream().eventsource());
    let start = events.next().await.expect("message_start")?;
    let start: Value = serde_json::from_str(&start.data)?;
    let premature = continuation(start["message"]["id"].as_str().expect("id"));
    rejected(&proxy, &premature, "thread_not_found").await?;
    rejected(&proxy, &next, "thread_continue_in_flight").await?;
    finish.notify_one();
    assert_eq!(events.next().await.expect("error")?.event, "error");
    assert!(events.next().await.is_none());
    rejected(&proxy, &premature, "thread_not_found").await?;
    next["stream"] = json!(false);
    next["messages"][0]["content"] = json!("retry");
    post_thread(&proxy, &next)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
