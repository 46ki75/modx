use std::{convert::Infallible, sync::Arc};

use anyhow::{Context, Result};
use axum::{
    body::Body,
    http::{HeaderMap, header},
};
use eventsource_stream::Eventsource;
use futures_util::stream;
use tokio::sync::Notify;

use super::{
    super::{PATH as RESPONSES, tests::MockProxy},
    *,
};

#[test]
fn maps_tool_history_and_preserves_forced_choice() -> Result<()> {
    let input: request::ChatRequest = serde_json::from_value(json!({
        "model":"test-model", "stream":true,
        "messages":[
            {"role":"system","content":"Be brief"},
            {"role":"user","content":[{"type":"text","text":"Look it up"}]},
            {"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"call_1","content":"tool output"}
        ],
        "tools":[
            {"type":"function","function":{"name":"lookup"}},
            {"type":"function","function":{"name":"other"}}
        ],
        "tool_choice":{"type":"function","function":{"name":"lookup"}},
        "response_format":{"type":"json_schema","json_schema":{"name":"answer","schema":{"type":"object"},"strict":true}}
    }))?;
    let translated = input.translate()?;
    let body = translated.request;
    assert!(translated.stream);
    assert_eq!(body["stream"], true);
    assert_eq!(body["store"], false);
    assert_eq!(
        body["input"],
        json!([
            {"role":"developer","content":"Be brief"},
            {"role":"user","content":"Look it up"},
            {"type":"function_call","call_id":"call_1","namespace":"modx","name":"lookup","arguments":"{}"},
            {"type":"function_call_output","call_id":"call_1","output":"tool output"}
        ])
    );
    assert_eq!(body["tool_choice"], "required");
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["tools"][0]["type"], "namespace");
    assert_eq!(
        body["tools"][0]["tools"],
        json!([{"type":"function","name":"lookup","strict":false}])
    );
    assert_eq!(
        body["text"]["format"],
        json!({"type":"json_schema","name":"answer","schema":{"type":"object"},"strict":true})
    );
    Ok(())
}

#[tokio::test]
async fn streams_text_and_tool_deltas_before_completion() -> Result<()> {
    let finished = Arc::new(Notify::new());
    let signal = finished.clone();
    let upstream = Router::new().route(RESPONSES, post(move |headers: HeaderMap, Json(body): Json<Value>| async move {
        assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
        assert_responses_request(&body);
        let prefix = sse(&[
            json!({"type":"response.created","response":identity()}),
            json!({"type":"response.output_text.delta","delta":"héllo"}),
            json!({"type":"response.output_item.added","output_index":2,"item": function_call("")}),
            json!({"type":"response.function_call_arguments.delta","output_index":2,"delta":"{"}),
        ]);
        let split = prefix.find('é').expect("multibyte test text exists") + 1;
        let start = stream::iter([
            Ok::<_, Infallible>(prefix.as_bytes()[..split].to_vec()),
            Ok(prefix.as_bytes()[split..].to_vec()),
        ]);
        let end = stream::once(async move {
            signal.notified().await;
            Ok(sse(&[completion()]).into_bytes())
        });
        ([ (header::CONTENT_TYPE, "text/event-stream; charset=utf-8"), (header::HeaderName::from_static("x-request-id"), "req_chat") ], Body::from_stream(start.chain(end)))
    }));
    let proxy = MockProxy::start(upstream).await?;
    let mut request = input("test-model");
    request["stream"] = json!(true);
    request["stream_options"] = json!({"include_usage":true});
    let response = proxy
        .post(PATH)
        .json(&request)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    assert_eq!(response.headers()["x-request-id"], "req_chat");
    let mut events = Box::pin(response.bytes_stream().eventsource());
    let first: Vec<_> = events.by_ref().take(4).collect().await;
    let first = first
        .into_iter()
        .map(|event| Ok(serde_json::from_str::<Value>(&event?.data)?))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(first.len(), 4);
    assert_eq!(first[0]["object"], "chat.completion.chunk");
    assert_eq!(first[0]["choices"][0]["delta"]["role"], "assistant");
    assert_eq!(first[1]["choices"][0]["delta"]["content"], "héllo");
    assert!(first[1]["usage"].is_null());
    assert_eq!(
        first[2]["choices"][0]["delta"]["tool_calls"][0],
        json!({"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":""}})
    );
    assert_eq!(
        first[3]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "{"
    );

    finished.notify_one();
    let remaining: Vec<_> = events
        .map(|event| event.map(|event| event.data))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<std::result::Result<_, _>>()?;
    assert_eq!(remaining.len(), 4);
    let suffix: Value = serde_json::from_str(&remaining[0])?;
    assert_eq!(
        suffix["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "\"x\":1}"
    );
    let finish: Value = serde_json::from_str(&remaining[1])?;
    assert_eq!(finish["choices"][0]["finish_reason"], "tool_calls");
    let usage: Value = serde_json::from_str(&remaining[2])?;
    assert_eq!(usage["choices"], json!([]));
    assert_eq!(usage["usage"]["prompt_tokens"], 3);
    assert_eq!(usage["id"], first[0]["id"]);
    assert_eq!(remaining[3], "[DONE]");
    Ok(())
}

#[tokio::test]
async fn buffers_completed_chat_and_preserves_upstream_errors() -> Result<()> {
    let upstream = Router::new().route(RESPONSES, post(|Json(body): Json<Value>| async move {
        assert_eq!(body["stream"], true);
        assert_eq!(body["store"], false);
        match body["model"].as_str().expect("model is forwarded") {
            "test-model" => ([ (header::CONTENT_TYPE, "text/event-stream") ], sse(&[completion()])).into_response(),
            "rate-limited" => (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "10")], Json(json!({"error":{"code":"rate_limit"}}))).into_response(),
            "failed" => ([ (header::CONTENT_TYPE, "text/event-stream") ], sse(&[json!({"type":"response.failed","response":{"error":{"code":"subscription_sharing_usage_limit_exceeded","message":"Limit reached"}}})])).into_response(),
            "truncated" => ([ (header::CONTENT_TYPE, "text/event-stream") ], sse(&[json!({"type":"response.created","response":identity()})])).into_response(),
            model => panic!("unexpected upstream request: {model}"),
        }
    }));
    let proxy = MockProxy::start(upstream).await?;
    let message: Value = proxy
        .post(PATH)
        .json(&input("test-model"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(message["object"], "chat.completion");
    assert_eq!(message["choices"][0]["message"]["content"], "héllo");
    assert_eq!(message["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        message["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"x\":1}"
    );
    assert_eq!(message["usage"]["total_tokens"], 5);
    assert_eq!(
        message["usage"]["prompt_tokens_details"]["cached_tokens"],
        1
    );

    let limited = proxy.post(PATH).json(&input("rate-limited")).send().await?;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()[header::RETRY_AFTER], "10");
    assert_eq!(
        limited.json::<Value>().await?["error"]["code"],
        "rate_limit"
    );

    let failed = proxy.post(PATH).json(&input("failed")).send().await?;
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        failed.json::<Value>().await?["error"]["code"],
        "subscription_sharing_usage_limit_exceeded"
    );
    let mut truncated = input("truncated");
    truncated["stream"] = json!(true);
    let body = proxy
        .post(PATH)
        .json(&truncated)
        .send()
        .await?
        .text()
        .await?;
    assert!(body.contains("ended before response.completed"));
    assert!(!body.contains("[DONE]"));

    let mut unsupported = input("must-not-hit-upstream");
    unsupported["temperature"] = json!(0.5);
    let rejected = proxy.post(PATH).json(&unsupported).send().await?;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    assert!(
        rejected.json::<Value>().await?["error"]["message"]
            .as_str()
            .context("expected a request error")?
            .contains("temperature")
    );
    Ok(())
}

fn identity() -> Value {
    json!({"id":"resp_test", "created_at":123, "model":"test-model"})
}

fn function_call(arguments: &str) -> Value {
    json!({"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":arguments})
}

fn completion() -> Value {
    let mut response = identity();
    response["output"] = json!([
        {"type":"reasoning"},
        {"type":"message","content":[{"type":"output_text","text":"héllo"}]},
        function_call("{\"x\":1}")
    ]);
    response["usage"] = json!({"input_tokens":3,"output_tokens":2,"total_tokens":5,"input_tokens_details":{"cached_tokens":1}});
    json!({"type":"response.completed", "response":response})
}

fn input(model: &str) -> Value {
    json!({"model":model,"messages":[{"role":"system","content":"Be brief"},{"role":"user","content":"Hi"}],
        "tools":[{"type":"function","function":{"name":"lookup"}}]})
}

fn assert_responses_request(body: &Value) {
    assert_eq!(body["stream"], true);
    assert_eq!(body["store"], false);
    assert_eq!(body["input"][0]["role"], "developer");
    assert_eq!(body["input"][1]["content"], "Hi");
    assert_eq!(body["tools"][0]["tools"][0]["name"], "lookup");
    assert!(body.get("stream_options").is_none());
}

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| format!("data: {event}\r\n\r\n"))
        .collect()
}
