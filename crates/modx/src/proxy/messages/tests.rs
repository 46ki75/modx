use std::convert::Infallible;

use anyhow::Result;
use axum::{body::Body, http::HeaderMap};
use eventsource_stream::Eventsource;
use futures_util::{StreamExt, stream};
use tokio::sync::Notify;

use super::{
    super::{
        PATH as RESPONSES,
        tests::{MockProxy, PROXY_SECRET},
    },
    *,
};

fn input() -> Value {
    json!({"model":"test-model", "max_tokens":16384, "messages":[{"role":"user","content":"Hi"}]})
}

fn translate(body: Value) -> Result<Value> {
    let request: request::MessageRequest = serde_json::from_value(body)?;
    Ok(Value::Object(request.translate(Vec::new())?))
}

#[test]
fn translates_pi_tool_history_images_and_adaptive_effort() -> Result<()> {
    let image =
        json!({"type":"image", "source":{"type":"base64","media_type":"image/png","data":"AQID"}});
    let cache = json!({"type":"ephemeral", "ttl":"1h"});
    let request = translate(json!({
        "model":"test-model", "max_tokens":32768, "stream":true,
        "system":[{"type":"text","text":"System one"},{"type":"text","text":"System two","cache_control":cache}],
        "tools":[
            {"name":"read","description":"Read a file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}},"eager_input_streaming":true,"cache_control":cache},
            {"name":"write","input_schema":{"type":"object"}}
        ],
        "tool_choice":{"type":"tool","name":"read"},
        "messages":[
            {"role":"user","content":[{"type":"text","text":"Inspect"},image]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"not assistant text","signature":"opaque"},
                {"type":"text","text":"Checking"},{"type":"tool_use","id":"call_1","name":"read","input":{"path":"file"}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":[{"type":"text","text":"Here"},image]},
                {"type":"text","text":"Continue","cache_control":cache}]}
        ],
        "thinking":{"type":"adaptive","display":"summarized"},"output_config":{"effort":"xhigh"},
        "metadata":{"user_id":"private"},"cache_control":cache
    }))?;
    let picture =
        json!({"type":"input_image","detail":"auto","image_url":"data:image/png;base64,AQID"});
    assert_eq!(
        request,
        json!({
            "model":"test-model", "store":false, "stream":true, "reasoning":{"effort":"xhigh"},
            "input":[
                {"role":"developer","content":"System one\n\nSystem two"},
                {"role":"user","content":[{"type":"input_text","text":"Inspect"},picture]},
                {"role":"assistant","content":"Checking"},
                {"type":"function_call","call_id":"call_1","namespace":"modx","name":"read","arguments":"{\"path\":\"file\"}"},
                {"type":"function_call_output","call_id":"call_1","output":[{"type":"input_text","text":"Here"},picture]},
                {"role":"user","content":[{"type":"input_text","text":"Continue"}]}
            ],
            "tools":[{"type":"namespace","name":"modx","description":"Client-provided functions","tools":[
                {"name":"read","description":"Read a file","type":"function","strict":false,"parameters":{"type":"object","properties":{"path":{"type":"string"}}}}
            ]}],
            "tool_choice":"required","parallel_tool_calls":false
        })
    );
    Ok(())
}

#[test]
fn translates_thinking_budgets_and_parallel_tool_results() -> Result<()> {
    for (thinking, effort) in [
        (json!({"type":"disabled"}), "none"),
        (json!({"type":"enabled","budget_tokens":2048}), "low"),
        (json!({"type":"enabled","budget_tokens":8192}), "medium"),
        (json!({"type":"enabled","budget_tokens":16384}), "high"),
    ] {
        let mut body = input();
        body["thinking"] = thinking;
        assert_eq!(translate(body)?["reasoning"]["effort"], effort);
    }
    let mut body = input();
    body["tool_choice"] = json!({"type":"auto","disable_parallel_tool_use":true});
    body["messages"] = json!([{"role":"user","content":[
        {"type":"tool_result","tool_use_id":"call_1","content":"ok"},
        {"type":"tool_result","tool_use_id":"call_2","content":"missing", "is_error":true}
    ]}]);
    let request = translate(body)?;
    assert_eq!(request["parallel_tool_calls"], false);
    assert_eq!(request["input"][0]["output"], "ok");
    assert_eq!(request["input"][1]["output"], "Tool error: missing");
    Ok(())
}

fn identity() -> Value {
    json!({"id":"resp_123", "model":"test-model-snapshot", "created_at":1})
}

fn call(arguments: &str) -> Value {
    json!({"type":"function_call","name":"read","call_id":"call_1","arguments":arguments})
}

fn completion() -> Value {
    let mut response = identity();
    response["output"] = json!([
        {"type":"reasoning"},
        {"type":"message","content":[{"type":"output_text","text":"héllo"}]},
        call("{\"path\":\"file\"}"),
    ]);
    response["usage"] = json!({"input_tokens":100,"input_tokens_details":{"cached_tokens":80},"output_tokens":10,"output_tokens_details":{"reasoning_tokens":3},"total_tokens":110});
    json!({"type":"response.completed", "response":response})
}

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| format!("event: response\ndata: {event}\n\n"))
        .collect()
}

fn upstream(events: &[Value]) -> Response {
    (
        [(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")],
        sse(events),
    )
        .into_response()
}

#[tokio::test]
async fn buffers_anthropic_json_and_scopes_x_api_key_to_messages() -> Result<()> {
    let app = Router::new().route(
        RESPONSES,
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
            assert!(!headers.contains_key("x-api-key"));
            assert_eq!(body["stream"], true);
            assert_eq!(body["store"], false);
            upstream(&[completion()])
        }),
    );
    let proxy = MockProxy::start(app).await?;
    for (path, key) in [(PATH, "bad"), (RESPONSES, PROXY_SECRET)] {
        let rejected = proxy
            .client
            .post(proxy.endpoint(path))
            .header("x-api-key", key)
            .json(&input())
            .send()
            .await?;
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
        let body = rejected.json::<Value>().await?;
        if path == PATH {
            assert_eq!(body["type"], "error");
        }
        assert_eq!(body["error"]["type"], "authentication_error");
    }
    let response = proxy
        .client
        .post(proxy.endpoint(PATH))
        .header("x-api-key", PROXY_SECRET)
        .header("anthropic-version", "2023-06-01")
        .json(&input())
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        response.json::<Value>().await?,
        json!({
            "id":"msg_resp_123","type":"message","role":"assistant","model":"test-model",
            "content":[{"type":"text","text":"héllo"},{"type":"tool_use","name":"read","id":"call_1","input":{"path":"file"}}],
            "stop_reason":"tool_use","stop_sequence":null,
            "usage":{"input_tokens":20,"cache_read_input_tokens":80,"cache_creation_input_tokens":0,"output_tokens":10,"output_tokens_details":{"thinking_tokens":3}}
        })
    );
    Ok(())
}

#[tokio::test]
async fn streams_named_text_and_tool_events_before_completion() -> Result<()> {
    let finish = Arc::new(Notify::new());
    let signal = finish.clone();
    let app = Router::new().route(RESPONSES, post(move || async move {
        let prefix = sse(&[
            json!({"type":"response.created","response":identity()}),
            json!({"type":"response.output_text.delta","delta":"héllo"}),
            json!({"type":"response.output_item.added","output_index":2,"item":call("")}),
            json!({"type":"response.function_call_arguments.delta","output_index":2,"delta":"{"}),
        ]);
        let split = prefix.find('é').expect("multibyte fixture") + 1;
        let start = stream::iter([Ok::<_,Infallible>(prefix.as_bytes()[..split].to_vec()),Ok(prefix.as_bytes()[split..].to_vec())]);
        let end = stream::once(async move {
            signal.notified().await;
            Ok(sse(&[completion()]).into_bytes())
        });
        ([("content-type","text/event-stream"),("x-request-id","req_1")], Body::from_stream(start.chain(end)))
    }));
    let proxy = MockProxy::start(app).await?;
    let mut body = input();
    body["stream"] = json!(true);
    let response = proxy
        .post(PATH)
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers()["request-id"], "req_1");
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut stream = Box::pin(response.bytes_stream().eventsource());
    let mut frames = Vec::new();
    while let Some(frame) = stream.next().await {
        let frame = frame?;
        let value: Value = serde_json::from_str(&frame.data)?;
        assert_eq!(value["type"], frame.event);
        frames.push(value);
        if frames.len() == 6 {
            finish.notify_one();
        }
    }
    assert_eq!(
        frames
            .iter()
            .map(|f| f["type"].as_str().expect("event type"))
            .collect::<Vec<_>>(),
        [
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop"
        ]
    );
    assert_eq!(frames[0]["message"]["id"], "msg_resp_123");
    assert_eq!(frames[2]["delta"]["text"], "héllo");
    assert_eq!(frames[4]["index"], 1);
    assert_eq!(
        frames[4]["content_block"],
        json!({"type":"tool_use","name":"read","id":"call_1","input":{}})
    );
    assert_eq!(
        frames[5]["delta"],
        json!({"type":"input_json_delta","partial_json":"{"})
    );
    assert_eq!(frames[6]["delta"]["partial_json"], "\"path\":\"file\"}");
    assert_eq!(frames[8]["delta"]["stop_reason"], "tool_use");
    assert_eq!(frames[8]["usage"]["input_tokens"], 20);
    assert_eq!(frames[8]["usage"]["cache_read_input_tokens"], 80);
    Ok(())
}

#[tokio::test]
async fn completes_text_and_overlapping_calls_without_interleaving_blocks() -> Result<()> {
    let app = Router::new().route(RESPONSES, post(|Json(body): Json<Value>| async move {
        let mut events = vec![json!({"type":"response.created","response":identity()})];
        let mut done = completion();
        if body["model"] == "parallel" {
            let mut second = call("");
            second["call_id"] = json!("call_2");
            events.extend([
                json!({"type":"response.output_item.added","output_index":0,"item":call("")}),
                json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"{"}),
                json!({"type":"response.output_item.added","output_index":1,"item":second}),
                json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{}"}),
                json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"}"}),
            ]);
            second["arguments"] = json!("{}");
            done["response"]["output"] = json!([call("{}"),second]);
        } else {
            events.extend([
                json!({"type":"response.output_text.delta","delta":"hé"}),
                json!({"type":"response.output_text.delta","delta":"ll"}),
            ]);
            done["response"]["output"] = json!([{"type":"message","content":[{"type":"output_text","text":"héllo"}]}]);
        }
        events.push(done);
        upstream(&events)
    }));
    let proxy = MockProxy::start(app).await?;
    for model in ["parallel", "text"] {
        let mut request = input();
        request["model"] = json!(model);
        request["stream"] = json!(true);
        let response = proxy
            .post(PATH)
            .json(&request)
            .send()
            .await?
            .error_for_status()?;
        let mut frames = Box::pin(response.bytes_stream().eventsource());
        let mut active = false;
        let mut contents = Vec::new();
        let mut reason = Value::Null;
        while let Some(frame) = frames.next().await {
            let frame = frame?;
            let data: Value = serde_json::from_str(&frame.data)?;
            match frame.event.as_str() {
                "content_block_start" => {
                    assert!(!active);
                    active = true;
                    assert_eq!(data["index"], contents.len());
                    contents.push(String::new());
                }
                "content_block_delta" => {
                    assert!(active);
                    let delta = &data["delta"];
                    let text = delta["text"]
                        .as_str()
                        .or_else(|| delta["partial_json"].as_str())
                        .expect("delta");
                    contents.last_mut().expect("block").push_str(text);
                }
                "content_block_stop" => {
                    assert!(active);
                    active = false;
                }
                "message_delta" => reason = data["delta"]["stop_reason"].clone(),
                "message_start" | "message_stop" => assert!(!active),
                _ => panic!("unexpected event: {data}"),
            }
        }
        if model == "parallel" {
            assert_eq!(contents, ["{}", "{}"]);
            assert_eq!(reason, "tool_use");
        } else {
            assert_eq!(contents, ["héllo"]);
            assert_eq!(reason, "end_turn");
        }
    }
    Ok(())
}

mod threads;

const THREADS_BETA: &str = "message-threads-2026-08-12";

#[tokio::test]
async fn unconfigured_history_tells_pi_to_retry_statelessly() -> Result<()> {
    let proxy = MockProxy::start(Router::new()).await?;
    let mut body = input();
    body["thread"] = json!({"type":"create"});
    let response = proxy
        .post(PATH)
        .header("anthropic-beta", THREADS_BETA)
        .json(&body)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let error = response.json::<Value>().await?;
    assert_eq!(
        error["error"]["details"]["error_code"],
        "thread_unsupported_request"
    );
    Ok(())
}

#[tokio::test]
async fn rejects_unsupported_requests_and_translates_errors() -> Result<()> {
    let app = Router::new().route(
        RESPONSES,
        post(|Json(body): Json<Value>| async move {
            match body["model"].as_str().expect("requested model") {
                "limited" => (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "5")],
                    Json(json!({"error":{"message":"slow down"}})),
                )
                    .into_response(),
                "truncated" => {
                    upstream(&[json!({"type":"response.created","response":identity()})])
                }
                "failed" => upstream(&[
                    json!({"type":"response.failed","response":{"error":{"message":"failed"}}}),
                ]),
                "wrong-type" => Json(json!({})).into_response(),
                "invalid-arguments" => {
                    let mut event = completion();
                    event["response"]["output"][2] = call("not json");
                    upstream(&[event])
                }
                _ => panic!("rejected request reached OpenAI"),
            }
        }),
    );
    let proxy = MockProxy::start(app).await?;
    for (field, value) in [
        (
            "thread",
            json!({"type":"continue","previous_message_id":"msg_old"}),
        ),
        ("max_tokens", json!(0)),
        ("messages", json!([])),
        (
            "messages",
            json!([{"role":"user","content":[{"type":"tool_use","id":"id","name":"f","input":{}}]}]),
        ),
    ] {
        let mut request = input();
        request[field] = value;
        let rejected = proxy.post(PATH).json(&request).send().await?;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let payload = rejected.json::<Value>().await?;
        assert_eq!(payload["error"]["type"], "invalid_request_error");
        if field == "thread" {
            assert!(
                payload["error"]["message"]
                    .as_str()
                    .expect("message")
                    .contains("thread")
            );
        }
    }
    let mut request = input();
    request["model"] = json!("limited");
    let limited = proxy.post(PATH).json(&request).send().await?;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()[header::RETRY_AFTER], "5");
    assert_eq!(
        limited.json::<Value>().await?,
        json!({"type":"error","error":{"type":"rate_limit_error","message":"slow down"}})
    );
    for model in ["wrong-type", "invalid-arguments", "failed", "truncated"] {
        request["model"] = json!(model);
        let error = proxy.post(PATH).json(&request).send().await?;
        assert_eq!(error.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(error.json::<Value>().await?["error"]["type"], "api_error");
    }
    for model in ["failed", "truncated"] {
        request["model"] = json!(model);
        request["stream"] = json!(true);
        let body = proxy.post(PATH).json(&request).send().await?.text().await?;
        assert!(body.contains("event: error"));
        assert!(!body.contains("message_stop"));
    }
    Ok(())
}
