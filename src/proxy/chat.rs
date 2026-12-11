//! Chat Completions wire formats backed by a stateless Responses SSE request.

use std::{collections::BTreeMap, convert::Infallible, pin::pin, sync::Arc};

use axum::{
    Extension, Json, Router,
    extract::{State, rejection::JsonRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response, Sse, sse::Event},
    routing::post,
};
use eventsource_stream::Eventsource;
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use vercel_runtime::AppState;

use super::{Proxy, api_error, passthrough, response_headers, upstream_response};

mod request;
#[cfg(test)]
mod tests;

pub(super) const PATH: &str = "/v1/chat/completions";

pub(super) fn router() -> Router<Arc<Proxy>> {
    Router::new().route(PATH, post(completions))
}

async fn completions(
    State(proxy): State<Arc<Proxy>>,
    vercel: Option<Extension<AppState>>,
    body: Result<Json<request::ChatRequest>, JsonRejection>,
) -> Response {
    let request = match body {
        Ok(Json(request)) => request,
        Err(error) => {
            let status = match error.status() {
                StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
                status => status,
            };
            return api_error(status, "invalid_request_error", &error.body_text());
        }
    };
    let request = match request.translate() {
        Ok(request) => request,
        Err(error) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &error.to_string(),
            );
        }
    };
    let upstream = match upstream_response(&proxy, &request.request, vercel.as_deref()).await {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => return passthrough(response),
        Err(error) => return error,
    };
    let mut headers = response_headers(upstream.headers());
    let is_sse = headers.remove(header::CONTENT_TYPE).is_some_and(|value| {
        value
            .to_str()
            .ok()
            .and_then(|value| value.split(';').next())
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/event-stream"))
    });
    if !is_sse {
        return (
            StatusCode::BAD_GATEWAY,
            headers,
            Json(StreamError::protocol("Expected a Responses event stream").payload()),
        )
            .into_response();
    }
    if request.stream {
        (headers, Sse::new(chunks(upstream, request.include_usage))).into_response()
    } else {
        match completed(upstream).await {
            Ok(completion) => (headers, Json(completion.into_chat())).into_response(),
            Err(error) => (StatusCode::BAD_GATEWAY, headers, Json(error.payload())).into_response(),
        }
    }
}

fn events(upstream: reqwest::Response) -> impl Stream<Item = Result<UpstreamEvent, StreamError>> {
    upstream.bytes_stream().eventsource().map(|event| {
        let event = event.map_err(|_| StreamError::protocol("Could not read the Responses event stream"))?;
        let event = serde_json::from_str(&event.data)
            .map_err(|_| StreamError::protocol("Invalid event in the Responses stream"))?;
        match event {
            UpstreamEvent::Failed { response } => Err(StreamError::from_provider(response.error)),
            UpstreamEvent::Error { code, message, param } => Err(StreamError(json!({"type":"server_error", "code":code, "message":message, "param":param}))),
            UpstreamEvent::Incomplete { response } => Err(StreamError(json!({
                "type": "server_error", "message": "OpenAI returned an incomplete response",
                "code": response.incomplete_details.map_or_else(|| "response_incomplete".to_owned(), |details| details.reason),
            }))),
            event => Ok(event),
        }
    })
}

async fn completed(upstream: reqwest::Response) -> Result<Completion, StreamError> {
    let mut events = pin!(events(upstream));
    while let Some(event) = events.next().await {
        if let UpstreamEvent::Completed { response } = event? {
            return Ok(response);
        }
    }
    Err(StreamError::ended())
}

fn chunks(
    upstream: reqwest::Response,
    include_usage: bool,
) -> impl Stream<Item = Result<Event, Infallible>> {
    async_stream::stream! {
        let mut events = pin!(events(upstream));
        let mut state = StreamState::default();
        while let Some(event) = events.next().await {
            let result = event.and_then(|event| state.accept(event, include_usage));
            match result {
                Ok(batch) => {
                    for frame in batch.frames {
                        yield Ok(Event::default().data(frame.to_string()));
                    }
                    if batch.done {
                        yield Ok(Event::default().data("[DONE]"));
                        return;
                    }
                }
                Err(error) => {
                    yield Ok(Event::default().data(error.payload().to_string()));
                    return;
                }
            }
        }
        yield Ok(Event::default().data(StreamError::ended().payload().to_string()));
    }
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum UpstreamEvent {
    #[serde(rename = "response.created")]
    Created { response: Identity },
    #[serde(rename = "response.output_text.delta")]
    TextDelta { delta: String },
    #[serde(rename = "response.refusal.delta")]
    RefusalDelta { delta: String },
    #[serde(rename = "response.output_item.added")]
    ItemAdded { output_index: usize, item: Item },
    #[serde(rename = "response.function_call_arguments.delta")]
    ArgumentsDelta { output_index: usize, delta: String },
    #[serde(rename = "response.completed")]
    Completed { response: Completion },
    #[serde(rename = "response.failed")]
    Failed { response: FailedResponse },
    #[serde(rename = "response.incomplete")]
    Incomplete { response: IncompleteResponse },
    #[serde(rename = "error")]
    Error {
        code: Option<String>,
        message: String,
        param: Option<String>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct FailedResponse {
    error: Option<Value>,
}

#[derive(Deserialize)]
struct IncompleteResponse {
    incomplete_details: Option<IncompleteDetails>,
}

#[derive(Deserialize)]
struct IncompleteDetails {
    reason: String,
}

struct StreamError(Value);

impl StreamError {
    fn protocol(message: &str) -> Self {
        Self(json!({"type":"server_error", "message":message}))
    }

    fn from_provider(error: Option<Value>) -> Self {
        match error {
            Some(error) if error.is_object() => Self(error),
            _ => Self::protocol("OpenAI reported that the response failed"),
        }
    }

    fn ended() -> Self {
        Self::protocol("Responses stream ended before response.completed")
    }

    fn payload(self) -> Value {
        json!({"error":self.0})
    }
}

#[derive(Deserialize)]
struct Identity {
    id: String,
    model: String,
    created_at: u64,
}

impl Identity {
    fn envelope(&self, object: &str, choices: Value) -> Value {
        json!({
            "id": format!("chatcmpl-{}", self.id), "model": self.model, "created": self.created_at,
            "object": object, "choices": choices,
        })
    }

    fn chunk(&self, delta: Value, finish: Option<&str>, include_usage: bool) -> Value {
        let mut chunk = self.envelope(
            "chat.completion.chunk",
            json!([{"index":0,"delta":delta,"finish_reason":finish}]),
        );
        if include_usage {
            chunk["usage"] = Value::Null;
        }
        chunk
    }
}

#[derive(Deserialize)]
struct Completion {
    #[serde(flatten)]
    identity: Identity,
    output: Vec<Item>,
    usage: Option<Usage>,
}

impl Completion {
    fn finish_reason(&self) -> &str {
        if self
            .output
            .iter()
            .any(|item| matches!(item, Item::FunctionCall(_)))
        {
            "tool_calls"
        } else {
            "stop"
        }
    }

    fn into_chat(self) -> Value {
        let mut text = String::new();
        let mut refusal = String::new();
        let mut calls = Vec::new();
        for item in &self.output {
            match item {
                Item::Message { content } => {
                    for part in content {
                        match part {
                            Content::OutputText { text: part } => text.push_str(part),
                            Content::Refusal { refusal: part } => refusal.push_str(part),
                            Content::Other => {}
                        }
                    }
                }
                Item::FunctionCall(call) => calls.push(call.chat()),
                Item::Other => {}
            }
        }
        let mut message =
            json!({"role":"assistant", "content":nonempty(text), "refusal":nonempty(refusal)});
        if !calls.is_empty() {
            message["tool_calls"] = json!(calls);
        }
        let mut chat = self.identity.envelope(
            "chat.completion",
            json!([{"index":0,"message":message,"finish_reason":self.finish_reason()}]),
        );
        if let Some(usage) = self.usage {
            chat["usage"] = usage.chat();
        }
        chat
    }
}

fn nonempty(text: String) -> Option<String> {
    (!text.is_empty()).then_some(text)
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Item {
    Message {
        content: Vec<Content>,
    },
    FunctionCall(FunctionCall),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Content {
    OutputText {
        text: String,
    },
    Refusal {
        refusal: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct FunctionCall {
    call_id: String,
    name: String,
    #[serde(default)]
    arguments: String,
}

impl FunctionCall {
    fn chat(&self) -> Value {
        json!({"id":self.call_id,"type":"function","function":{"name":self.name,"arguments":self.arguments}})
    }
}

#[derive(Deserialize)]
struct Usage {
    input_tokens: u64,
    output_tokens: u64,
    total_tokens: u64,
    input_tokens_details: Option<serde_json::Map<String, Value>>,
    output_tokens_details: Option<serde_json::Map<String, Value>>,
}

impl Usage {
    fn chat(self) -> Value {
        let mut usage = json!({"prompt_tokens":self.input_tokens,"completion_tokens":self.output_tokens,"total_tokens":self.total_tokens});
        if let Some(details) = self.input_tokens_details {
            usage["prompt_tokens_details"] = json!(details);
        }
        if let Some(details) = self.output_tokens_details {
            usage["completion_tokens_details"] = json!(details);
        }
        usage
    }
}

#[derive(Default)]
struct StreamState {
    identity: Option<Identity>,
    calls: BTreeMap<usize, StreamCall>,
}

struct StreamCall {
    index: usize,
    call: FunctionCall,
}

#[derive(Default)]
struct Batch {
    frames: Vec<Value>,
    done: bool,
}

impl StreamState {
    fn accept(&mut self, event: UpstreamEvent, include_usage: bool) -> Result<Batch, StreamError> {
        let mut batch = Batch::default();
        let delta = match event {
            UpstreamEvent::Created { response } => {
                if self.identity.is_some() {
                    return Err(StreamError::protocol("Duplicate response.created"));
                }
                self.identity = Some(response);
                Some(json!({"role":"assistant","content":""}))
            }
            UpstreamEvent::TextDelta { delta } => Some(json!({"content":delta})),
            UpstreamEvent::RefusalDelta { delta } => Some(json!({"refusal":delta})),
            UpstreamEvent::ItemAdded {
                output_index,
                item: Item::FunctionCall(call),
            } => Some(self.start_call(output_index, call)?),
            UpstreamEvent::ArgumentsDelta {
                output_index,
                delta,
            } => {
                let call = self.calls.get_mut(&output_index).ok_or_else(|| {
                    StreamError::protocol("Function argument delta without a function call")
                })?;
                call.call.arguments.push_str(&delta);
                Some(argument_delta(call.index, &delta))
            }
            UpstreamEvent::Completed { response } => {
                let identity = self.identity()?;
                if identity.id != response.identity.id {
                    return Err(StreamError::protocol(
                        "Response identity changed during the stream",
                    ));
                }
                let mut confirmed_calls = 0;
                for (output_index, item) in response.output.iter().enumerate() {
                    if let Item::FunctionCall(call) = item {
                        confirmed_calls += 1;
                        let seen = self.calls.get(&output_index).ok_or_else(|| {
                            StreamError::protocol(
                                "Completed function call did not start in the stream",
                            )
                        })?;
                        let remaining = call
                            .arguments
                            .strip_prefix(&seen.call.arguments)
                            .filter(|_| {
                                call.call_id == seen.call.call_id && call.name == seen.call.name
                            })
                            .ok_or_else(|| {
                                StreamError::protocol("Function call changed during the stream")
                            })?;
                        if !remaining.is_empty() {
                            batch.frames.push(identity.chunk(
                                argument_delta(seen.index, remaining),
                                None,
                                include_usage,
                            ));
                        }
                    }
                }
                if confirmed_calls != self.calls.len() {
                    return Err(StreamError::protocol(
                        "A streamed function call was missing from the completed response",
                    ));
                }
                batch.frames.push(identity.chunk(
                    json!({}),
                    Some(response.finish_reason()),
                    include_usage,
                ));
                if include_usage && let Some(usage) = response.usage {
                    let mut trailer = identity.envelope("chat.completion.chunk", json!([]));
                    trailer["usage"] = usage.chat();
                    batch.frames.push(trailer);
                }
                batch.done = true;
                None
            }
            _ => None,
        };
        if let Some(delta) = delta {
            batch
                .frames
                .push(self.identity()?.chunk(delta, None, include_usage));
        }
        Ok(batch)
    }

    fn identity(&self) -> Result<&Identity, StreamError> {
        self.identity
            .as_ref()
            .ok_or_else(|| StreamError::protocol("Missing response.created"))
    }

    fn start_call(
        &mut self,
        output_index: usize,
        call: FunctionCall,
    ) -> Result<Value, StreamError> {
        if self.calls.contains_key(&output_index) {
            return Err(StreamError::protocol(
                "Duplicate function call in the stream",
            ));
        }
        // Responses output indexes also count reasoning and text items. Chat tool indexes do not.
        let index = self.calls.len();
        let mut delta = call.chat();
        delta["index"] = json!(index);
        self.calls.insert(output_index, StreamCall { index, call });
        Ok(json!({"tool_calls":[delta]}))
    }
}

fn argument_delta(index: usize, arguments: &str) -> Value {
    json!({"tool_calls":[{"index":index,"function":{"arguments":arguments}}]})
}
