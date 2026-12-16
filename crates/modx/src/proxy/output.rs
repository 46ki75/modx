//! Decode the Responses SSE protocol once for both downstream wire formats.

use std::pin::pin;

use axum::http::{HeaderMap, header};
use eventsource_stream::Eventsource;
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use serde_json::{Map, Value, json};

pub(super) fn take_event_stream(headers: &mut HeaderMap) -> bool {
    // ChatGPT plan responses can stream SSE without a Content-Type. In that case
    // let the event decoder validate the body; still reject an explicit mismatch.
    headers.remove(header::CONTENT_TYPE).is_none_or(|value| {
        value
            .to_str()
            .ok()
            .and_then(|value| value.split(';').next())
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/event-stream"))
    })
}

pub(super) fn events(
    upstream: reqwest::Response,
) -> impl Stream<Item = Result<UpstreamEvent, StreamError>> {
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

pub(super) async fn completed(upstream: reqwest::Response) -> Result<Completion, StreamError> {
    let mut events = pin!(events(upstream));
    while let Some(event) = events.next().await {
        if let UpstreamEvent::Completed { response } = event? {
            return Ok(response);
        }
    }
    Err(StreamError::ended())
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub(super) enum UpstreamEvent {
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
pub(super) struct FailedResponse {
    error: Option<Value>,
}

#[derive(Deserialize)]
pub(super) struct IncompleteResponse {
    incomplete_details: Option<IncompleteDetails>,
}

#[derive(Deserialize)]
struct IncompleteDetails {
    reason: String,
}

pub(super) struct StreamError(pub Value);

impl StreamError {
    pub fn protocol(message: &str) -> Self {
        Self(json!({"type":"server_error", "message":message}))
    }

    fn from_provider(error: Option<Value>) -> Self {
        match error {
            Some(error) if error.is_object() => Self(error),
            _ => Self::protocol("OpenAI reported that the response failed"),
        }
    }

    pub fn ended() -> Self {
        Self::protocol("Responses stream ended before response.completed")
    }

    pub fn payload(self) -> Value {
        json!({"error":self.0})
    }
}

#[derive(Deserialize)]
pub(super) struct Identity {
    pub id: String,
    pub model: String,
    pub created_at: u64,
}

#[derive(Deserialize)]
pub(super) struct Completion {
    #[serde(flatten)]
    pub identity: Identity,
    pub output: Vec<Item>,
    pub usage: Option<Usage>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Item {
    Message {
        content: Vec<Content>,
    },
    FunctionCall(FunctionCall),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Content {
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
pub(super) struct FunctionCall {
    pub call_id: String,
    pub name: String,
    #[serde(default)]
    pub arguments: String,
}

impl FunctionCall {
    pub fn remaining_after(&self, seen: &Self) -> Result<&str, StreamError> {
        self.arguments
            .strip_prefix(&seen.arguments)
            .filter(|_| self.call_id == seen.call_id && self.name == seen.name)
            .ok_or_else(|| StreamError::protocol("Function call changed during the stream"))
    }
}

#[derive(Deserialize)]
pub(super) struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub input_tokens_details: Option<Map<String, Value>>,
    pub output_tokens_details: Option<Map<String, Value>>,
}
