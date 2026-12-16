//! Anthropic message threads: validate the prefix before appending new input.

use std::collections::BTreeSet;

use axum::{
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{super::history, error, error_with_code};

const BETA: &str = "message-threads-2026-08-12";
const FIXED: [&str; 5] = [
    "model",
    "thinking",
    "output_config",
    "tool_choice",
    "cache_control",
];

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Create {},
    Continue { previous_message_id: String },
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    fixed: Map<String, Value>,
    tools: Option<Value>,
    input: Vec<Value>,
}

pub(super) struct Pending {
    turn: history::Turn,
    snapshot: Snapshot,
}

impl Pending {
    pub fn id(&self) -> &str {
        self.turn.id()
    }

    pub fn take_prefix(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.snapshot.input)
    }

    pub fn retain_input(&mut self, mut request: Map<String, Value>) {
        if let Some(Value::Array(input)) = request.remove("input") {
            self.snapshot.input = input;
        }
    }

    pub async fn commit(mut self, output: impl IntoIterator<Item = Value>) {
        self.snapshot.input.extend(output);
        self.turn.commit(self.snapshot).await;
    }
}

pub(super) async fn abort(pending: Option<Pending>) {
    if let Some(pending) = pending {
        pending.turn.release().await;
    }
}

pub(super) async fn prepare(
    store: Option<&history::Store>,
    headers: &HeaderMap,
    body: &mut Map<String, Value>,
) -> Result<Option<Pending>, Response> {
    let Some(thread) = body.remove("thread") else {
        return Ok(None);
    };
    let betas: BTreeSet<_> = headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .collect();
    if !betas.contains(BETA) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "thread requires the message-threads-2026-08-12 beta",
        ));
    }
    let store = store.ok_or_else(|| {
        error_with_code(
            StatusCode::BAD_REQUEST,
            "Message threads are disabled",
            Some("thread_unsupported_request"),
        )
    })?;
    let thread: Request = serde_json::from_value(thread)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "Invalid thread request"))?;
    // Compare fixed fields as sent, before translation discards cache markers or
    // maps different thinking configurations to the same OpenAI effort.
    let mut fixed = Map::new();
    fixed.insert("anthropic-beta".into(), json!(betas));
    for name in FIXED {
        if let Some(value) = body.get(name) {
            fixed.insert(name.to_owned(), value.clone());
        }
    }
    let (turn, snapshot) = match thread {
        Request::Create {} => (
            store.create(),
            Snapshot {
                fixed,
                tools: body.get("tools").cloned(),
                input: Vec::new(),
            },
        ),
        Request::Continue {
            previous_message_id,
        } => {
            if previous_message_id.trim().is_empty() {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "Expected a nonempty previous_message_id",
                ));
            }
            if body.contains_key("system") || body.contains_key("tools") {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "Omit system and tools on a thread continuation",
                ));
            }
            let previous = previous_message_id
                .strip_prefix("msg_")
                .ok_or_else(|| rejection(history::Error::Missing))?;
            let (turn, snapshot) = store
                .resume::<Snapshot>(previous)
                .await
                .map_err(rejection)?;
            if snapshot.fixed != fixed {
                let fields: Vec<_> = FIXED
                    .into_iter()
                    .chain(["anthropic-beta"])
                    .filter(|key| fixed.get(*key) != snapshot.fixed.get(*key))
                    .collect();
                turn.release().await;
                return Err(error_with_code(
                    StatusCode::BAD_REQUEST,
                    &format!("Changed thread fields: {}", fields.join(", ")),
                    Some("thread_fingerprint_mismatch"),
                ));
            }
            if let Some(tools) = &snapshot.tools {
                body.insert("tools".into(), tools.clone());
            }
            (turn, snapshot)
        }
    };
    Ok(Some(Pending { turn, snapshot }))
}

fn rejection(error: history::Error) -> Response {
    let (status, code, message) = match error {
        history::Error::Missing => (
            StatusCode::NOT_FOUND,
            "thread_not_found",
            "Cannot continue this thread",
        ),
        history::Error::Advanced => (
            StatusCode::BAD_REQUEST,
            "thread_already_continued",
            "This message was already continued",
        ),
        history::Error::Busy => (
            StatusCode::BAD_REQUEST,
            "thread_continue_in_flight",
            "This message is being continued",
        ),
    };
    error_with_code(status, message, Some(code))
}
