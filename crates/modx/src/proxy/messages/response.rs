//! Anthropic content blocks and named server-sent events.

use std::{convert::Infallible, pin::pin};

use axum::response::sse::Event;
use futures_util::{Stream, StreamExt};
use serde_json::{Map, Value, json};

use super::{
    super::{
        input,
        output::{
            Completion, Content, FunctionCall, Item, StreamError, UpstreamEvent, Usage, completed,
            events,
        },
    },
    error_payload,
    thread::{self, Pending},
};

enum Block {
    Text(String),
    Tool {
        output_index: usize,
        call: FunctionCall,
    },
}

fn tool_input(call: &FunctionCall) -> Result<Map<String, Value>, StreamError> {
    serde_json::from_str(&call.arguments)
        .map_err(|_| StreamError::protocol("Expected a JSON object for tool input"))
}

impl Block {
    fn content(&self, start: bool) -> Result<Value, StreamError> {
        match self {
            Self::Text(text) => Ok(json!({"type":"text", "text":if start { "" } else { text }})),
            Self::Tool { call, .. } => {
                let input = if start { Map::new() } else { tool_input(call)? };
                Ok(json!({"type":"tool_use", "id":call.call_id, "name":call.name, "input":input}))
            }
        }
    }

    fn data(&self) -> &str {
        match self {
            Self::Text(text) => text,
            Self::Tool { call, .. } => &call.arguments,
        }
    }

    fn remaining_after(&self, seen: &Self) -> Result<&str, StreamError> {
        match (self, seen) {
            (Self::Text(text), Self::Text(prefix)) => text
                .strip_prefix(prefix)
                .ok_or_else(|| StreamError::protocol("Text changed during the stream")),
            (
                Self::Tool { output_index, call },
                Self::Tool {
                    output_index: index,
                    call: prefix,
                },
            ) if index == output_index => call.remaining_after(prefix),
            _ => Err(StreamError::protocol("Output changed during the stream")),
        }
    }

    fn start(&self, index: usize) -> Result<Event, StreamError> {
        Ok(event(
            "content_block_start",
            json!({"index":index,"content_block":self.content(true)?}),
        ))
    }

    fn delta(&self, index: usize, data: &str) -> Event {
        match self {
            Self::Text(_) => text_delta(index, data),
            Self::Tool { .. } => input_delta(index, data),
        }
    }
}

fn text_delta(index: usize, text: &str) -> Event {
    event(
        "content_block_delta",
        json!({"index":index,"delta":{"type":"text_delta","text":text}}),
    )
}

fn input_delta(index: usize, data: &str) -> Event {
    event(
        "content_block_delta",
        json!({"index":index,"delta":{"type":"input_json_delta","partial_json":data}}),
    )
}

fn blocks(output: Vec<Item>) -> Vec<Block> {
    let mut blocks = Vec::new();
    for (output_index, item) in output.into_iter().enumerate() {
        match item {
            Item::FunctionCall(call) => blocks.push(Block::Tool { output_index, call }),
            Item::Message { content } => {
                for part in content {
                    let text = match part {
                        Content::OutputText { text } => text,
                        Content::Refusal { refusal } => refusal,
                        Content::Other => continue,
                    };
                    if let Some(Block::Text(previous)) = blocks.last_mut() {
                        previous.push_str(&text);
                    } else {
                        blocks.push(Block::Text(text));
                    }
                }
            }
            Item::Other => {}
        }
    }
    blocks
}

fn usage(usage: Option<Usage>) -> Value {
    let Some(usage) = usage else {
        return json!({"input_tokens":0,"output_tokens":0});
    };
    // OpenAI includes cache hits in input_tokens. Pi adds them separately for Messages.
    let cached = usage
        .input_tokens_details
        .as_ref()
        .and_then(|v| v.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(usage.input_tokens);
    let mut result = json!({
        "input_tokens":usage.input_tokens - cached, "output_tokens":usage.output_tokens,
        "cache_read_input_tokens":cached, "cache_creation_input_tokens":0,
    });
    if let Some(tokens) = usage
        .output_tokens_details
        .as_ref()
        .and_then(|v| v.get("reasoning_tokens"))
        .and_then(Value::as_u64)
    {
        result["output_tokens_details"] = json!({"thinking_tokens":tokens});
    }
    result
}

fn message(id: &str, model: &str, pending: Option<&Pending>) -> Value {
    let id = pending.map_or(id, Pending::id);
    json!({"id":format!("msg_{id}"),"type":"message","role":"assistant","model":model,
        "content":[],"stop_reason":null,"stop_sequence":null,"usage":usage(None)})
}

fn stop_reason(blocks: &[Block]) -> &'static str {
    if blocks.iter().any(|b| matches!(b, Block::Tool { .. })) {
        "tool_use"
    } else {
        "end_turn"
    }
}

async fn commit(pending: Option<Pending>, blocks: Vec<Block>) {
    if let Some(thread) = pending {
        // Replay only what the client received, not upstream reasoning or item IDs.
        thread
            .commit(blocks.into_iter().map(|block| match block {
                Block::Text(text) => json!({"role":"assistant", "content":text}),
                Block::Tool { call, .. } => {
                    input::function_call(call.call_id, call.name, call.arguments)
                }
            }))
            .await;
    }
}

pub(super) async fn buffered(
    upstream: reqwest::Response,
    model: &str,
    pending: Option<Pending>,
) -> Result<Value, StreamError> {
    let result = completed(upstream)
        .await
        .and_then(|response| buffer(response, model, pending.as_ref()));
    match result {
        Ok((message, blocks)) => {
            commit(pending, blocks).await;
            Ok(message)
        }
        Err(error) => {
            thread::abort(pending).await;
            Err(error)
        }
    }
}

fn buffer(
    response: Completion,
    model: &str,
    pending: Option<&Pending>,
) -> Result<(Value, Vec<Block>), StreamError> {
    let mut result = message(&response.identity.id, model, pending);
    let blocks = blocks(response.output);
    result["content"] = Value::Array(
        blocks
            .iter()
            .map(|b| b.content(false))
            .collect::<Result<_, _>>()?,
    );
    result["stop_reason"] = json!(stop_reason(&blocks));
    result["usage"] = usage(response.usage);
    Ok((result, blocks))
}

fn event(name: &'static str, mut body: Value) -> Event {
    body["type"] = json!(name);
    Event::default().event(name).data(body.to_string())
}

fn stop(index: usize) -> Event {
    event("content_block_stop", json!({"index":index}))
}

#[derive(Default)]
struct State {
    id: Option<String>,
    sent: Vec<Block>,
    // Anthropic blocks are sequential. If parallel calls overlap, finish from the
    // authoritative output on response.completed rather than interleaving JSON.
    deferred: bool,
}

impl State {
    fn start(&mut self, block: Block, frames: &mut Vec<Event>) -> Result<(), StreamError> {
        let index = self.sent.len();
        if let Some(previous) = self.sent.last() {
            if let Block::Tool { call, .. } = previous
                && tool_input(call).is_err()
            {
                self.deferred = true;
                return Ok(());
            }
            frames.push(stop(index - 1));
        }
        frames.push(block.start(index)?);
        if !block.data().is_empty() {
            frames.push(block.delta(index, block.data()));
        }
        self.sent.push(block);
        Ok(())
    }

    fn accept(
        &mut self,
        input: UpstreamEvent,
        model: &str,
        pending: Option<&Pending>,
    ) -> Result<Vec<Event>, StreamError> {
        let mut frames = Vec::new();
        match input {
            UpstreamEvent::Created { response } => {
                if self.id.is_some() {
                    return Err(StreamError::protocol("Duplicate response.created"));
                }
                frames.push(event(
                    "message_start",
                    json!({"message":message(&response.id, model, pending)}),
                ));
                self.id = Some(response.id);
            }
            UpstreamEvent::Completed { response } => {
                if self.id.as_ref() != Some(&response.identity.id) {
                    return Err(StreamError::protocol(
                        "Missing or mismatched response.created",
                    ));
                }
                self.finish(response, &mut frames)?;
            }
            UpstreamEvent::Other
            | UpstreamEvent::ItemAdded {
                item: Item::Other | Item::Message { .. },
                ..
            } => {}
            _ if self.id.is_none() => {
                return Err(StreamError::protocol("Missing response.created"));
            }
            _ if self.deferred => {}
            UpstreamEvent::TextDelta { delta } | UpstreamEvent::RefusalDelta { delta } => {
                let index = self.sent.len();
                if let Some(Block::Text(text)) = self.sent.last_mut() {
                    text.push_str(&delta);
                    frames.push(text_delta(index - 1, &delta));
                } else {
                    self.start(Block::Text(delta), &mut frames)?;
                }
            }
            UpstreamEvent::ItemAdded {
                output_index,
                item: Item::FunctionCall(call),
            } => {
                self.start(Block::Tool { output_index, call }, &mut frames)?;
            }
            UpstreamEvent::ArgumentsDelta {
                output_index,
                delta,
            } => {
                let index = self.sent.len();
                let Some(Block::Tool {
                    output_index: expected,
                    call,
                }) = self.sent.last_mut()
                else {
                    return Err(StreamError::protocol("Missing function call"));
                };
                if *expected != output_index {
                    return Err(StreamError::protocol("Unexpected function call index"));
                }
                call.arguments.push_str(&delta);
                frames.push(input_delta(index - 1, &delta));
            }
            _ => {}
        }
        Ok(frames)
    }

    fn finish(&mut self, response: Completion, frames: &mut Vec<Event>) -> Result<(), StreamError> {
        let blocks = blocks(response.output);
        if self.sent.len() > blocks.len() {
            return Err(StreamError::protocol(
                "Missing output in completed response",
            ));
        }
        for (index, block) in blocks.iter().enumerate() {
            if let Block::Tool { call, .. } = block {
                tool_input(call)?;
            }
            let remaining = if let Some(previous) = self.sent.get(index) {
                let remaining = block.remaining_after(previous)?;
                if index + 1 < self.sent.len() {
                    if !remaining.is_empty() {
                        return Err(StreamError::protocol("Closed block changed"));
                    }
                    continue;
                }
                remaining
            } else {
                frames.push(block.start(index)?);
                block.data()
            };
            if !remaining.is_empty() {
                frames.push(block.delta(index, remaining));
            }
            frames.push(stop(index));
        }
        frames.push(event("message_delta", json!({
            "delta":{"stop_reason":stop_reason(&blocks),"stop_sequence":null},"usage":usage(response.usage)
        })));
        frames.push(event("message_stop", json!({})));
        self.sent = blocks;
        Ok(())
    }
}

fn stream_error(error: StreamError) -> Event {
    Event::default()
        .event("error")
        .data(error_payload(&error.0).to_string())
}

pub(super) fn stream(
    upstream: reqwest::Response,
    model: String,
    mut pending: Option<Pending>,
) -> impl Stream<Item = Result<Event, Infallible>> {
    async_stream::stream! {
        let mut events = pin!(events(upstream));
        let mut state = State::default();
        while let Some(input) = events.next().await {
            let done = matches!(input, Ok(UpstreamEvent::Completed { .. }));
            match input.and_then(|input| state.accept(input, &model, pending.as_ref())) {
                Ok(frames) => {
                    if done {
                        // The next request can arrive as soon as Pi reads message_stop.
                        commit(pending.take(), std::mem::take(&mut state.sent)).await;
                    }
                    for frame in frames { yield Ok(frame); }
                }
                Err(error) => {
                    thread::abort(pending).await;
                    yield Ok(stream_error(error));
                    return;
                }
            }
            if done { return; }
        }
        thread::abort(pending).await;
        yield Ok(stream_error(StreamError::ended()));
    }
}
