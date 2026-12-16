//! Translate Pi's Anthropic Messages requests to Responses input items.

use std::num::NonZeroU64;

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::{Map, Value, json};

use super::super::input::{self, Choice, Function};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageRequest {
    pub model: String,
    // Required by Messages, but the ChatGPT plan rejects max_output_tokens.
    #[serde(rename = "max_tokens")]
    _max_tokens: NonZeroU64,
    #[serde(default)]
    pub stream: bool,
    system: Option<Content>,
    messages: Vec<Message>,
    tools: Option<Vec<Tool>>,
    tool_choice: Option<ToolChoice>,
    thinking: Option<Thinking>,
    output_config: Option<OutputConfig>,
    #[serde(rename = "metadata")]
    _metadata: Option<IgnoredAny>,
    #[serde(rename = "cache_control")]
    _cache_control: Option<IgnoredAny>,
}

impl MessageRequest {
    pub fn translate(self, mut items: Vec<Value>) -> Result<Map<String, Value>> {
        ensure!(!self.model.trim().is_empty(), "model must not be empty");
        ensure!(!self.messages.is_empty(), "messages must not be empty");
        ensure!(
            items.is_empty() || matches!(self.messages[0].role, Role::User),
            "A continuation must start with a user message"
        );
        if let Some(system) = self.system {
            let mut parts = Vec::new();
            for block in system.blocks() {
                let Block::Text { text } = block else {
                    bail!("Expected text in system")
                };
                parts.push(text);
            }
            items.push(json!({"role":"developer", "content":parts.join("\n\n")}));
        }
        for message in self.messages {
            message.append(&mut items)?;
        }
        ensure!(!items.is_empty(), "Expected message content");
        let mut request = input::request(self.model, items);
        let tools = self
            .tools
            .unwrap_or_default()
            .into_iter()
            .map(Tool::function)
            .collect::<Result<_>>()?;
        let parallel = self
            .tool_choice
            .as_ref()
            .and_then(|c| c.disable_parallel_tool_use)
            .map(|disabled| !disabled);
        let choice = self.tool_choice.map(|c| match c.mode {
            Mode::Auto => Choice::Auto,
            Mode::None => Choice::None,
            Mode::Any => Choice::Required,
            Mode::Tool { name } => Choice::Named(name),
        });
        input::add_tools(&mut request, tools, choice, parallel)?;
        if let Some(effort) = reasoning_effort(self.thinking, self.output_config)? {
            request.insert("reasoning".into(), json!({"effort":effort}));
        }
        Ok(request)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    User,
    Assistant,
}

#[derive(Deserialize)]
struct Message {
    role: Role,
    content: Content,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Blocks(Vec<Block>),
}

impl Content {
    fn blocks(self) -> Vec<Block> {
        match self {
            Self::Text(text) => vec![Block::Text { text }],
            Self::Blocks(blocks) => blocks,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Block {
    Text {
        text: String,
    },
    Image {
        source: Image,
    },
    ToolUse {
        id: String,
        name: String,
        input: Map<String, Value>,
    },
    ToolResult {
        tool_use_id: String,
        content: Option<Content>,
        #[serde(default)]
        is_error: bool,
    },
    Thinking,
    RedactedThinking,
}

impl Message {
    fn append(self, items: &mut Vec<Value>) -> Result<()> {
        let blocks = self.content.blocks();
        ensure!(!blocks.is_empty(), "Message content must not be empty");
        let mut user_parts = Vec::new();
        for block in blocks {
            match (&self.role, block) {
                (Role::Assistant, Block::Text { text }) => {
                    items.push(json!({"role":"assistant","content":text}))
                }
                (Role::Assistant, Block::ToolUse { id, name, input }) => {
                    ensure!(
                        !id.is_empty() && !name.is_empty(),
                        "Expected a tool id and name"
                    );
                    items.push(input::function_call(
                        id,
                        name,
                        serde_json::to_string(&input)?,
                    ));
                }
                // Anthropic signatures are not OpenAI reasoning items or visible assistant text.
                (Role::Assistant, Block::Thinking | Block::RedactedThinking) => {}
                (
                    Role::User,
                    Block::ToolResult {
                        tool_use_id,
                        content,
                        is_error,
                    },
                ) => {
                    ensure!(!tool_use_id.is_empty(), "Expected tool_use_id");
                    flush_user(&mut user_parts, items);
                    let output = tool_output(content, is_error)?;
                    items.push(json!({"type":"function_call_output","call_id":tool_use_id,"output":output}));
                }
                (Role::User, block) => user_parts.push(input_part(block)?),
                _ => bail!("Unexpected content block for assistant message"),
            }
        }
        flush_user(&mut user_parts, items);
        Ok(())
    }
}

fn flush_user(parts: &mut Vec<Value>, items: &mut Vec<Value>) {
    if !parts.is_empty() {
        items.push(json!({"role":"user", "content":std::mem::take(parts)}));
    }
}

fn tool_output(content: Option<Content>, is_error: bool) -> Result<Value> {
    match content.unwrap_or_else(|| Content::Text(String::new())) {
        Content::Text(text) => Ok(Value::String(if is_error {
            format!("Tool error: {text}")
        } else {
            text
        })),
        Content::Blocks(blocks) => {
            let mut parts = Vec::new();
            if is_error {
                parts.push(json!({"type":"input_text","text":"Tool error:"}));
            }
            for block in blocks {
                parts.push(input_part(block)?);
            }
            Ok(Value::Array(parts))
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Image {
    Base64 { media_type: String, data: String },
    Url { url: String },
}

fn input_part(block: Block) -> Result<Value> {
    match block {
        Block::Text { text } => Ok(json!({"type":"input_text","text":text})),
        Block::Image { source } => {
            let url = match source {
                Image::Base64 { media_type, data } => {
                    ensure!(
                        matches!(
                            media_type.as_str(),
                            "image/png" | "image/jpeg" | "image/gif" | "image/webp"
                        ) && !data.is_empty(),
                        "Invalid image source"
                    );
                    format!("data:{media_type};base64,{data}")
                }
                Image::Url { url } => {
                    ensure!(
                        url.starts_with("https://") || url.starts_with("http://"),
                        "Expected an HTTP(S) image URL"
                    );
                    url
                }
            };
            Ok(json!({"type":"input_image","image_url":url,"detail":"auto"}))
        }
        _ => bail!("Expected text or image content"),
    }
}

#[derive(Deserialize)]
struct Tool {
    name: String,
    description: Option<String>,
    input_schema: Map<String, Value>,
    strict: Option<bool>,
}

impl Tool {
    fn function(self) -> Result<Function> {
        ensure!(!self.name.trim().is_empty(), "Expected a tool name");
        ensure!(
            self.input_schema.get("type").and_then(Value::as_str) == Some("object"),
            "Expected an object input_schema"
        );
        Ok(Function {
            name: self.name,
            description: self.description,
            parameters: Some(self.input_schema),
            strict: self.strict,
        })
    }
}

#[derive(Deserialize)]
struct ToolChoice {
    #[serde(flatten)]
    mode: Mode,
    disable_parallel_tool_use: Option<bool>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Mode {
    Auto,
    None,
    Any,
    Tool { name: String },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Thinking {
    Disabled,
    Adaptive,
    Enabled { budget_tokens: NonZeroU64 },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OutputConfig {
    effort: String,
}

fn reasoning_effort(
    thinking: Option<Thinking>,
    config: Option<OutputConfig>,
) -> Result<Option<String>> {
    if let Some(config) = config {
        ensure!(
            !matches!(thinking, Some(Thinking::Disabled)),
            "Cannot set effort with thinking disabled"
        );
        ensure!(
            matches!(
                config.effort.as_str(),
                "low" | "medium" | "high" | "xhigh" | "max"
            ),
            "Invalid effort"
        );
        return Ok(Some(config.effort));
    }
    Ok(Some(
        match thinking {
            None => return Ok(None),
            Some(Thinking::Disabled) => "none",
            Some(Thinking::Adaptive) => "medium",
            // Pi's default low, medium and high budgets are 2048, 8192 and 16384.
            Some(Thinking::Enabled { budget_tokens }) => match budget_tokens.get() {
                ..=2048 => "low",
                2049..=8192 => "medium",
                _ => "high",
            },
        }
        .to_owned(),
    ))
}
