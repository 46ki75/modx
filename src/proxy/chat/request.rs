use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

const TOOL_NAMESPACE: &str = "modx";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChatRequest {
    model: String,
    messages: Vec<Message>,
    stream: Option<bool>,
    stream_options: Option<StreamOptions>,
    n: Option<u32>,
    store: Option<bool>,
    tools: Option<Vec<Tool>>,
    tool_choice: Option<ToolChoice>,
    parallel_tool_calls: Option<bool>,
    reasoning_effort: Option<String>,
    response_format: Option<Format>,
}

pub(super) struct Translated {
    pub request: Map<String, Value>,
    pub stream: bool,
    pub include_usage: bool,
}

impl ChatRequest {
    pub(super) fn translate(self) -> Result<Translated> {
        ensure!(!self.model.trim().is_empty(), "model must not be empty");
        ensure!(!self.messages.is_empty(), "messages must not be empty");
        ensure!(self.n.unwrap_or(1) == 1, "Only n=1 is supported");
        ensure!(self.store != Some(true), "store must be false");
        let stream = self.stream.unwrap_or(false);
        ensure!(
            stream || self.stream_options.is_none(),
            "stream_options requires stream: true"
        );
        let include_usage = self
            .stream_options
            .is_some_and(|options| options.include_usage);
        let mut input = Vec::with_capacity(self.messages.len());
        for message in self.messages {
            message.append(&mut input);
        }

        let mut request = Map::from_iter([
            ("model".to_owned(), json!(self.model)),
            ("input".to_owned(), json!(input)),
            ("stream".to_owned(), json!(true)),
            ("store".to_owned(), json!(false)),
        ]);
        let mut tools = self.tools.unwrap_or_default();
        let mut parallel = self.parallel_tool_calls;
        if let Some(choice) = self.tool_choice {
            let mode = match choice {
                ToolChoice::Mode(mode) => mode.as_str(),
                ToolChoice::Named(NamedChoice::Function { function }) => {
                    // Responses' named choice targets top-level tools. Restricting the namespace
                    // to one function and requiring a nonparallel call preserves forced choice.
                    tools.retain(|tool| tool.name() == function.name);
                    ensure!(
                        tools.len() == 1,
                        "tool_choice must name one declared function"
                    );
                    parallel = Some(false);
                    "required"
                }
            };
            ensure!(
                mode != "required" || !tools.is_empty(),
                "tool_choice: required needs at least one tool"
            );
            request.insert("tool_choice".into(), json!(mode));
        }
        if !tools.is_empty() {
            request.insert("tools".into(), json!([{
                "type": "namespace", "name": TOOL_NAMESPACE, "description": "Client-provided functions",
                "tools": tools.into_iter().map(Tool::translate).collect::<Vec<_>>()
            }]));
        }
        if let Some(parallel) = parallel {
            request.insert("parallel_tool_calls".into(), json!(parallel));
        }
        if let Some(effort) = self.reasoning_effort {
            request.insert("reasoning".into(), json!({"effort": effort}));
        }
        if let Some(format) = self.response_format {
            request.insert("text".into(), json!({"format": format.translate()}));
        }
        Ok(Translated {
            request,
            stream,
            include_usage,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamOptions {
    #[serde(default)]
    include_usage: bool,
}

#[derive(Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
enum Message {
    System {
        content: Text,
    },
    Developer {
        content: Text,
    },
    User {
        content: Text,
    },
    Assistant {
        content: Option<Text>,
        refusal: Option<String>,
        tool_calls: Option<Vec<Call>>,
    },
    Tool {
        tool_call_id: String,
        content: Text,
    },
}

impl Message {
    fn append(self, input: &mut Vec<Value>) {
        match self {
            // Explicit system items are not accepted by the ChatGPT plan HTTP route.
            Self::System { content } | Self::Developer { content } => input.push(message("developer", content.into_string())),
            Self::User { content } => input.push(message("user", content.into_string())),
            Self::Assistant { content, refusal, tool_calls } => {
                if let Some(content) = content {
                    input.push(message("assistant", content.into_string()));
                }
                if let Some(refusal) = refusal {
                    input.push(message("assistant", refusal));
                }
                for Call::Function { id, function } in tool_calls.unwrap_or_default() {
                    input.push(json!({"type":"function_call", "call_id":id, "name":function.name, "arguments":function.arguments, "namespace":TOOL_NAMESPACE}));
                }
            }
            Self::Tool { tool_call_id, content } => input.push(json!({"type":"function_call_output", "call_id":tool_call_id, "output":content.into_string()})),
        }
    }
}

fn message(role: &str, text: String) -> Value {
    json!({"role": role, "content": text})
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Text {
    Plain(String),
    Parts(Vec<TextPart>),
}

impl Text {
    fn into_string(self) -> String {
        match self {
            Self::Plain(text) => text,
            Self::Parts(parts) => parts
                .into_iter()
                .map(|TextPart::Text { text }| text)
                .collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum TextPart {
    Text { text: String },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Call {
    Function { id: String, function: FunctionCall },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FunctionCall {
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Tool {
    Function { function: Function },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Function {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<Map<String, Value>>,
    // Chat Completions functions are non-strict by default.
    #[serde(default)]
    strict: Option<bool>,
}

impl Tool {
    fn name(&self) -> &str {
        let Self::Function { function } = self;
        &function.name
    }

    fn translate(self) -> Value {
        let Self::Function { function } = self;
        let mut tool = json!(function);
        tool["type"] = json!("function");
        if tool["strict"].is_null() {
            tool["strict"] = json!(false);
        }
        tool
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ToolChoice {
    Mode(Mode),
    Named(NamedChoice),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    None,
    Auto,
    Required,
}

impl Mode {
    fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Auto => "auto",
            Self::Required => "required",
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum NamedChoice {
    Function { function: Name },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Name {
    name: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Format {
    Text,
    JsonObject,
    JsonSchema { json_schema: Schema },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Schema {
    name: String,
    schema: Map<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strict: Option<bool>,
}

impl Format {
    fn translate(self) -> Value {
        match self {
            Self::Text => json!({"type":"text"}),
            Self::JsonObject => json!({"type":"json_object"}),
            Self::JsonSchema { json_schema } => {
                let mut format = json!(json_schema);
                format["type"] = json!("json_schema");
                format
            }
        }
    }
}
