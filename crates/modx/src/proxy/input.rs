//! Shared Responses request conventions for the ChatGPT plan HTTP route.

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

const TOOL_NAMESPACE: &str = "modx";

pub(super) fn request(model: String, input: Vec<Value>) -> Map<String, Value> {
    Map::from_iter([
        ("model".to_owned(), Value::String(model)),
        ("input".to_owned(), Value::Array(input)),
        ("stream".to_owned(), Value::Bool(true)),
        ("store".to_owned(), Value::Bool(false)),
    ])
}

pub(super) fn function_call(id: String, name: String, arguments: String) -> Value {
    json!({"type":"function_call", "call_id":id, "name":name, "arguments":arguments, "namespace":TOOL_NAMESPACE})
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Function {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<Map<String, Value>>,
    pub strict: Option<bool>,
}

pub(super) enum Choice {
    Auto,
    None,
    Required,
    Named(String),
}

pub(super) fn add_tools(
    request: &mut Map<String, Value>,
    mut tools: Vec<Function>,
    choice: Option<Choice>,
    mut parallel: Option<bool>,
) -> Result<()> {
    if let Some(choice) = choice {
        let mode = match choice {
            Choice::Auto => "auto",
            Choice::None => "none",
            Choice::Required => "required",
            Choice::Named(name) => {
                // A named Responses choice targets top-level tools, not namespace members.
                tools.retain(|tool| tool.name == name);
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
        let functions: Vec<_> = tools
            .into_iter()
            .map(|function| {
                let mut tool = json!(function);
                tool["type"] = json!("function");
                tool["strict"] = json!(function.strict.unwrap_or(false));
                tool
            })
            .collect();
        request.insert("tools".into(), json!([{
            "type": "namespace", "name": TOOL_NAMESPACE, "description": "Client-provided functions",
            "tools": functions
        }]));
    }
    if let Some(parallel) = parallel {
        request.insert("parallel_tool_calls".into(), json!(parallel));
    }
    Ok(())
}
