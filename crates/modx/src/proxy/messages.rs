//! Stateless Anthropic Messages adapter for Pi, backed by OpenAI Responses.

use std::sync::Arc;

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response, Sse},
    routing::post,
};
use serde_json::{Value, json};

use super::{
    Invocation, Proxy, REQUEST_ID,
    output::{completed, take_event_stream},
    passthrough, response_headers, upstream_response,
};

mod request;
mod response;
#[cfg(test)]
mod tests;

pub(super) const PATH: &str = "/v1/messages";

pub(super) fn router() -> Router<Arc<Proxy>> {
    // Pi can embed base64 screenshots larger than Axum's default 2 MiB JSON limit.
    Router::new()
        .route(PATH, post(messages))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
}

async fn messages(
    State(proxy): State<Arc<Proxy>>,
    invocation: Invocation,
    body: Result<Json<request::MessageRequest>, JsonRejection>,
) -> Response {
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let status = match rejection.status() {
                StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
                status => status,
            };
            return error(status, &rejection.body_text());
        }
    };
    let stream = request.stream;
    // Pi treats a different response model (including a dated alias) as a fallback.
    let model = request.model.clone();
    let request = match request.translate() {
        Ok(request) => request,
        Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
    };
    let upstream = match upstream_response(&proxy, PATH, &request, invocation).await {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => return http_error(passthrough(response)).await,
        Err(response) => return http_error(response).await,
    };
    let mut headers = message_headers(upstream.headers());
    if !take_event_stream(&mut headers) {
        return (
            headers,
            error(StatusCode::BAD_GATEWAY, "Expected a Responses event stream"),
        )
            .into_response();
    }
    if stream {
        (headers, Sse::new(response::stream(upstream, model))).into_response()
    } else {
        match completed(upstream)
            .await
            .and_then(|completion| response::buffered(completion, &model))
        {
            Ok(message) => (headers, Json(message)).into_response(),
            Err(e) => (StatusCode::BAD_GATEWAY, headers, Json(error_payload(&e.0))).into_response(),
        }
    }
}

fn payload(kind: &str, message: &str) -> Value {
    json!({"type":"error","error":{"type":kind,"message":message}})
}

fn error_payload(error: &Value) -> Value {
    let code = error["code"].as_str();
    let kind = match code {
        Some("rate_limit_exceeded" | "subscription_sharing_usage_limit_exceeded") => {
            "rate_limit_error"
        }
        Some("context_length_exceeded" | "invalid_request_error") => "invalid_request_error",
        _ => "api_error",
    };
    payload(
        kind,
        error["message"]
            .as_str()
            .or(code)
            .unwrap_or("OpenAI inference failed"),
    )
}

pub(super) fn error(status: StatusCode, message: &str) -> Response {
    let kind = match status.as_u16() {
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        400..=499 => "invalid_request_error",
        529 => "overloaded_error",
        _ => "api_error",
    };
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(payload(kind, message)),
    )
        .into_response()
}

fn message_headers(upstream: &HeaderMap) -> HeaderMap {
    let mut headers = response_headers(upstream);
    if let Some(id) = upstream.get(REQUEST_ID) {
        headers.insert("request-id", id.clone());
    }
    headers
}

async fn http_error(response: Response) -> Response {
    let (parts, body) = response.into_parts();
    let mut headers = message_headers(&parts.headers);
    headers.remove(header::CONTENT_TYPE);
    let body: Value = to_bytes(body, 64 * 1024)
        .await
        .ok()
        .and_then(|body| serde_json::from_slice(&body).ok())
        .unwrap_or_default();
    let message = body["error"]["message"]
        .as_str()
        .or_else(|| body["error"]["code"].as_str())
        .unwrap_or("OpenAI request failed");
    (headers, error(parts.status, message)).into_response()
}
