//! Provider routes. S1 ships one Chat Completions profile (OpenRouter);
//! later stories add more profiles over the same decoder.

pub mod chat;
pub mod sse;

use serde_json::{json, Value};
use std::time::Duration;

use crate::config::ProviderProfile;
use crate::ids::sha256_hex;

#[derive(Clone, Debug, serde::Serialize)]
pub struct Message {
    pub role: &'static str,
    pub content: String,
}

/// The request body; it never contains credentials.
pub fn request_body(profile: &ProviderProfile, messages: &[Message]) -> Value {
    let mut body = json!({
        "model": profile.model,
        "messages": messages,
        "stream": true,
    });
    if let Some(m) = profile.max_tokens {
        body["max_tokens"] = json!(m);
    }
    body
}

pub fn request_digest(body: &Value) -> String {
    sha256_hex(body.to_string().as_bytes())
}

pub fn http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .user_agent(concat!("smiddy/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| format!("cannot build HTTP client: {e}"))
}

/// Errors as recorded in the log: no headers, bodies of denials or URLs
/// with credentials, only what the user needs to act.
#[derive(Debug)]
pub enum SendError {
    Denied(u16),
    Status(u16),
    Transport(String),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SendError::Denied(s) => write!(
                f,
                "provider denied the request (HTTP {s}); check the credential reference in config.json"
            ),
            SendError::Status(s) => write!(f, "provider returned HTTP {s}"),
            SendError::Transport(m) => write!(f, "{m}"),
        }
    }
}

pub async fn send(
    client: &reqwest::Client,
    profile: &ProviderProfile,
    key: &str,
    body: &Value,
) -> Result<reqwest::Response, SendError> {
    let url = format!(
        "{}/chat/completions",
        profile.base_url.trim_end_matches('/')
    );
    let resp = client
        .post(url)
        .bearer_auth(key)
        .header("accept", "text/event-stream")
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .map_err(|e| SendError::Transport(describe_transport(&e)))?;
    let status = resp.status().as_u16();
    match status {
        200..=299 => Ok(resp),
        401 | 403 => Err(SendError::Denied(status)),
        _ => Err(SendError::Status(status)),
    }
}

/// reqwest errors can carry the URL; keep only the kind.
pub fn describe_transport(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "provider connection timed out".into()
    } else if e.is_connect() {
        "cannot connect to the provider".into()
    } else if e.is_body() || e.is_decode() {
        "provider stream broke off".into()
    } else {
        "provider request failed".into()
    }
}
