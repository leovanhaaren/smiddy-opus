//! User-editable inputs under `SMIDDY_HOME`: `config.json`, `prompts/system.md`
//! and the optional `secrets.json`.
//!
//! The daemon reads them at admission and pins the exact contents as
//! revisions, so an edit applies to the next turn, never the running one.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use crate::ids::sha256_hex;
use crate::paths::{read_secret_file, Paths};

pub const DEFAULT_SYSTEM_PROMPT: &str =
    "You are smiddy, a concise assistant in a terminal. Answer plainly.\n";

pub const DEFAULT_CONFIG: &str = r#"{
  "provider": "openrouter",
  "providers": {
    "openrouter": {
      "base_url": "https://openrouter.ai/api/v1",
      "model": "openrouter/auto",
      "credential": { "env": "OPENROUTER_API_KEY" }
    }
  }
}
"#;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub provider: String,
    pub providers: BTreeMap<String, ProviderProfile>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProviderProfile {
    /// Chat Completions base; `/chat/completions` is appended.
    pub base_url: String,
    pub model: String,
    pub credential: CredentialRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
}

/// Where the daemon finds a key. The value itself never enters the config,
/// the event log or the client protocol.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CredentialRef {
    /// Name of an environment variable of the daemon process.
    Env(String),
    /// Key in `SMIDDY_HOME/secrets.json` (mode 600).
    Secret(String),
}

impl CredentialRef {
    pub fn describe(&self) -> String {
        match self {
            CredentialRef::Env(n) => format!("environment variable {n}"),
            CredentialRef::Secret(n) => format!("secrets.json entry {n}"),
        }
    }
}

/// A pinned input: its content and a content-derived revision id.
#[derive(Clone, Debug, PartialEq)]
pub struct Revision {
    pub id: String,
    pub content: String,
}

impl Revision {
    pub fn new(kind: &str, content: String) -> Self {
        let id = format!("{kind}-{}", &sha256_hex(content.as_bytes())[..16]);
        Revision { id, content }
    }
}

pub struct Inputs {
    pub system: Revision,
    pub config: Revision,
    pub parsed: Config,
}

/// Longest provider name, model name or base URL accepted for a new turn;
/// they are recorded with every attempt.
pub const CONFIG_FIELD_MAX: usize = 1024;

impl Config {
    /// The current `config.json`, for a new turn: the field limits apply.
    pub fn parse(text: &str) -> Result<Config, String> {
        let cfg: Config =
            serde_json::from_str(text).map_err(|e| format!("config.json is invalid: {e}"))?;
        for (what, v) in std::iter::once(("selected provider", cfg.provider.as_str())).chain(
            cfg.providers.iter().flat_map(|(name, p)| {
                [
                    ("provider name", name.as_str()),
                    ("model", p.model.as_str()),
                    ("base_url", p.base_url.as_str()),
                ]
            }),
        ) {
            if v.len() > CONFIG_FIELD_MAX {
                return Err(format!(
                    "config.json: a {what} is {} bytes; the limit is {CONFIG_FIELD_MAX}",
                    v.len()
                ));
            }
        }
        cfg.active()?;
        Ok(cfg)
    }

    /// A configuration pinned by an earlier turn. It was accepted when that
    /// turn was admitted, possibly by a build without today's field limits,
    /// so they do not apply: a retry runs with what was pinned.
    pub fn parse_pinned(text: &str) -> Result<Config, String> {
        let cfg: Config = serde_json::from_str(text)
            .map_err(|e| format!("the pinned config.json is invalid: {e}"))?;
        cfg.active()?;
        Ok(cfg)
    }

    pub fn active(&self) -> Result<&ProviderProfile, String> {
        self.providers.get(&self.provider).ok_or_else(|| {
            // The name is the user's own text: shown escaped and cut short.
            let name = crate::client::inspector::escape_inline(&self.provider);
            let name = crate::client::inspector::truncate(&name, 80);
            format!("config.json selects provider \"{name}\" but defines no such profile")
        })
    }
}

/// Create the editable files with defaults when they do not exist yet.
pub fn install_defaults(paths: &Paths) -> Result<(), String> {
    write_new(&paths.config, DEFAULT_CONFIG)?;
    write_new(&paths.system_prompt, DEFAULT_SYSTEM_PROMPT)?;
    Ok(())
}

fn write_new(path: &Path, content: &str) -> Result<(), String> {
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(mut f) => f
            .write_all(content.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(format!("cannot create {}: {e}", path.display())),
    }
}

/// Read and validate the current inputs for a new turn.
pub fn load_inputs(paths: &Paths) -> Result<Inputs, String> {
    let system = std::fs::read_to_string(&paths.system_prompt)
        .map_err(|e| format!("cannot read prompts/system.md: {e}"))?;
    let config = std::fs::read_to_string(&paths.config)
        .map_err(|e| format!("cannot read config.json: {e}"))?;
    let parsed = Config::parse(&config)?;
    Ok(Inputs {
        system: Revision::new("system", system),
        config: Revision::new("config", config),
        parsed,
    })
}

/// Resolve a credential privately at use. Errors name the reference, never a value.
pub fn resolve_credential(paths: &Paths, cred: &CredentialRef) -> Result<String, String> {
    let value = match cred {
        CredentialRef::Env(name) => std::env::var(name).ok(),
        CredentialRef::Secret(name) => {
            let text = read_secret_file(&paths.secrets)?;
            let map: BTreeMap<String, String> = serde_json::from_str(&text)
                .map_err(|_| "secrets.json must be a JSON object of strings".to_string())?;
            map.get(name).cloned()
        }
    };
    match value {
        Some(v) if !v.trim().is_empty() => Ok(v.trim().to_string()),
        _ => Err(format!(
            "no credential found in {}; the daemon reads it when it starts a reply",
            cred.describe()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_parses() {
        let cfg = Config::parse(DEFAULT_CONFIG).unwrap();
        assert_eq!(cfg.active().unwrap().model, "openrouter/auto");
    }

    #[test]
    fn oversized_recorded_config_fields_are_refused() {
        let cfg = |model: &str| {
            format!(
                r#"{{"provider":"p","providers":{{"p":{{"base_url":"http://x","model":"{model}","credential":{{"env":"K"}}}}}}}}"#
            )
        };
        assert!(Config::parse(&cfg("m")).is_ok());
        let err = Config::parse(&cfg(&"m".repeat(CONFIG_FIELD_MAX + 1))).unwrap_err();
        assert!(err.contains("model"), "{err}");
    }

    #[test]
    fn missing_profile_is_rejected() {
        let err = Config::parse(r#"{"provider":"x","providers":{}}"#).unwrap_err();
        assert!(err.contains("no such profile"));
        // A pinned config is not size-checked: its name is quoted escaped
        // and short.
        let name = format!("\u{1b}]0;x\u{7}{}", "p".repeat(5000));
        let text = serde_json::json!({"provider": name, "providers": {}}).to_string();
        let err = Config::parse_pinned(&text).unwrap_err();
        assert!(!err.contains('\u{1b}') && err.len() < 300, "{err}");
    }

    #[test]
    fn revision_ids_follow_content() {
        let a = Revision::new("system", "a".into());
        let b = Revision::new("system", "b".into());
        assert_ne!(a.id, b.id);
        assert_eq!(a.id, Revision::new("system", "a".into()).id);
    }
}
