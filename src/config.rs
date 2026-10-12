use crate::event::Tier;
use arc_swap::ArcSwap;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{error, info};

/// Top-level engine configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    #[serde(default = "default_db_path")]
    pub db_path: PathBuf,

    #[serde(default = "default_output_dir")]
    pub default_output_dir: PathBuf,

    #[serde(default = "default_inbox_dir")]
    pub inbox_dir: PathBuf,

    #[serde(default = "default_http_port")]
    pub http_port: u16,

    #[serde(default = "default_socket_path")]
    pub socket_path: PathBuf,

    #[serde(default = "default_lease_timeout_secs")]
    pub lease_timeout_secs: u64,

    pub classifier: ClassifierConfig,
    pub tiers: TierConfigs,
}

fn default_db_path() -> PathBuf {
    PathBuf::from("data/queue.db")
}
fn default_output_dir() -> PathBuf {
    PathBuf::from("outputs")
}
fn default_inbox_dir() -> PathBuf {
    PathBuf::from("inbox")
}
fn default_http_port() -> u16 {
    8080
}
fn default_socket_path() -> PathBuf {
    PathBuf::from("/tmp/event-engine.sock")
}
fn default_lease_timeout_secs() -> u64 {
    120
}

/// Classifier configuration (Ollaya + fallback).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassifierConfig {
    #[serde(default = "default_ollaya_url")]
    pub ollaya_url: String,

    #[serde(default = "default_classifier_model")]
    pub model: String,

    #[serde(default = "default_fallback_tier")]
    pub fallback_tier: Tier,

    #[serde(default = "default_classifier_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_ollaya_url() -> String {
    "http://localhost:11435".to_string()
}
fn default_classifier_model() -> String {
    "laya:en".to_string()
}
fn default_fallback_tier() -> Tier {
    Tier::Tier1Local
}
fn default_classifier_timeout_ms() -> u64 {
    3000
}

impl Default for ClassifierConfig {
    fn default() -> Self {
        Self {
            ollaya_url: default_ollaya_url(),
            model: default_classifier_model(),
            fallback_tier: default_fallback_tier(),
            timeout_ms: default_classifier_timeout_ms(),
        }
    }
}

/// Model settings for a specific worker tier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierConfig {
    pub provider_url: String,
    pub model: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default = "default_can_escalate")]
    pub can_escalate: bool,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_concurrency() -> usize {
    2
}
fn default_can_escalate() -> bool {
    true
}
fn default_timeout_secs() -> u64 {
    60
}

impl TierConfig {
    /// Resolves the API key from literal string or environment variable.
    pub fn resolved_api_key(&self) -> Option<String> {
        if let Some(ref key) = self.api_key {
            if !key.trim().is_empty() {
                return Some(key.clone());
            }
        }
        if let Some(ref env_name) = self.api_key_env {
            if let Ok(val) = env::var(env_name) {
                if !val.trim().is_empty() {
                    return Some(val);
                }
            }
        }
        // Auto-detect common frontier keys (Gemini, OpenAI) from environment
        if let Ok(val) = env::var("GEMINI_API_KEY") {
            if !val.trim().is_empty() {
                return Some(val);
            }
        }
        if let Ok(val) = env::var("OPENAI_API_KEY") {
            if !val.trim().is_empty() {
                return Some(val);
            }
        }
        None
    }
}

/// Automatically loads variables from .envrc and .env files if present.
pub fn load_env_files() {
    for filename in &[".envrc", ".env"] {
        let path = Path::new(filename);
        if path.exists() {
            if let Ok(content) = std::fs::read_to_string(path) {
                for line in content.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty() || trimmed.starts_with('#') {
                        continue;
                    }
                    let assignment = trimmed.strip_prefix("export ").unwrap_or(trimmed).trim();
                    if let Some((key, val)) = assignment.split_once('=') {
                        let k = key.trim();
                        let v = val.trim().trim_matches('"').trim_matches('\'');
                        if env::var(k).is_err() && !v.is_empty() {
                            env::set_var(k, v);
                        }
                    }
                }
            }
        }
    }
}

/// Tier definitions for workers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierConfigs {
    pub tier1_local: TierConfig,
    pub tier2_fast: TierConfig,
    pub tier3_heavy: TierConfig,
}

impl Default for TierConfigs {
    fn default() -> Self {
        Self {
            tier1_local: TierConfig {
                provider_url: "http://localhost:11434/v1".to_string(),
                model: "qwen2.5-coder:latest".to_string(),
                api_key: Some("ollama".to_string()),
                api_key_env: None,
                concurrency: 2,
                can_escalate: true,
                timeout_secs: 60,
            },
            tier2_fast: TierConfig {
                provider_url: "https://generativelanguage.googleapis.com/v1beta/openai".to_string(),
                model: "gemini-3.8-flash".to_string(),
                api_key: None,
                api_key_env: Some("GEMINI_API_KEY".to_string()),
                concurrency: 5,
                can_escalate: true,
                timeout_secs: 60,
            },
            tier3_heavy: TierConfig {
                provider_url: "https://generativelanguage.googleapis.com/v1beta/openai".to_string(),
                model: "gemini-3.1-pro-preview".to_string(),
                api_key: None,
                api_key_env: Some("GEMINI_API_KEY".to_string()),
                concurrency: 5,
                can_escalate: false,
                timeout_secs: 120,
            },
        }
    }
}

impl TierConfigs {
    pub fn get(&self, tier: &Tier) -> &TierConfig {
        match tier {
            Tier::Tier1Local => &self.tier1_local,
            Tier::Tier2Fast => &self.tier2_fast,
            Tier::Tier3Heavy => &self.tier3_heavy,
        }
    }
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            db_path: default_db_path(),
            default_output_dir: default_output_dir(),
            inbox_dir: default_inbox_dir(),
            http_port: default_http_port(),
            socket_path: default_socket_path(),
            lease_timeout_secs: default_lease_timeout_secs(),
            classifier: ClassifierConfig::default(),
            tiers: TierConfigs::default(),
        }
    }
}

impl EngineConfig {
    /// Loads configuration from a TOML file.
    pub fn from_file(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&content)?;
        Ok(config)
    }

    /// Serializes configuration to TOML string.
    pub fn to_toml(&self) -> anyhow::Result<String> {
        Ok(toml::to_string_pretty(self)?)
    }
}

/// Thread-safe, hot-reloadable configuration wrapper.
pub struct HotReloadConfig {
    inner: Arc<ArcSwap<EngineConfig>>,
    _watcher: Option<RecommendedWatcher>,
}

impl HotReloadConfig {
    pub fn new(config: EngineConfig) -> Self {
        Self {
            inner: Arc::new(ArcSwap::from_pointee(config)),
            _watcher: None,
        }
    }

    /// Loads config from a file and starts a background file watcher for hot-swapping.
    pub fn load_and_watch(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        let config = EngineConfig::from_file(&path_buf)?;
        let arc_swap = Arc::new(ArcSwap::from_pointee(config));
        let swap_clone = Arc::clone(&arc_swap);
        let watch_path = path_buf.clone();

        let mut watcher =
            notify::recommended_watcher(move |res: notify::Result<Event>| match res {
                Ok(event) => match event.kind {
                    EventKind::Modify(_) | EventKind::Create(_) => {
                        info!("Detected modification to config file: {:?}", watch_path);
                        match EngineConfig::from_file(&watch_path) {
                            Ok(new_config) => {
                                swap_clone.store(Arc::new(new_config));
                                info!("Hot-swapped engine configuration successfully");
                            }
                            Err(e) => {
                                error!("Failed to reload config file {:?}: {}", watch_path, e);
                            }
                        }
                    }
                    _ => {}
                },
                Err(e) => error!("Config file watcher error: {}", e),
            })?;

        // Watch parent directory or file directly
        if let Some(parent) = path_buf.parent() {
            if parent.as_os_str().is_empty() {
                watcher.watch(Path::new("."), RecursiveMode::NonRecursive)?;
            } else {
                watcher.watch(parent, RecursiveMode::NonRecursive)?;
            }
        } else {
            watcher.watch(&path_buf, RecursiveMode::NonRecursive)?;
        }

        Ok(Self {
            inner: arc_swap,
            _watcher: Some(watcher),
        })
    }

    /// Returns a shared, atomic reference to the current engine configuration.
    pub fn get(&self) -> Arc<EngineConfig> {
        self.inner.load_full()
    }

    /// Manually updates the configuration.
    pub fn update(&self, new_config: EngineConfig) {
        self.inner.store(Arc::new(new_config));
    }

    /// Reloads explicitly from a file path.
    pub fn reload_from_file(&self, path: impl AsRef<Path>) -> anyhow::Result<()> {
        let new_config = EngineConfig::from_file(path)?;
        self.update(new_config);
        Ok(())
    }
}
