use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub mod file_io;
pub mod scraper;

pub use file_io::{FileToolError, FileTools};
pub use scraper::{ScrapeResult, ScrapeStage, ScraperError, TwoStageScraper};

/// Dynamic tool execution interface for extensible AI capabilities.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Unique name of the tool (used by LLMs in function calling).
    fn name(&self) -> &str;

    /// Short description of what the tool does.
    fn description(&self) -> &str;

    /// JSON schema describing the expected input arguments.
    fn parameters_schema(&self) -> Value;

    /// Executes the tool with the given JSON arguments and returns a JSON value.
    async fn execute(&self, args: Value) -> Result<Value, String>;
}

/// Registry holding tools that can be invoked during task execution.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    pub scraper: TwoStageScraper,
    pub file_tools: FileTools,
    tools: HashMap<String, Arc<dyn Tool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            scraper: TwoStageScraper::default(),
            file_tools: FileTools::new(),
            tools: HashMap::new(),
        }
    }

    /// Registers a custom dynamic tool into the registry.
    pub fn register(&mut self, tool: Arc<dyn Tool>) {
        self.tools.insert(tool.name().to_string(), tool);
    }

    /// Retrieves a registered tool by name.
    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }

    /// Lists all registered dynamic tools.
    pub fn list(&self) -> Vec<Arc<dyn Tool>> {
        self.tools.values().cloned().collect()
    }

    /// Returns OpenAI-compatible function definitions for registered tools.
    pub fn to_function_definitions(&self) -> Vec<Value> {
        self.tools
            .values()
            .map(|t| {
                serde_json::json!({
                    "type": "function",
                    "function": {
                        "name": t.name(),
                        "description": t.description(),
                        "parameters": t.parameters_schema()
                    }
                })
            })
            .collect()
    }
}
