# Event Engine (`event-engine`)

A modular, event-driven, tiered LLM task execution and routing engine written in Rust.

`event-engine` provides a rock-solid, production-ready foundation for building AI-powered products and automation pipelines. It ingests events across multiple listeners, classifies and routes tasks by complexity and domain intent, coordinates workers over a durable SQLite task queue, and sinks artifacts reliably.

---

## Key Features

- **Multi-Source Event Ingestion (`src/listeners/`)**:
  - **File Ingestion**: Watches an `inbox/` folder using `notify` for automatic processing of dropped JSON or raw text files.
  - **HTTP Webhook & Dashboard**: Axum HTTP server with `/webhook`, `/events`, SSE/WebSocket live event broadcasting, and a real-time web UI (`static/`).
  - **Unix Domain Socket**: High-throughput streaming via local sockets (`/tmp/event-engine.sock`).
  - **Standard Input**: Line-delimited CLI ingestion via stdin.

- **Intelligent Classification & Routing (`src/classifier/`)**:
  - **Ollaya Routing**: Leverages an Ollaya decision model (e.g. `laya:en` on port `11435`) for intent classification, tier assignment, and browser need detection.
  - **Zero-Downtime Fallback**: Automatic fallback to local heuristic routing if the classification service is unavailable or times out.
  - **Explicit Metadata Overrides**: Events can dictate their own tier, intent, or browser requirements directly.

- **Tiered Model Workers (`src/workers/`)**:
  - **Tier 1 (Local)**: High-speed, local LLM execution via Ollama (`qwen2.5-coder`, `llama3`, etc.).
  - **Tier 2 (Fast Frontier)**: Low-latency cloud LLMs (e.g., `gemini-3.8-flash`) for moderate reasoning.
  - **Tier 3 (Heavy Frontier)**: High-capability frontier models (e.g., `gemini-3.1-pro-preview`) for complex reasoning, long contexts, and multimodal inputs.
  - **Automatic Tier Escalation**: Tasks can automatically fail over to a higher tier upon error or context limits.

- **Durable Task Queue (`src/queue/`)**:
  - SQLite WAL mode backing with atomic task leasing, crash recovery, retries, and dead-letter handling.
  - Hot-swappable configurations: update `config.toml` on disk, and model endpoints or concurrency limits swap in memory with zero downtime via `arc-swap`.

- **Extensible Tool Registry (`src/tools/`)**:
  - Trait-based `Tool` interface supporting OpenAI-compatible function calling schemas.
  - Built-in two-stage web scraper (lightweight HTML-to-Markdown + Playwright fallback) and sandboxed file I/O.
  - Trivial to register custom tools (database connections, vector search, third-party APIs).

---

## Architecture Overview

```text
  [File Watcher]   [HTTP Webhook]   [Unix Socket]   [Stdin]
         │                │               │            │
         └────────┬───────┴───────────────┴────────────┘
                  ▼
         [Raw Event Stream]
                  │
                  ▼
         [Classifier Engine]
          ├── Ollaya Model (Port 11435)
          └── Heuristic Fallback
                  │
                  ▼
         [SQLite Task Queue] (WAL mode, leased tasks)
          ├── Tier 1: Local (Ollama)
          ├── Tier 2: Fast Frontier (Gemini Flash)
          └── Tier 3: Heavy Frontier (Gemini Pro)
                  │
                  ▼
         [Worker Execution & Tools]
          ├── Two-Stage Scraper
          ├── File Tools / Custom Registered Tools
          └── Tier Escalation Manager
                  │
                  ▼
         [Output Sinks] -> outputs/ & System Outputs DB
```

---

## Quick Start

### 1. Prerequisites
- **Rust Toolchain**: 1.80+ (`rustup default stable`)
- **SQLite**: Bundled automatically via `rusqlite`
- **Ollama (Optional for local tier)**: Running on `http://localhost:11434`
- **Ollaya (Optional for local classification)**: Running on `http://localhost:11435`

### 2. Environment Setup
Copy the template environment file:
```bash
cp .env.example .env
```
Set your frontier model key in `.env` or your shell:
```bash
export GEMINI_API_KEY="your-gemini-api-key"
```

### 3. Configuration
Copy the sample configuration file:
```bash
cp config.example.toml config.toml
```

### 4. Running the Engine

You can run individual parts or the entire system in one process:

```bash
# Run everything concurrently (Coordinator + All Tiered Workers + Webhook Listener)
cargo run -- all --config config.toml

# Or run coordinator only
cargo run -- coordinator --config config.toml

# Or run a specific worker tier pool
cargo run -- worker --tier tier1_local --config config.toml
cargo run -- worker --tier tier2_fast --config config.toml
cargo run -- worker --tier tier3_heavy --config config.toml

# Check queue status
cargo run -- status --config config.toml

# Manually enqueue an ad-hoc task
cargo run -- enqueue --payload "Summarize quantum computing" --tier tier2_fast
```

The Web UI and dashboard will be available at `http://localhost:8080/`.

---

## Building Your Own AI Projects on This Base

This repository is designed to be a clean starter template for derivative AI products. Here is how to extend it:

### 1. Registering Custom Tools
Implement the `Tool` trait in `src/tools/mod.rs` and register it with `ToolRegistry`:

```rust
use async_trait::async_trait;
use event_engine::tools::{Tool, ToolRegistry};
use serde_json::{json, Value};

pub struct MyApiTool;

#[async_trait]
impl Tool for MyApiTool {
    fn name(&self) -> &str {
        "search_database"
    }

    fn description(&self) -> &str {
        "Searches internal customer records by email"
    }

    fn parameters_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "email": { "type": "string" }
            },
            "required": ["email"]
        })
    }

    async fn execute(&self, args: Value) -> Result<Value, String> {
        let email = args["email"].as_str().unwrap_or_default();
        // Query database or API...
        Ok(json!({ "status": "found", "email": email }))
    }
}

// In your worker initialization:
let mut registry = ToolRegistry::new();
registry.register(std::sync::Arc::new(MyApiTool));
```

### 2. Adding Custom Event Listeners
Implement the `EventListener` trait in `src/listeners/mod.rs`:

```rust
use async_trait::async_trait;
use event_engine::event::RawEvent;
use event_engine::listeners::EventListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct KafkaEventListener {
    // ...
}

#[async_trait]
impl EventListener for KafkaEventListener {
    fn name(&self) -> &str {
        "kafka_listener"
    }

    async fn start(&self, tx: mpsc::Sender<RawEvent>, cancel: CancellationToken) -> anyhow::Result<()> {
        // Poll messages and tx.send(RawEvent::new("kafka", payload)).await
        Ok(())
    }
}
```

### 3. Adding New Model Providers / Tiers
All worker tiers communicate over OpenAI-compatible endpoints (`/v1/chat/completions`). You can configure any provider (OpenAI, Anthropic via proxy, Groq, DeepSeek, Local vLLM, Ollama) directly in `config.toml`:

```toml
[tiers.tier2_fast]
provider_url = "https://api.groq.com/openai/v1"
model = "llama-3.3-70b-versatile"
api_key_env = "GROQ_API_KEY"
concurrency = 4
can_escalate = true
timeout_secs = 30
```

---

## Directory Structure

```text
├── config.example.toml     # Starter config template
├── config.toml             # Active hot-reloadable config
├── .env.example            # Environment variable template
├── data/                   # SQLite database (data/queue.db)
├── inbox/                  # Monitored directory for drop-in events
├── outputs/                # Directory where task outputs are saved
├── static/                 # Embedded dashboard and Web UI
├── examples/               # Domain-specific scripts, workflows, and tests
├── src/
│   ├── classifier/         # Ollaya client & fallback heuristic routing
│   ├── config.rs           # Hot-reloadable engine configuration
│   ├── event.rs            # Raw and Classified event data types
│   ├── lib.rs              # Public library exports
│   ├── listeners/          # File, HTTP, Unix socket, and stdin listeners
│   ├── main.rs             # CLI application entry point
│   ├── queue/              # SQLite persistent task queue
│   ├── sink/               # Output writers and formatters
│   ├── tools/              # Extensible Tool trait, Scraper, File tools
│   └── workers/            # Tiered worker loops, LLM client, escalation
└── tests/                  # Integration tests
```

---

## Development & Testing

Run all unit and integration tests:
```bash
cargo test
```

Check linting and formatting:
```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
```

---

## License

MIT / Apache 2.0.
