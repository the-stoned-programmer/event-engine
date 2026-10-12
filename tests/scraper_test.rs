use event_engine::tools::file_io::FileTools;
use event_engine::tools::scraper::{ScrapeStage, TwoStageScraper};
use tempfile::tempdir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[test]
fn test_clean_and_convert_html() {
    let scraper = TwoStageScraper::default();
    let sample_html = r#"
<!DOCTYPE html>
<html>
<head>
    <title>Rust Event Engine Blog</title>
    <style>body { color: red; }</style>
    <script>console.log("analytics");</script>
</head>
<body>
    <header><h1>Event Engine News</h1></header>
    <main>
        <h2>Release Notes</h2>
        <p>This is a <strong>breakthrough</strong> release with hot swappable models.</p>
        <ul>
            <li>Feature 1: Ollaya classifier</li>
            <li>Feature 2: Persistent queue</li>
        </ul>
    </main>
    <footer>Copyright 2026</footer>
</body>
</html>
"#;

    let (title, markdown) = scraper.clean_and_convert_html(sample_html);
    assert_eq!(title, Some("Rust Event Engine Blog".to_string()));
    assert!(markdown.contains("Release Notes"));
    assert!(markdown.contains("Feature 1: Ollaya classifier"));
    assert!(!markdown.contains("analytics"));
}

#[tokio::test]
async fn test_scraper_stage1_static_html() {
    let mock_server = MockServer::start().await;

    let html = r#"
<!DOCTYPE html>
<html>
<head><title>Mocked Article</title></head>
<body>
    <h1>Article Title</h1>
    <p>This is a comprehensive article about high-performance event engines written in Rust. It contains sufficient text so that the lightweight scraper recognizes it as complete content without requiring a headless browser.</p>
</body>
</html>
"#;

    Mock::given(method("GET"))
        .and(path("/article"))
        .respond_with(ResponseTemplate::new(200).set_body_string(html))
        .mount(&mock_server)
        .await;

    let scraper = TwoStageScraper::default();
    let url = format!("{}/article", mock_server.uri());

    let result = scraper.scrape(&url, false).await.expect("Scraping failed");
    assert_eq!(result.stage, ScrapeStage::Lightweight);
    assert_eq!(result.title, Some("Mocked Article".to_string()));
    assert!(result.markdown.contains("Article Title"));
    assert!(result.markdown.contains("high-performance event engines"));
}

#[tokio::test]
async fn test_file_tools_read_write_list() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("sub/test.txt");

    // Write file
    FileTools::write_file(&file_path, "Hello from tools").unwrap();
    assert!(file_path.exists());

    // Read file
    let content = FileTools::read_file(&file_path).unwrap();
    assert_eq!(content, "Hello from tools");

    // List dir
    let entries = FileTools::list_directory(dir.path().join("sub")).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0], file_path);
}

#[tokio::test]
async fn test_dynamic_tool_registration() {
    use async_trait::async_trait;
    use event_engine::tools::{Tool, ToolRegistry};
    use serde_json::json;

    struct EchoTool;
    #[async_trait]
    impl Tool for EchoTool {
        fn name(&self) -> &str {
            "echo"
        }
        fn description(&self) -> &str {
            "Echoes input"
        }
        fn parameters_schema(&self) -> serde_json::Value {
            json!({
                "type": "object",
                "properties": {
                    "msg": { "type": "string" }
                }
            })
        }
        async fn execute(&self, args: serde_json::Value) -> Result<serde_json::Value, String> {
            Ok(json!({ "reply": args.get("msg").and_then(|v| v.as_str()).unwrap_or("") }))
        }
    }

    let mut registry = ToolRegistry::new();
    registry.register(std::sync::Arc::new(EchoTool));

    let tool = registry.get("echo").expect("tool should be registered");
    let res = tool.execute(json!({"msg": "hello world"})).await.unwrap();
    assert_eq!(res["reply"], "hello world");

    let defs = registry.to_function_definitions();
    assert_eq!(defs.len(), 1);
    assert_eq!(defs[0]["function"]["name"], "echo");
}
