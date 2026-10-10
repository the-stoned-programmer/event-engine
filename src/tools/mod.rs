pub mod file_io;
pub mod scraper;

pub use file_io::{FileToolError, FileTools};
pub use scraper::{ScrapeResult, ScrapeStage, ScraperError, TwoStageScraper};

#[derive(Clone, Default)]
pub struct ToolRegistry {
    pub scraper: TwoStageScraper,
    pub file_tools: FileTools,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            scraper: TwoStageScraper::default(),
            file_tools: FileTools::new(),
        }
    }
}
