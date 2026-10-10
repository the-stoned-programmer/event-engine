use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, thiserror::Error)]
pub enum FileToolError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("File not found: {0}")]
    NotFound(String),
}

pub type Result<T> = std::result::Result<T, FileToolError>;

#[derive(Clone, Default)]
pub struct FileTools;

impl FileTools {
    pub fn new() -> Self {
        Self
    }

    pub fn read_file(path: impl AsRef<Path>) -> Result<String> {
        let p = path.as_ref();
        if !p.exists() {
            return Err(FileToolError::NotFound(p.display().to_string()));
        }
        Ok(fs::read_to_string(p)?)
    }

    pub fn write_file(path: impl AsRef<Path>, content: &str) -> Result<()> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(p, content)?;
        Ok(())
    }

    pub fn list_directory(path: impl AsRef<Path>) -> Result<Vec<PathBuf>> {
        let p = path.as_ref();
        if !p.exists() {
            return Err(FileToolError::NotFound(p.display().to_string()));
        }
        let mut entries = Vec::new();
        for entry in fs::read_dir(p)? {
            let entry = entry?;
            entries.push(entry.path());
        }
        Ok(entries)
    }
}
