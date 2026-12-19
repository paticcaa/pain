use serde_json::{Value, json};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Failed(String),
    #[error("{reason}. Confirm with --confirm {target}")]
    Confirmation { reason: String, target: String },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("Invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Invalid cluster config: {0}")]
    Decode(#[from] toml::de::Error),
    #[error(transparent)]
    Encode(#[from] toml::ser::Error),
}

impl Error {
    pub fn detail(&self) -> Value {
        let code = match self {
            Self::Invalid(_) => "invalid_argument",
            Self::NotFound(_) => "not_found",
            Self::Conflict(_) => "conflict",
            Self::Confirmation { .. } => "confirmation_required",
            Self::Failed(_) => "operation_failed",
            Self::Io(_) => "io_error",
            _ => "invalid_data",
        };
        let mut detail = json!({"code": code, "message": self.to_string()});
        if let Self::Confirmation { target, reason } = self {
            detail["confirm"] = json!(target);
            detail["reason"] = json!(reason);
        }
        detail
    }
}

pub fn confirm(provided: Option<&str>, target: &str, reason: String) -> Result<()> {
    if provided != Some(target) {
        return Err(Error::Confirmation {
            target: target.to_owned(),
            reason,
        });
    }
    Ok(())
}
