use serde::Serialize;
use serde_json::{Value, json};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

// Keep the CLI's human-readable reasons and expose the same facts to the
// console, both when previewing an operation and when rechecking it under lock.
#[derive(Debug, Error, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Impact {
    #[error("{0}")]
    UpgradeAgents(crate::agent::Upgrade),
    #[error(
        "将停止集群 {cluster} 的 {active} 个活动进程。Yama 的成员和 Pool 路由、Oni 的内存数据将丢失。"
    )]
    StopCluster { cluster: String, active: usize },
    #[error(
        "停止或重启 {cluster} 的 {instance} 会丢失成员和全部 Pool 路由。重新启动后需重新创建 Pool，旧数据无法通过新 Pool 访问。"
    )]
    StopYama { cluster: String, instance: String },
    #[error("停止或重启 {cluster} 的 {instance} 会丢失该进程中的全部内存数据。")]
    StopOni { cluster: String, instance: String },
    #[error("无法从 Yama 确认 {cluster} 的分片多数派，停止 {instance} 可能影响可用性。")]
    UnknownQuorum { cluster: String, instance: String },
    #[error("停止 {cluster} 的 {instance} 后，{affected} 个分片将无法维持 Raft 多数派。")]
    LoseQuorum {
        cluster: String,
        instance: String,
        affected: usize,
    },
    #[error("永久删除 {directory} 及各远程机器上属于该集群的配置、数据和日志")]
    DeleteCluster { directory: String },
}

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
    #[error("{message}")]
    Core {
        code: &'static str,
        status: i32,
        message: String,
    },
    #[error("{message}")]
    Startup { message: String, output: String },
    #[error("{reason}. Confirm with --confirm {target}")]
    Confirmation { reason: Impact, target: String },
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
            Self::Core { code, .. } => code,
            Self::Confirmation { .. } => "confirmation_required",
            Self::Failed(_) | Self::Startup { .. } => "operation_failed",
            Self::Io(_) => "io_error",
            _ => "invalid_data",
        };
        let mut detail = json!({"code": code, "message": self.to_string()});
        if let Self::Core { status, .. } = self {
            detail["status"] = json!(status);
        }
        if let Self::Startup { output, .. } = self {
            detail["output"] = json!(output);
        }
        if let Self::Confirmation { target, reason } = self {
            detail["confirm"] = json!(target);
            detail["reason"] = json!(reason.to_string());
            detail["impact"] = json!(reason);
        }
        detail
    }
}

pub fn confirm(provided: Option<&str>, target: &str, reason: Impact) -> Result<()> {
    if provided != Some(target) {
        return Err(Error::Confirmation {
            target: target.to_owned(),
            reason,
        });
    }
    Ok(())
}
