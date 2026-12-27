use serde::Serialize;
use serde_json::{Value, json};
use thiserror::Error;

#[allow(clippy::enum_variant_names)] // The shared schema prefixes every variant with PAIN_ERR_.
mod pain {
    include!(concat!(env!("OUT_DIR"), "/pain.rs"));
}

pub use pain::ErrorCode;

pub type Result<T> = std::result::Result<T, Error>;

// Keep the CLI's human-readable reasons and expose the same facts to the
// console, both when previewing an operation and when rechecking it under lock.
#[derive(Debug, Error, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Impact {
    #[error("{0}")]
    UpgradeAgents(crate::agent::Upgrade),
    #[error(
        "将停止集群 {cluster} 的 {active} 个活动进程。Yama 将保留成员和 Pool 分配记录，Oni 的内存数据将丢失。"
    )]
    StopCluster { cluster: String, active: usize },
    #[error(
        "停止或重启 {cluster} 的 {instance} 会暂时中断 Pool 路由查询。重启后需等待成员心跳和分片 Leader 就绪。"
    )]
    StopYama { cluster: String, instance: String },
    #[error(
        "停止或重启 {cluster} 的 {instance} 时，如果它是 Leader，重新选主期间 Pool 路由查询可能暂时中断。"
    )]
    StopYamaReplica { cluster: String, instance: String },
    #[error(
        "停止或重启 {cluster} 的 {instance} 后，无法确认 Yama 仍有多数派，Pool 路由查询和元数据更新可能中断。"
    )]
    LoseYamaQuorum { cluster: String, instance: String },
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
    #[error("{first} and {second} both resolve to {address}")]
    Alias {
        first: String,
        second: String,
        address: std::net::Ipv4Addr,
    },
    #[error("{0}")]
    NotFound(String),
    #[error("Event history changed or expired. Start a new query.")]
    CursorExpired,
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
    #[error("pctl-daemon {address}: {message}")]
    Node {
        address: std::net::SocketAddrV4,
        code: String,
        message: String,
    },
    #[error("{message}")]
    Startup { message: String, output: String },
    #[error("{reason}. Confirm with --confirm {target}")]
    Confirmation { reason: Impact, target: String },
    #[error("{source}")]
    Machine {
        host: String,
        issue: &'static str,
        source: Box<Error>,
    },
    #[error("{source}")]
    Preparation {
        source: Box<Error>,
        machines: Vec<crate::machine::Outcome>,
    },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("Invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
}

impl Error {
    pub fn on_machine(self, host: impl ToString, issue: &'static str) -> Self {
        Self::Machine {
            host: host.to_string(),
            issue,
            source: Box::new(self),
        }
    }

    pub fn from_status(status: i32, message: String) -> Self {
        use ErrorCode::*;

        // Keep the original status even for transport errors and newer Pain codes.
        let code = match ErrorCode::try_from(status) {
            Ok(PainErrNotFound) => "not_found",
            Ok(PainErrInvalidArgument) => "invalid_argument",
            Ok(
                PainErrAlreadyExists
                | PainErrUnavailable
                | PainErrNotLeader
                | PainErrFailedPrecondition
                | PainErrResourceExhausted
                | PainErrStale,
            ) => "conflict",
            Ok(PainErrIoError) => "io_error",
            _ => "operation_failed",
        };
        Self::Core {
            code,
            status,
            message,
        }
    }

    pub(crate) fn code(&self) -> &str {
        match self {
            Self::Machine { source, .. } | Self::Preparation { source, .. } => source.code(),
            Self::Invalid(_) | Self::Alias { .. } => "invalid_argument",
            Self::NotFound(_) => "not_found",
            Self::CursorExpired => "cursor_expired",
            Self::Conflict(_) => "conflict",
            Self::Core { code, .. } => code,
            Self::Node { code, .. } => code.as_str(),
            Self::Confirmation { .. } => "confirmation_required",
            Self::Failed(_) | Self::Startup { .. } => "operation_failed",
            Self::Io(_) => "io_error",
            Self::Json(_) => "invalid_data",
        }
    }

    pub fn detail(&self) -> Value {
        if let Self::Machine {
            host,
            issue,
            source,
        } = self
        {
            let mut detail = source.detail();
            detail["host"] = json!(host);
            detail["issue"] = json!(issue);
            return detail;
        }
        if let Self::Preparation { source, machines } = self {
            let mut detail = source.detail();
            detail["machines"] = json!(machines);
            return detail;
        }
        let mut detail = json!({"code": self.code(), "message": self.to_string()});
        if let Self::Node { address, .. } = self {
            detail["daemon"] = json!(address);
        }
        if let Self::Alias {
            first,
            second,
            address,
        } = self
        {
            detail["issue"] = json!("alias");
            detail["hosts"] = json!([first, second]);
            detail["host"] = json!(address);
        }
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
