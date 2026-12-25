//! HTTP transport shared by the console and the node API.
use crate::model::API_VERSION;
use crate::package::MAX_UPLOAD_BYTES;
use axum::{
    Json, Router,
    body::Body,
    http::{HeaderMap, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{fs::File, net::TcpListener, path::Path, time::Duration};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

pub type Reply = (StatusCode, Json<Value>);

pub fn fail(status: StatusCode, message: &str) -> Reply {
    (
        status,
        Json(
            json!({"api_version":API_VERSION,"ok":false,"error":{"code":"request_failed","message":message}}),
        ),
    )
}

pub fn invalid() -> Reply {
    fail(StatusCode::BAD_REQUEST, "Invalid action or identifier")
}

pub fn reply(data: Value) -> Reply {
    let code = match data["error"]["code"].as_str() {
        Some("invalid_argument") => StatusCode::BAD_REQUEST,
        Some("not_found") => StatusCode::NOT_FOUND,
        Some("cursor_expired") => StatusCode::GONE,
        Some("conflict" | "confirmation_required") => StatusCode::CONFLICT,
        _ if data["ok"] == true => StatusCode::OK,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(data))
}

pub async fn receive(home: &Path, headers: HeaderMap, mut body: Body) -> Result<File, Reply> {
    let too_large = || fail(StatusCode::PAYLOAD_TOO_LARGE, "Package exceeds 1 GiB");
    if headers
        .get("content-length")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_UPLOAD_BYTES)
    {
        return Err(too_large());
    }
    // Stream the body into an anonymous file. Keep the small JSON request
    // limit everywhere else. The caller cannot select a server-local file.
    let storage = || fail(StatusCode::INTERNAL_SERVER_ERROR, "Cannot store upload");
    let Ok(file) = tempfile::tempfile_in(home) else {
        return Err(storage());
    };
    let mut file = tokio::fs::File::from_std(file);
    let mut size = 0;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(60), body.frame()).await;
        let frame = match frame {
            Ok(None) => break,
            Ok(Some(Ok(frame))) => frame,
            Ok(Some(Err(_))) => return Err(fail(StatusCode::BAD_REQUEST, "Incomplete upload")),
            Err(_) => return Err(fail(StatusCode::REQUEST_TIMEOUT, "Upload timed out")),
        };
        if let Ok(bytes) = frame.into_data() {
            size += bytes.len() as u64;
            if size > MAX_UPLOAD_BYTES {
                return Err(too_large());
            }
            if file.write_all(&bytes).await.is_err() {
                return Err(storage());
            }
        }
    }
    if file.flush().await.is_err() || file.rewind().await.is_err() {
        return Err(storage());
    }
    Ok(file.into_std().await)
}

pub fn serve(servers: impl IntoIterator<Item = (TcpListener, Router)>) -> std::io::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            for (listener, router) in servers {
                listener.set_nonblocking(true)?;
                let listener = tokio::net::TcpListener::from_std(listener)?;
                tasks.spawn(async move { axum::serve(listener, router).await });
            }
            // A service must never advertise health after losing one of its listeners.
            tasks.join_next().await.expect("at least one listener")?
        })
}
