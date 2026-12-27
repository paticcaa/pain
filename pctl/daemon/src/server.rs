//! Every daemon serves the same node API, including on the console host.
use crate::metrics::Metrics;
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use pctl_control::{
    command,
    error::Result,
    events::otlp,
    host,
    http::{self, Reply, fail, invalid},
    model::{now_ms, validate_name},
    node::{self, Operation},
    service::{self, Identity, Service},
    store::Store,
};
use serde_json::Value;
use std::{
    net::SocketAddrV4,
    sync::{Arc, Mutex},
};
use tokio::sync::Semaphore;

struct Server {
    store: Store,
    listen: SocketAddrV4,
    id: Identity,
    receiver: Arc<otlp::Receiver>,
    metrics: Arc<Mutex<Metrics>>,
    build: String,
    clients: Arc<Semaphore>,
    uploads: Semaphore,
}

async fn check(State(app): State<Arc<Server>>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let host = headers.get("host").and_then(|s| s.to_str().ok());
    // These IDs guard against address reuse. They are not credentials.
    let allowed = request.method() == Method::GET
        || (headers.get("x-pctl").is_some_and(|v| v == "1")
            && headers
                .get("x-pctl-manager-id")
                .is_some_and(|v| v == app.id.manager_id.as_str())
            && headers
                .get("x-pctl-machine-id")
                .is_some_and(|v| v == app.id.machine_id.as_str()));
    if headers.contains_key("origin") || host != Some(app.listen.to_string().as_str()) || !allowed {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    response
}

async fn health(State(app): State<Arc<Server>>) -> Response {
    (
        [
            ("x-pctl-service", "daemon"),
            ("x-pctl-build", app.build.as_str()),
            ("x-pctl-version", env!("CARGO_PKG_VERSION")),
            ("x-pctl-manager-id", app.id.manager_id.as_str()),
            ("x-pctl-machine-id", app.id.machine_id.as_str()),
        ],
        "OK",
    )
        .into_response()
}

async fn call(app: Arc<Server>, key: String, op: Operation) -> Reply {
    let Ok(permit) = app.clients.clone().try_acquire_owned() else {
        return fail(StatusCode::TOO_MANY_REQUESTS, "Daemon is busy");
    };
    // Hold the slot until the local operation finishes even if the caller disconnects.
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        command::envelope(node::run(&app.store, &app.id.machine_id, &key, op))
    })
    .await
    {
        Ok(data) => http::reply(data),
        Err(_) => fail(StatusCode::INTERNAL_SERVER_ERROR, "Node operation failed"),
    }
}

fn report(id: &Identity, key: &str, value: Value) -> Reply {
    let mut data = serde_json::to_value(id).expect("serializable identity");
    data[key] = value;
    http::reply(command::envelope(Ok(data)))
}

async fn drain(State(app): State<Arc<Server>>) -> Reply {
    report(&app.id, "events", app.receiver.drain())
}

async fn metrics(State(app): State<Arc<Server>>, Path(scope): Path<String>) -> Reply {
    let history = match scope.as_str() {
        "current" => false,
        "history" => true,
        _ => return invalid(),
    };
    report(
        &app.id,
        "metrics",
        app.metrics.lock().unwrap().snapshot(now_ms(), history),
    )
}

async fn action(
    State(app): State<Arc<Server>>,
    Path(key): Path<String>,
    Json(data): Json<Value>,
) -> Reply {
    let Ok(op) = serde_json::from_value(data) else {
        return invalid();
    };
    call(app, key, op).await
}

async fn install(
    State(app): State<Arc<Server>>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    if validate_name(&key).is_err() {
        return invalid();
    }
    let Ok(_upload) = app.uploads.try_acquire() else {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Another upload is in progress",
        );
    };
    match http::receive(&app.store.home, headers, body).await {
        Ok(file) => call(app.clone(), key, Operation::Install(file)).await,
        Err(error) => error,
    }
}

pub fn serve(store: Store) -> Result<()> {
    let _claim = host::claim()?;
    let (listener, settings) = service::listen(&store, "daemon")?;
    let build = super::build()?;
    let Service::Daemon(id) = &settings.service else {
        unreachable!()
    };
    let (loopback, receiver) = otlp::Receiver::bind(&store.home, &id.machine_id)?;
    host::publish(&store.home, &settings)?;
    let app = Arc::new(Server {
        store,
        listen: settings.listen,
        id: id.clone(),
        receiver: receiver.clone(),
        metrics: Metrics::start()?,
        build,
        clients: Arc::new(Semaphore::new(12)),
        uploads: Semaphore::new(1),
    });
    let router = Router::new()
        .route("/api/v1/nodes/:key/action", post(action))
        .route("/api/v1/nodes/:key/core", post(install))
        .route("/api/v1/nodes/events/drain", post(drain))
        .route("/api/v1/nodes/metrics/:scope", post(metrics))
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn_with_state(app.clone(), check))
        .with_state(app);
    http::serve([(listener, router), (loopback, receiver.router())])?;
    Ok(())
}
