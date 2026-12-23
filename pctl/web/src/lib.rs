//! Independent HTTP surfaces for Rinne and pctl daemons, sharing the JSON CLI transport.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const MAX_UPLOAD_BYTES: u64 = 1024 * 1024 * 1024;

mod api;

use axum::{
    Router,
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{MethodRouter, get, post},
};
use std::{net::SocketAddrV4, path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum Service {
    Web { monitoring: bool },
    Manager { manager_id: String },
    Agent { manager_id: String },
}

impl Service {
    pub fn command(&self) -> &'static str {
        match self {
            Self::Web { .. } => "web",
            Self::Manager { .. } | Self::Agent { .. } => "daemon",
        }
    }
}

#[derive(Clone)]
struct Console {
    home: PathBuf,
    core: PathBuf,
    address: String,
    service: Service,
    build: String,
    pctl_version: &'static str,
    clients: Arc<Semaphore>,
    uploads: Arc<Semaphore>,
}

async fn local_origin(State(app): State<Console>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let host = headers.get("host").and_then(|s| s.to_str().ok());
    let origin = headers.get("origin");
    let write = request.method() != Method::GET;
    // The catalog ID prevents accidental cross-catalog calls. It is not a credential.
    let allowed = match &app.service {
        Service::Web { .. } => match origin {
            Some(value) => value == format!("http://{}", app.address).as_str(),
            None => !write,
        },
        Service::Agent { manager_id } => {
            origin.is_none()
                && (!write
                    || headers
                        .get("x-pctl-manager-id")
                        .is_some_and(|value| value == manager_id.as_str()))
        }
        Service::Manager { .. } => origin.is_none() && !write,
    };
    if host != Some(app.address.as_str())
        || !allowed
        || (write && headers.get("x-pctl").is_none_or(|value| value != "1"))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert("cache-control", HeaderValue::from_static("no-store"));
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert("content-security-policy", HeaderValue::from_static(
        "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'self'"));
    response
}

fn asset(
    content_type: &'static str,
    source: &'static (impl AsRef<[u8]> + ?Sized),
) -> MethodRouter<Console> {
    let source = source.as_ref();
    get(move || async move { ([("content-type", content_type)], source) })
}

fn web_routes() -> Router<Console> {
    let js = |source| asset("text/javascript; charset=utf-8", source);
    let svg = |source| asset("image/svg+xml", source);
    Router::new()
        .route(
            "/",
            get(|| async { Html(include_str!("../assets/index.html")) }),
        )
        .route("/app.js", js(include_str!("../assets/app.js")))
        .route(
            "/snow.js",
            js(include_str!(concat!(env!("OUT_DIR"), "/snow.js"))),
        )
        .route(
            "/snow.css",
            asset(
                "text/css; charset=utf-8",
                include_str!(concat!(env!("OUT_DIR"), "/snow.css")),
            ),
        )
        .route(
            "/snow.txt",
            asset(
                "text/plain; charset=utf-8",
                include_str!(concat!(env!("OUT_DIR"), "/snow.txt")),
            ),
        )
        .route("/i18n.js", js(include_str!("../assets/i18n.js")))
        .route("/en.js", js(include_str!("../assets/en.js")))
        .route("/zh-CN.js", js(include_str!("../assets/zh-CN.js")))
        .route("/ui.js", js(include_str!("../assets/ui.js")))
        .route("/select.js", js(include_str!("../assets/select.js")))
        .route("/packages.js", js(include_str!("../assets/packages.js")))
        .route("/events.js", js(include_str!("../assets/events.js")))
        .route("/views.js", js(include_str!("../assets/views.js")))
        .route("/forms.js", js(include_str!("../assets/forms.js")))
        .route("/flags.js", js(include_str!("../assets/flags.js")))
        .route("/logs.js", js(include_str!("../assets/logs.js")))
        .route("/logo.svg", svg(include_str!("../assets/logo.svg")))
        .route("/donut-2a.svg", svg(include_str!("../assets/donut-2a.svg")))
        .route("/donut-2b.svg", svg(include_str!("../assets/donut-2b.svg")))
        .route("/line-01.svg", svg(include_str!("../assets/line-01.svg")))
        .route("/line-02.svg", svg(include_str!("../assets/line-02.svg")))
        .route(
            "/inter-latin.woff2",
            asset("font/woff2", include_bytes!("../assets/inter-latin.woff2")),
        )
        .route(
            "/inter-OFL.txt",
            asset(
                "text/plain; charset=utf-8",
                include_str!("../assets/inter-OFL.txt"),
            ),
        )
        .route(
            "/style.css",
            asset(
                "text/css; charset=utf-8",
                include_str!("../assets/style.css"),
            ),
        )
        .route("/api/v1/version", get(api::version))
        // Allow 96 fully qualified hostnames before they resolve to IPv4.
        .route(
            "/api/v1/machines/prepare",
            post(api::prepare).layer(DefaultBodyLimit::max(32 * 1024)),
        )
        .route("/api/v1/packages", get(api::packages).post(api::upload))
        .route("/api/v1/packages/import", post(api::import))
        .route("/api/v1/templates", get(api::templates))
        .route("/api/v1/templates/:action", post(api::template_action))
        .route(
            "/deployment.js",
            js(include_str!("../assets/deployment.js")),
        )
        .route("/api/v1/clusters", get(api::list).post(api::create))
        .route("/api/v1/clusters/:name", get(api::show))
        .route("/api/v1/clusters/:name/events", get(api::events))
        .route(
            "/api/v1/clusters/:name/pools",
            get(api::list_pools).post(api::create_pool),
        )
        .route("/api/v1/clusters/:name/pools/:pool", get(api::show_pool))
        .route("/api/v1/clusters/:name/:action", post(api::cluster_action))
        .route("/api/v1/clusters/:name/instances/:id/logs", get(api::logs))
        .route(
            "/api/v1/clusters/:name/instances/:id/flags",
            get(api::flags).post(api::set_flag),
        )
        .route(
            "/api/v1/clusters/:name/instances/:id/:action",
            post(api::instance_action),
        )
}

fn router(app: Console) -> Router {
    let routes = match &app.service {
        Service::Web { .. } => web_routes(),
        Service::Manager { .. } => Router::new(),
        Service::Agent { .. } => Router::new()
            .route("/api/v1/nodes/:key/action", post(api::node_action))
            .route("/api/v1/nodes/:key/core", post(api::node_install)),
    };
    routes
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .layer(middleware::from_fn_with_state(app.clone(), local_origin))
        .with_state(app)
}

async fn health(State(app): State<Console>) -> Response {
    match app.service {
        Service::Agent { manager_id } => (
            [
                ("x-pctl-build", app.build),
                ("x-pctl-version", app.pctl_version.to_owned()),
                ("x-pctl-service", "agent".to_owned()),
                ("x-pctl-manager-id", manager_id),
            ],
            "OK",
        )
            .into_response(),
        _ => ([("x-pctl-service", app.service.command())], "OK").into_response(),
    }
}

pub fn serve(
    address: SocketAddrV4,
    home: PathBuf,
    core: PathBuf,
    service: Service,
    build: String,
    pctl_version: &'static str,
) -> std::io::Result<()> {
    let app = Console {
        home,
        core,
        address: address.to_string(),
        service,
        build,
        pctl_version,
        clients: Arc::new(Semaphore::new(12)),
        uploads: Arc::new(Semaphore::new(1)),
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let listener = tokio::net::TcpListener::bind(address).await?;
            axum::serve(listener, router(app)).await
        })
}
