//! Health and status endpoints over HTTP/1.1 (feature `http`).
//!
//! For development and internal monitoring (probes, status, Prometheus), not for production
//! exposure: keep them on `127.0.0.1` (the default) or a trusted network, and set a bearer
//! token. They have no TLS, so the token crosses the network in the clear, no limit on
//! connections and no timeout for reading a request. `/status` and `/status/cluster` show the
//! names, listen addresses and key fingerprints of members and peers.

use crate::node::Node;
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{debug, warn};

/// The HTTP endpoints for health, status and metrics: where they listen, and their token.
/// For development and internal monitoring, on `127.0.0.1` or a trusted network only (see the
/// module docs).
#[derive(Debug, Clone)]
pub struct HttpConfig {
    /// Default `127.0.0.1:7480`.
    pub bind: SocketAddr,
    /// If set, every request needs `Authorization: Bearer <token>`.
    pub bearer_token: Option<String>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:7480".parse().expect("valid address"),
            bearer_token: None,
        }
    }
}

fn reply(status: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .header("cache-control", "no-store")
        .body(Full::new(body.into()))
        .expect("valid response")
}

fn json<T: serde::Serialize>(status: StatusCode, v: &T) -> Response<Full<Bytes>> {
    reply(
        status,
        "application/json",
        serde_json::to_vec(v).unwrap_or_default(),
    )
}

fn authorized(req: &Request<Incoming>, token: Option<&str>) -> bool {
    let Some(token) = token else { return true };
    let Some(given) = req
        .headers()
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
    else {
        return false;
    };
    // constant-time compare
    given.len() == token.len()
        && given
            .bytes()
            .zip(token.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

async fn handle(
    node: Arc<Node>,
    token: Option<String>,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if !authorized(&req, token.as_deref()) {
        return reply(StatusCode::UNAUTHORIZED, "text/plain", "unauthorized\n");
    }
    if req.method() != Method::GET {
        return reply(StatusCode::METHOD_NOT_ALLOWED, "text/plain", "only GET\n");
    }
    let up = |ok: bool| {
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        }
    };
    match req.uri().path() {
        "/health/live" => reply(
            up(node.is_live()),
            "text/plain",
            if node.is_live() { "live\n" } else { "dead\n" },
        ),
        "/health/ready" => json(up(node.is_ready()), &node.health()),
        "/health" => {
            let h = node.health();
            json(up(h.status != crate::health::Status::Unhealthy), &h)
        }
        "/status" => json(StatusCode::OK, &node.status()),
        "/status/cluster" => json(StatusCode::OK, &node.cluster_status().await),
        "/metrics" => reply(
            StatusCode::OK,
            "text/plain; version=0.0.4",
            node.prometheus(),
        ),
        _ => reply(StatusCode::NOT_FOUND, "text/plain", "not found\n"),
    }
}

pub(crate) async fn serve(
    node: Arc<Node>,
    config: HttpConfig,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(config.bind).await?;
    let local = listener.local_addr()?;
    // hold the node weakly: the listener must not keep it alive
    let weak = Arc::downgrade(&node);
    drop(node);
    let task = tokio::spawn(async move {
        loop {
            let (stream, addr) = match listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    // e.g. out of file descriptors: retrying right away would spin
                    warn!(error = %e, "HTTP accept failed");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            };
            let (weak, token) = (weak.clone(), config.bearer_token.clone());
            tokio::spawn(async move {
                let service = service_fn(move |req| {
                    let (weak, token) = (weak.clone(), token.clone());
                    async move {
                        Ok::<_, std::convert::Infallible>(match weak.upgrade() {
                            Some(node) => handle(node, token, req).await,
                            None => reply(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "text/plain",
                                "shutting down\n",
                            ),
                        })
                    }
                });
                if let Err(e) = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await
                {
                    debug!(%addr, error = %e, "HTTP connection error");
                }
            });
        }
    });
    Ok((local, task))
}
