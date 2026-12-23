use crate::config::Config;
use crate::state::{ProxyStats, SharedState};
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri, Version};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

/// Streaming body type shared by outbound requests and inbound responses.
type ProxyBody = BoxBody<Bytes, hyper::Error>;

/// Connection-pooling HTTP/1.1 + HTTP/2 client over TLS (or plain HTTP).
type ProxyClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, ProxyBody>;

/// Hop-by-hop headers that must not be forwarded in either direction.
const HOP_BY_HOP_HEADERS: [&str; 8] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// How long to wait for existing client connections during shutdown before aborting them.
const CONNECTION_SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

/// How long run_proxy must have survived before a failure resets restart backoff.
const LONG_RUN_RESET: Duration = Duration::from_secs(30);

/// Upstream TCP connect timeout (does not limit request/response streaming duration).
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Shared, cheaply cloneable per-connection request context.
#[derive(Clone)]
struct ProxyContext {
    client: ProxyClient,
    cfg: Arc<Config>,
    stats: Arc<ProxyStats>,
}

/// Build the pooled upstream client once per run.
#[allow(deprecated)] // hyper-rustls 0.27.11 deprecated with_native_roots without re-exporting rustls providers
fn build_client() -> anyhow::Result<ProxyClient> {
    // Configure the underlying TCP connector explicitly so we get lower latency
    // (TCP_NODELAY) and a bounded connect timeout on the upstream leg.
    let mut http = HttpConnector::new();
    // hyper-rustls forwards the original `https://` URI to the inner connector
    // for non-TLS handling decisions, so scheme enforcement must be disabled.
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(Some(UPSTREAM_CONNECT_TIMEOUT));

    let mut builder = Client::builder(TokioExecutor::new());
    builder
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(64)
        .pool_timer(TokioTimer::new())
        .timer(TokioTimer::new())
        .http2_keep_alive_interval(Duration::from_secs(30))
        .http2_keep_alive_timeout(Duration::from_secs(10))
        .http2_keep_alive_while_idle(true)
        .retry_canceled_requests(true);

    // No overall request timeout: streaming responses (e.g. SSE) can stay open
    // for minutes. Only connection establishment is bounded above.
    let https_builder = HttpsConnectorBuilder::new()
        .with_native_roots()
        .map_err(|err| anyhow::anyhow!("failed to load native root certificates: {err}"))?
        .https_or_http()
        .enable_http1()
        .enable_http2();

    // Attach our tuned HttpConnector instead of the builder's default one.
    let connector = https_builder.wrap_connector(http);

    let client: ProxyClient = builder.build(connector);
    Ok(client)
}

/// Collect header names listed in all `Connection` headers (lowercased).
fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    let mut tokens = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        if let Ok(text) = value.to_str() {
            for token in text.split(',') {
                let token = token.trim();
                if !token.is_empty() {
                    tokens.push(token.to_ascii_lowercase());
                }
            }
        }
    }
    tokens
}

/// Remove hop-by-hop headers, any headers named by `Connection`, plus `Host`
/// and `Content-Length` (hyper re-frames bodies based on the body size hints).
fn remove_hop_by_hop_headers(headers: &mut HeaderMap, connection_tokens: &[String]) {
    for name in HOP_BY_HOP_HEADERS {
        if let Ok(name) = HeaderName::from_bytes(name.as_bytes()) {
            headers.remove(name);
        }
    }
    for token in connection_tokens {
        if let Ok(name) = HeaderName::from_bytes(token.as_bytes()) {
            headers.remove(name);
        }
    }
    headers.remove(header::HOST);
    headers.remove(header::CONTENT_LENGTH);
}

/// An empty streaming body with the proxy's body error type.
fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never: Infallible| -> hyper::Error { match never {} })
        .boxed()
}

/// A small plain-text response body (hyper derives `Content-Length` from `Full`).
fn text_response(status: StatusCode, message: impl AsRef<str>) -> Response<ProxyBody> {
    let bytes = Bytes::copy_from_slice(message.as_ref().as_bytes());
    let body = Full::new(bytes)
        .map_err(|never: Infallible| -> hyper::Error { match never {} })
        .boxed();
    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

/// Log an upstream failure (always) and the one-line request summary (if enabled).
fn log_upstream_failure(
    cfg: &Config,
    method: &Method,
    path: &str,
    elapsed: Duration,
    detail: &str,
) {
    crate::logging::error(format!(
        "proxy {} {} failed after {} ms: {detail}",
        method,
        path,
        elapsed.as_millis()
    ));
    if cfg.log_requests {
        crate::logging::info(format!(
            "{} {} -> 502 ({} ms)",
            method,
            path,
            elapsed.as_millis()
        ));
    }
}

/// Forward one request upstream while streaming both request and response bodies.
async fn proxy_request(req: Request<Incoming>, ctx: ProxyContext) -> Response<ProxyBody> {
    let start = Instant::now();
    let _active = ctx.stats.begin_active();
    ctx.stats.inc_total();

    let (mut parts, incoming_body) = req.into_parts();
    let method = parts.method.clone();
    let path = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());

    let upstream_uri = match format!("{}{}", ctx.cfg.target_base(), path).parse::<Uri>() {
        Ok(uri) => uri,
        Err(err) => {
            let elapsed = start.elapsed();
            ctx.stats.inc_failed();
            let detail = format!("invalid upstream URI for {path}: {err}");
            log_upstream_failure(&ctx.cfg, &method, &path, elapsed, &detail);
            return text_response(StatusCode::BAD_GATEWAY, format!("bad gateway: {detail}"));
        }
    };

    // Preserve end-to-end headers (Authorization, Content-Type, etc.) while
    // dropping hop-by-hop headers and letting hyper re-frame the request body.
    let connection_tokens = connection_header_tokens(&parts.headers);
    remove_hop_by_hop_headers(&mut parts.headers, &connection_tokens);
    parts.uri = upstream_uri;
    parts.version = Version::HTTP_11;

    // Box the Incoming body directly: never read the whole request into memory.
    let outbound = Request::from_parts(parts, incoming_body.boxed());

    let upstream_resp = match ctx.client.request(outbound).await {
        Ok(resp) => resp,
        Err(err) => {
            let elapsed = start.elapsed();
            ctx.stats.inc_failed();
            let detail = format!("upstream request failed: {err}");
            log_upstream_failure(&ctx.cfg, &method, &path, elapsed, &detail);
            return text_response(StatusCode::BAD_GATEWAY, detail);
        }
    };

    let (mut resp_parts, resp_incoming) = upstream_resp.into_parts();
    let status = resp_parts.status;

    // Informational responses are not final responses; treat as bad gateway.
    if status.is_informational() {
        let elapsed = start.elapsed();
        ctx.stats.inc_failed();
        let detail = format!("upstream returned informational status {}", status.as_u16());
        log_upstream_failure(&ctx.cfg, &method, &path, elapsed, &detail);
        return text_response(StatusCode::BAD_GATEWAY, detail);
    }

    // For HEAD, keep the upstream Content-Length describing the representation
    // that a GET would return; there is no body to frame in that case.
    let head_content_length = if method == Method::HEAD {
        resp_parts.headers.get(header::CONTENT_LENGTH).cloned()
    } else {
        None
    };

    let resp_connection_tokens = connection_header_tokens(&resp_parts.headers);
    remove_hop_by_hop_headers(&mut resp_parts.headers, &resp_connection_tokens);
    if let Some(content_length) = head_content_length {
        resp_parts.headers.insert(header::CONTENT_LENGTH, content_length);
    }

    let status_forbids_body = matches!(
        status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::NOT_MODIFIED
    );

    // Stream the upstream response body without buffering so SSE chunks are
    // forwarded to the client as soon as they arrive.
    let body = if method == Method::HEAD || status_forbids_body {
        empty_body()
    } else {
        resp_incoming.boxed()
    };

    let response = Response::from_parts(resp_parts, body);
    if ctx.cfg.log_requests {
        crate::logging::info(format!(
            "{} {} -> {} ({} ms)",
            method,
            path,
            status.as_u16(),
            start.elapsed().as_millis()
        ));
    }
    response
}

/// Serve HTTP/1.1 requests on one accepted client connection until it closes.
async fn serve_client_connection(stream: TcpStream, ctx: ProxyContext) {
    // Low-latency forwarding for streaming responses (e.g. SSE).
    let _ = stream.set_nodelay(true);

    let io = TokioIo::new(stream);
    let service = service_fn(move |req: Request<Incoming>| {
        let ctx = ctx.clone();
        async move { Ok::<_, Infallible>(proxy_request(req, ctx).await) }
    });

    if let Err(err) = http1::Builder::new()
        .keep_alive(true)
        .serve_connection(io, service)
        .await
    {
        // Most errors here are client disconnects or malformed requests; keep
        // them out of the normal request log to avoid noise.
        let _ = err;
    }
}

/// Run the streaming HTTPS reverse proxy until `cancel` is triggered.
/// Binds `listen_host:listen_port`, updates `state.proxy`, and returns on
/// error/cancel.
pub async fn run_proxy(
    cfg: Config,
    cancel: CancellationToken,
    stats: Arc<ProxyStats>,
    state: SharedState,
) -> anyhow::Result<()> {
    // Build the upstream client first so a TLS/root-store failure is reported
    // through both state and the returned error before we claim to be running.
    let client = match build_client() {
        Ok(client) => client,
        Err(err) => {
            let msg = format!("{err:#}");
            state.update(|s| {
                s.proxy.running = false;
                s.proxy.pid = None;
                s.proxy.last_error = Some(msg.clone());
            });
            crate::logging::error(format!("proxy client initialization failed: {msg}"));
            return Err(err);
        }
    };

    let bind_addr = (cfg.listen_host.as_str(), cfg.listen_port);
    let listener = match TcpListener::bind(bind_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            let msg = format!(
                "failed to bind {}:{}: {err}",
                cfg.listen_host, cfg.listen_port
            );
            state.update(|s| {
                s.proxy.running = false;
                s.proxy.pid = None;
                s.proxy.last_error = Some(msg.clone());
            });
            crate::logging::error(format!("proxy {msg}"));
            return Err(anyhow::anyhow!(msg));
        }
    };

    let detail = format!(
        "listening on {}:{} -> {}",
        cfg.listen_host,
        cfg.listen_port,
        cfg.target_base()
    );
    state.update(|s| {
        s.proxy.running = true;
        s.proxy.pid = None;
        s.proxy.since = Some(crate::state::now_rfc3339());
        s.proxy.last_error = None;
        s.proxy.detail = Some(detail.clone());
    });
    crate::logging::info(format!("proxy {detail}"));

    let ctx = ProxyContext {
        client,
        cfg: Arc::new(cfg),
        stats,
    };

    let mut connections: JoinSet<()> = JoinSet::new();

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = joined {
                    if !err.is_cancelled() {
                        crate::logging::warn(format!("proxy connection task error: {err}"));
                    }
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let conn_ctx = ctx.clone();
                        connections.spawn(serve_client_connection(stream, conn_ctx));
                    }
                    Err(err) => {
                        crate::logging::warn(format!("proxy accept error: {err}"));
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                        }
                    }
                }
            }
        }
    }

    // Stop accepting immediately, then give existing connections a brief grace
    // period before aborting idle keep-alive / long-lived streaming connections.
    drop(listener);
    let drained = tokio::time::timeout(CONNECTION_SHUTDOWN_GRACE, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() || !connections.is_empty() {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }

    Ok(())
}

/// Supervise the proxy: restart it with exponential backoff on failure.
pub async fn supervise_proxy(
    cfg: Config,
    cancel: CancellationToken,
    stats: Arc<ProxyStats>,
    state: SharedState,
) {
    let max_backoff_secs = cfg.max_backoff_secs.max(1);
    let mut backoff_secs: u64 = 1;

    loop {
        if cancel.is_cancelled() {
            state.update(|s| {
                s.proxy.running = false;
                s.proxy.pid = None;
            });
            break;
        }

        let started = Instant::now();
        let run_cancel = cancel.child_token();
        let result = run_proxy(cfg.clone(), run_cancel, stats.clone(), state.clone()).await;

        // Parent cancellation takes precedence over any run result.
        if cancel.is_cancelled() {
            state.update(|s| {
                s.proxy.running = false;
                s.proxy.pid = None;
            });
            break;
        }

        match result {
            Ok(()) => {
                // run_proxy only returns Ok when cancelled; if it ever returns
                // normally otherwise, stop cleanly instead of spinning.
                state.update(|s| {
                    s.proxy.running = false;
                    s.proxy.pid = None;
                });
                crate::logging::info("proxy stopped");
                break;
            }
            Err(err) => {
                let msg = format!("{err:#}");
                state.update(|s| {
                    s.proxy.running = false;
                    s.proxy.pid = None;
                    s.proxy.last_error = Some(msg.clone());
                    s.proxy.restarts += 1;
                });
                crate::logging::error(format!("proxy error: {msg}"));

                // Reset backoff after a healthy run; otherwise double it up to the cap.
                if started.elapsed() >= LONG_RUN_RESET {
                    backoff_secs = 1;
                }
                let delay_secs = backoff_secs.min(max_backoff_secs).max(1);
                crate::logging::info(format!("restarting proxy in {delay_secs}s"));
                tokio::select! {
                    _ = cancel.cancelled() => {
                        state.update(|s| {
                            s.proxy.running = false;
                            s.proxy.pid = None;
                        });
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
                }
                backoff_secs = delay_secs.saturating_mul(2).min(max_backoff_secs);
            }
        }
    }
}
