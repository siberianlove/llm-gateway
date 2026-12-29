//! Upstream backend client.
//!
//! Forwards OpenAI-shaped chat completion requests to `llama-server` nodes.
//! Per ADR-010 requests are constructed from an allowlist — client headers are
//! never blind-forwarded, and the upstream `model` field is replaced with the
//! deployment's configured `backend_model`. Per ADR-019/ADR-023 an
//! `Authorization` header value may be configured per backend and per
//! address (a per-address value overrides the backend-level one for that
//! address only); it is sent verbatim to health, slots, metrics, and chat
//! requests and is never logged.

use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::config::BackendConfig;
use crate::error::GatewayError;
use crate::types::RequestMetrics;

pub const CHAT_PATH: &str = "/v1/chat/completions";
const MAX_UPSTREAM_ERROR_SNIPPET: usize = 500;

/// Live upstream streaming response. Bytes are forwarded transparently;
/// the caller owns cancellation (dropping this handle drops the connection).
pub struct UpstreamStream {
    pub status: u16,
    stream: reqwest::Response,
}

impl UpstreamStream {
    /// Byte stream of upstream SSE frames. Errors map to
    /// `GatewayError::UpstreamUnreachable` (mid-stream failures cannot be
    /// retried — the caller must terminate the downstream stream).
    pub fn into_bytes(self) -> impl Stream<Item = Result<Bytes, GatewayError>> + Send + Unpin {
        self.stream.bytes_stream().map(|r| {
            r.map_err(|e| GatewayError::UpstreamUnreachable {
                message: format!("stream interrupted: {}", short(&e.to_string())),
            })
        })
    }
}

/// Extract usage/speed metrics from a parsed chat-completion response body
/// (non-stream) or a terminal SSE frame (stream).
///
/// Reads `usage.{prompt,completion}_tokens` and llama.cpp's
/// `timings.{prompt,predicted}_per_second` (prefill/decode tok/s). Missing
/// pieces stay `None` — the gateway never fabricates values. Streaming
/// responses only carry the terminal usage frame when the client requested
/// `stream_options.include_usage` (Hermes does).
pub fn metrics_from_response(v: &serde_json::Value) -> RequestMetrics {
    RequestMetrics {
        prompt_tokens: v
            .pointer("/usage/prompt_tokens")
            .and_then(serde_json::Value::as_u64),
        completion_tokens: v
            .pointer("/usage/completion_tokens")
            .and_then(serde_json::Value::as_u64),
        prefill_tps: v
            .pointer("/timings/prompt_per_second")
            .and_then(serde_json::Value::as_f64),
        decode_tps: v
            .pointer("/timings/predicted_per_second")
            .and_then(serde_json::Value::as_f64),
    }
}

/// Cap for the incomplete-line buffer of [`UsageProbe`]. Real usage frames
/// are far below this; the cap only guards against a pathological upstream
/// that never terminates a line.
const PROBE_LINE_CAP: usize = 64 * 1024;

/// Bounded, observational SSE scanner that captures the terminal usage
/// frame of a streaming chat completion.
///
/// Purely a side channel: bytes are forwarded unchanged downstream (the
/// passthrough invariant of ADR-007/010 is untouched), and the probe only
/// buffers the current incomplete line. Once a usage frame is captured,
/// scanning stops.
#[derive(Debug, Default)]
pub struct UsageProbe {
    /// Incomplete line tail.
    tail: Vec<u8>,
    metrics: Option<RequestMetrics>,
}

impl UsageProbe {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed one downstream chunk. Never fails, never mutates the chunk.
    pub fn feed(&mut self, chunk: &[u8]) {
        if self.metrics.is_some() {
            return; // already captured; stop scanning
        }
        self.tail.extend_from_slice(chunk);
        while let Some(nl) = self.tail.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.tail.drain(..=nl).collect();
            self.scan_line(&line);
            if self.metrics.is_some() {
                self.tail.clear();
                return;
            }
        }
        if self.tail.len() > PROBE_LINE_CAP {
            self.tail.clear(); // pathological line; skip it
        }
    }

    fn scan_line(&mut self, line: &[u8]) {
        // Cheap substring gate before any JSON parsing. SSE payloads are
        // UTF-8 JSON; invalid UTF-8 is skipped (best-effort observation).
        let Ok(text) = std::str::from_utf8(line) else {
            return;
        };
        let Some(rest) = text.strip_prefix("data: ") else {
            return;
        };
        if !rest.contains("\"usage\"") {
            return;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(rest) else {
            return;
        };
        let m = metrics_from_response(&v);
        if !m.is_empty() {
            self.metrics = Some(m);
        }
    }

    /// Captured metrics, if the stream carried a usage frame.
    pub fn metrics(&self) -> Option<RequestMetrics> {
        self.metrics
    }
}

/// Shared HTTP client for all upstream backends.
#[derive(Clone)]
pub struct BackendClient {
    http: reqwest::Client,
}

impl BackendClient {
    pub fn new(connect_timeout: Duration) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .expect("reqwest client builder must succeed");
        Self { http }
    }

    /// ADR-024: the shared client for auxiliary reads (the pre-dispatch
    /// `/slots` re-read). Connect-timeout-only configuration matches the
    /// main upstream client.
    pub fn slots_http(&self) -> &reqwest::Client {
        &self.http
    }

    /// Non-streaming chat completion. Returns the parsed upstream JSON body.
    /// ADR-023: `endpoint` selects the address (priority order) used for
    /// this request.
    pub async fn chat(
        &self,
        backend: &BackendConfig,
        endpoint: usize,
        mut body: serde_json::Value,
        cancel: &CancellationToken,
        extra_headers: Option<&HeaderMap>,
    ) -> Result<serde_json::Value, GatewayError> {
        rewrite_model(backend, &mut body);
        let url = backend.base_url_at(endpoint) + CHAT_PATH;
        let builder = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .json(&body);
        let builder = apply_extra_headers(builder, extra_headers);
        // ADR-019/ADR-023: the address's effective Authorization value.
        let builder = match auth_header_value(backend.auth_at(endpoint)) {
            Some(hv) => builder.header(AUTHORIZATION, hv),
            None => builder,
        };

        let fut = self.http.execute(
            builder
                .build()
                .map_err(|e| internal(format!("cannot build upstream request: {e}")))?,
        );
        let resp = tokio::select! {
            r = fut => r.map_err(map_reqwest_err)?,
            _ = cancel.cancelled() => return Err(GatewayError::Cancelled),
        };

        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            let snippet = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream {
                status,
                message: short(&snippet),
            });
        }
        resp.json::<serde_json::Value>()
            .await
            .map_err(|e| internal(format!("upstream returned invalid JSON: {e}")))
    }

    /// Streaming chat completion. Returns once upstream response headers are
    /// received; the body streams afterwards. ADR-023: `endpoint` selects
    /// the address (priority order) used for this request.
    pub async fn chat_stream(
        &self,
        backend: &BackendConfig,
        endpoint: usize,
        mut body: serde_json::Value,
        cancel: &CancellationToken,
        extra_headers: Option<&HeaderMap>,
    ) -> Result<UpstreamStream, GatewayError> {
        rewrite_model(backend, &mut body);
        let url = backend.base_url_at(endpoint) + CHAT_PATH;
        let builder = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "text/event-stream")
            .json(&body);
        let builder = apply_extra_headers(builder, extra_headers);
        let builder = match auth_header_value(backend.auth_at(endpoint)) {
            Some(hv) => builder.header(AUTHORIZATION, hv),
            None => builder,
        };

        let fut = self.http.execute(
            builder
                .build()
                .map_err(|e| internal(format!("cannot build upstream request: {e}")))?,
        );
        let resp = tokio::select! {
            r = fut => r.map_err(map_reqwest_err)?,
            _ = cancel.cancelled() => return Err(GatewayError::Cancelled),
        };

        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            let snippet = resp.text().await.unwrap_or_default();
            return Err(GatewayError::Upstream {
                status,
                message: short(&snippet),
            });
        }
        Ok(UpstreamStream {
            status,
            stream: resp,
        })
    }
}

/// ADR-019: parse the configured backend `Authorization` value into a header
/// value. Invalid values are rejected at config-validation time; at runtime
/// they are skipped with a warning that never includes the value itself.
pub fn auth_header_value(authorization: Option<&str>) -> Option<HeaderValue> {
    let value = authorization.map(str::trim).filter(|v| !v.is_empty())?;
    match HeaderValue::from_str(value) {
        Ok(hv) => Some(hv),
        Err(_) => {
            warn!("backend authorization value is not a valid header; skipping");
            None
        }
    }
}

/// The client-supplied `model` is a gateway profile id; upstream receives the
/// deployment's configured backend model (ADR-010).
fn rewrite_model(backend: &BackendConfig, body: &mut serde_json::Value) {
    body["model"] = serde_json::Value::String(backend.backend_model.clone());
}

/// ADR-010: only config-provided extra headers are allowed; client headers are
/// never forwarded.
fn apply_extra_headers(
    builder: reqwest::RequestBuilder,
    extra_headers: Option<&HeaderMap>,
) -> reqwest::RequestBuilder {
    let Some(headers) = extra_headers else {
        return builder;
    };
    let mut b = builder;
    for (name, value) in headers {
        if let Ok(hv) = HeaderValue::from_bytes(value.as_bytes()) {
            b = b.header(name.as_str(), hv);
        } else {
            warn!(header = %name, "skipping invalid upstream header");
        }
    }
    b
}

/// Connect-level failures are the only retryable class (ADR-009); everything
/// else maps to a distinct gateway error.
fn map_reqwest_err(e: reqwest::Error) -> GatewayError {
    if e.is_connect() {
        GatewayError::UpstreamUnreachable {
            message: short(&e.to_string()),
        }
    } else if e.is_timeout() {
        GatewayError::UpstreamUnreachable {
            message: format!("request timeout: {}", short(&e.to_string())),
        }
    } else {
        internal(format!(
            "upstream request failed: {}",
            short(&e.to_string())
        ))
    }
}

fn internal(msg: String) -> GatewayError {
    GatewayError::Internal { message: msg }
}

/// Bound error snippets so logs/dashboards cannot be flooded and prompt
/// content is not echoed back (only upstream error text, truncated).
fn short(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .filter(|c| !c.is_control() || *c == '\n')
        .take(MAX_UPSTREAM_ERROR_SNIPPET)
        .collect();
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{EndpointConfig, HealthConfig, MaxParallel};
    use crate::testutil::spawn_mock;
    use axum::Json;
    use axum::body::Body;
    use axum::response::Response;
    use axum::routing::post;
    use futures_util::stream;

    fn test_backend(port: u16) -> BackendConfig {
        BackendConfig {
            id: "t".into(),
            endpoints: vec![EndpointConfig {
                url: url::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(),
                authorization: None,
            }],
            model_family: Some("test-model".into()),
            backend_model: "test-model-upstream".into(),
            quantization: None,
            quality_rank: 0,
            max_parallel: MaxParallel::Fixed(1),
            enabled: true,
            health: HealthConfig {
                path: "/health".into(),
                probe_interval: std::time::Duration::from_secs(10),
                probe_timeout: std::time::Duration::from_secs(5),
                failure_threshold: 3,
                recovery_threshold: 1,
            },
            slots_path: None,
            metrics_path: None,
            use_slots_for_capacity: false,
            check_slots_before_dispatch: false,
            probe_slots_interval: true,
            multimodal: None,
            process: None,
        }
    }

    fn sse_response(frames: Vec<&'static str>) -> Response {
        let body = Body::from_stream(stream::iter(
            frames
                .into_iter()
                .map(|f| Ok::<_, std::io::Error>(Bytes::from(f))),
        ));
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap()
    }

    async fn echo_chat(Json(body): Json<serde_json::Value>) -> axum::Json<serde_json::Value> {
        axum::Json(serde_json::json!({
            "id": "chatcmpl-1",
            "model": body["model"].clone(),
            "object": "chat.completion",
        }))
    }

    #[tokio::test]
    async fn chat_success_returns_json_and_rewrites_model() {
        let app = axum::Router::new().route(CHAT_PATH, post(echo_chat));
        let addr = spawn_mock(app).await;
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let backend = test_backend(addr.port());

        let body = serde_json::json!({"model": "some-profile", "messages": []});
        let cancel = CancellationToken::new();
        let out = client.chat(&backend, 0, body, &cancel, None).await.unwrap();
        assert_eq!(out["id"], "chatcmpl-1");
        // model rewritten to backend_model (ADR-010)
        assert_eq!(out["model"], "test-model-upstream");
    }

    /// ADR-019: the configured Authorization value is sent verbatim upstream;
    /// the same endpoint rejects requests without it.
    #[tokio::test]
    async fn chat_sends_configured_authorization() {
        use axum::response::IntoResponse;
        async fn guarded(
            headers: axum::http::HeaderMap,
            Json(body): Json<serde_json::Value>,
        ) -> axum::response::Response {
            let ok = headers.get("authorization").and_then(|v| v.to_str().ok())
                == Some("Bearer test-token");
            if ok {
                axum::Json(serde_json::json!({
                    "id": "chatcmpl-1",
                    "model": body["model"].clone(),
                    "object": "chat.completion",
                }))
                .into_response()
            } else {
                axum::http::StatusCode::UNAUTHORIZED.into_response()
            }
        }
        let app = axum::Router::new().route(CHAT_PATH, post(guarded));
        let addr = spawn_mock(app).await;
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let mut backend = test_backend(addr.port());
        backend.endpoints[0].authorization = Some("Bearer test-token".into());

        let cancel = CancellationToken::new();
        let body = serde_json::json!({"model": "some-profile", "messages": []});
        let out = client.chat(&backend, 0, body, &cancel, None).await.unwrap();
        assert_eq!(out["id"], "chatcmpl-1");

        // Same upstream rejects when the header is absent.
        backend.endpoints[0].authorization = None;
        let body = serde_json::json!({"model": "some-profile", "messages": []});
        let err = client
            .chat(&backend, 0, body, &cancel, None)
            .await
            .unwrap_err();
        match err {
            GatewayError::Upstream { status, .. } => assert_eq!(status, 401),
            _ => panic!("expected upstream 401"),
        }
    }

    async fn upstream_error_handler() -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
        (
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"error": {"message": "bad prompt"}})),
        )
    }

    #[tokio::test]
    async fn chat_upstream_error_maps_status() {
        let app = axum::Router::new().route(CHAT_PATH, post(upstream_error_handler));
        let addr = spawn_mock(app).await;
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let backend = test_backend(addr.port());

        let cancel = CancellationToken::new();
        let err = client
            .chat(&backend, 0, serde_json::json!({}), &cancel, None)
            .await
            .unwrap_err();
        match err {
            GatewayError::Upstream { status, message } => {
                assert_eq!(status, 400);
                assert!(message.contains("bad prompt"));
            }
            other => panic!("expected Upstream, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn chat_connect_refused_is_unreachable() {
        // Bind then drop to get a guaranteed-closed port.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let backend = test_backend(port);
        let cancel = CancellationToken::new();
        let err = client
            .chat(&backend, 0, serde_json::json!({}), &cancel, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, GatewayError::UpstreamUnreachable { .. }),
            "got {err:?}"
        );
    }

    async fn slow_handler() -> axum::Json<serde_json::Value> {
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        axum::Json(serde_json::json!({}))
    }

    #[tokio::test]
    async fn chat_cancel_during_request() {
        let app = axum::Router::new().route(CHAT_PATH, post(slow_handler));
        let addr = spawn_mock(app).await;
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let backend = test_backend(addr.port());

        let cancel = CancellationToken::new();
        let c2 = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            c2.cancel();
        });
        let err = client
            .chat(&backend, 0, serde_json::json!({}), &cancel, None)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::Cancelled), "got {err:?}");
    }

    async fn sse_handler() -> Response {
        sse_response(vec![
            "data: {\"token\":1}\n\n",
            "data: {\"token\":2}\n\ndata: [DONE]\n\n",
        ])
    }

    #[tokio::test]
    async fn stream_passthrough_preserves_bytes() {
        let app = axum::Router::new().route(CHAT_PATH, post(sse_handler));
        let addr = spawn_mock(app).await;
        let client = BackendClient::new(std::time::Duration::from_secs(2));
        let backend = test_backend(addr.port());

        let cancel = CancellationToken::new();
        let mut stream = client
            .chat_stream(
                &backend,
                0,
                serde_json::json!({"stream": true}),
                &cancel,
                None,
            )
            .await
            .unwrap()
            .into_bytes();

        let mut joined: Vec<u8> = Vec::new();
        while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
            joined.extend_from_slice(&chunk.unwrap());
        }
        let text = String::from_utf8(joined).unwrap();
        assert!(text.contains("data: {\"token\":1}"));
        assert!(text.contains("data: {\"token\":2}"));
        assert!(text.contains("data: [DONE]"));
    }

    /// Metrics extraction: llama.cpp shape (usage + timings), partial shapes,
    /// and "nothing reported" -> empty.
    #[test]
    fn metrics_from_response_extracts_usage_and_timings() {
        let v = serde_json::json!({
            "usage": {"prompt_tokens": 27, "completion_tokens": 8},
            "timings": {"prompt_per_second": 10.77, "predicted_per_second": 9.13}
        });
        let m = metrics_from_response(&v);
        assert_eq!(m.prompt_tokens, Some(27));
        assert_eq!(m.completion_tokens, Some(8));
        assert_eq!(m.prefill_tps, Some(10.77));
        assert_eq!(m.decode_tps, Some(9.13));
        assert!(!m.is_empty());

        // usage only: tokens present, speeds absent.
        let m = metrics_from_response(&serde_json::json!({"usage": {"prompt_tokens": 3}}));
        assert_eq!(m.prompt_tokens, Some(3));
        assert_eq!(m.completion_tokens, None);
        assert_eq!(m.prefill_tps, None);

        // Nothing reported: empty (the caller records None).
        let m = metrics_from_response(&serde_json::json!({"choices": []}));
        assert!(m.is_empty());
    }

    /// UsageProbe: captures the terminal usage frame even when split across
    /// chunks, ignores content frames, stops after capture.
    #[test]
    fn usage_probe_captures_split_usage_frame() {
        let mut probe = UsageProbe::new();
        probe.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\"He\"}}]}\n\ndata: {\"choi");
        assert_eq!(probe.metrics(), None, "content frames carry no usage");
        // The usage frame arrives split across two chunks.
        probe.feed(b"ces\":[],\"usage\":{\"prompt_tokens\":27,\"completion_tokens\":8},\"timings\":{\"prompt_per_second\":10.77,\"predicted_per_second\":9.13}}\n\n");
        probe.feed(b"data: [DONE]\n\n");
        let m = probe.metrics().expect("usage frame captured");
        assert_eq!(m.prompt_tokens, Some(27));
        assert_eq!(m.completion_tokens, Some(8));
        assert_eq!(m.prefill_tps, Some(10.77));
        assert_eq!(m.decode_tps, Some(9.13));
    }
}
