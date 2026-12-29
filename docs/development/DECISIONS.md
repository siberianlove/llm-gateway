# Architecture decision record index

Append decisions. Never erase superseded decisions; mark them superseded and link the replacement.

## ADR-001 — Single-process, in-memory coordination

- Status: accepted (Phase 1)
- Decision: one gateway process owns runtime queue, node reservations, session affinity, activity ring buffer, and dashboard state. No Redis or database.
- Consequence: simple deployment; queued requests, affinity, and runtime counters are lost on restart. This is intentional and must be documented.

## ADR-002 — Soft session affinity

- Status: accepted (Phase 1)
- Decision: remember the last successful backend per stable chat/session ID as a preference. It is not a hard pin. If busy/unhealthy or materially inferior, another eligible backend may serve the next turn.
- Consequence: may lose KV prefix reuse on a moved turn, but avoids idling available computers. Never claim guaranteed cache residency.

## ADR-003 — Virtual model IDs are routing profiles

- Status: accepted (Phase 1)
- Decision: advertise configured profile IDs (e.g. `qwen4-35b-a3b-quality`/`-balanced`/`-throughput` plus optional unsuffixed default alias) in `/v1/models`; route to configured backend deployments.
- Consequence: clients select behavior via the normal `model` field without custom API headers.

## ADR-004 — In-memory bounded global queue

- Status: accepted (Phase 1)
- Decision: accept and queue requests while no eligible backend has capacity; reject only when validation fails, queue limits are reached, deadline expires, or gateway is shutting down.
- Consequence: long-lived client connections and timeout compatibility must be tested; no durable queue across restarts.

## ADR-005 — Concurrency model: single-owner actor scheduler

- Date: 2026-12-17
- Status: accepted
- Context: queue/reservation/session transitions must be race-free; skill forbids holding locks across upstream I/O.
- Decision: one scheduler task owns all mutable scheduling state (queue, reservations, session gate, affinity, activity ring). External code sends `SchedulerCommand`s over `tokio::sync::mpsc`; each submission carries a `oneshot::Sender` for the result/completion channel. HTTP handlers never touch scheduler state directly and never hold a lock across `.await` on network I/O.
- Alternatives considered: `Arc<Mutex<State>>` shared state (acceptable per skill but easier to get wrong across awaits); full channel-per-stage pipelines (overkill).
- Consequences: all state transitions serialized through one task → invariants 1-7 in `references/architecture.md` hold by construction; slight queueing latency at the scheduler mailbox, negligible for this scale.
- Verification: Phase 4 concurrency tests (two racing dispatchers cannot reserve one slot; exactly-once release on all terminal paths).

## ADR-006 — Session key extraction precedence

- Date: 2026-12-17
- Status: accepted
- Context: skill requires a deterministic, documented session identity source; no affinity from prompt hashes; no `user` field as identity.
- Decision: precedence (highest first): 1) `server.session_header` config value (custom header name), 2) `X-Session-ID`, 3) `X-Chat-ID`, 4) `X-Conversation-ID`, 5) `metadata.session_id` in the JSON body. First non-empty wins. Normalization: trim; max 128 chars; allowed charset `[A-Za-z0-9._:-]`, otherwise replace with a keyed FxHash-style hex digest. Raw value never logged; dashboard shows only a truncated keyed label. Requests without any key get no affinity and no serialization.
- Alternatives considered: rejecting ambiguous multi-header requests (too strict for clients we don't control); hashing the message list (explicitly forbidden by skill).
- Consequences: Hermes/OpenCode likely send none of these → most traffic runs without affinity; documented as a limitation with optional client-side header config.
- Verification: Phase 4 unit tests for precedence, normalization, length cap, no-collision for keyless requests.

## ADR-007 — Streaming queue-wait strategy: A (delay headers until assignment)

- Date: 2026-12-17
- Status: accepted
- Context: skill offers strategy A (hold headers until backend assigned) vs B (SSE comment heartbeats while queued).
- Decision: strategy A for MVP. While a stream request waits, the client connection is kept open without response headers until a backend is assigned; then upstream stream bytes flow through. No queue-progress pseudo-events, no comment heartbeats in MVP.
- Alternatives considered: strategy B (needs client/proxy tolerance testing against Hermes/OpenCode; defer).
- Consequences: idle intermediaries with short timeouts could drop long queue waits; mitigated by `queue_wait_timeout` (300s default) and documented. Revisit if real clients show problems.
- Verification: Phase 6 integration tests (queued stream delivers after node frees; cancel while queued removes request).

## ADR-008 — Queue limits and defaults

- Date: 2026-12-17
- Status: accepted
- Decision: bounded global FIFO with aging. Defaults (all configurable): `max_queued=64`, `queue_wait_timeout=300s`, `total_request_timeout=1800s`, `max_per_session_pending=8`, request body limit 32 MiB. Queue full → HTTP 429 with OpenAI error body and `Retry-After: 5`. Aging: effective priority improves with wait time so low-priority requests cannot starve; per-profile priority is a bounded tie-breaker only.
- Alternatives considered: unbounded queue (rejected: memory risk, skill requires bounds); priority-only without aging (starvation risk).
- Consequences: clients may see 429 under saturation — correct, documented, OpenAI-shaped.
- Verification: Phase 4 tests (bounded, 429 shape, aging starvation, per-session pending cap).

## ADR-009 — Upstream retry policy

- Date: 2026-12-17
- Status: accepted
- Decision: retry at most once, only if ALL hold: no response bytes committed downstream; failure is connect-level (connect refused, DNS failure, connect timeout); retry count < 1; old reservation released before acquiring a new one on a different eligible backend. Never retry on upstream HTTP status errors or after any stream byte was forwarded.
- Alternatives considered: retrying 5xx (rejected: llama-server may have started generation; duplicate-execution risk); unbounded retry (rejected).
- Consequences: single attempt is the common path; transient node restarts covered for the connect window only.
- Verification: Phase 6 tests (retry before commit; no retry after first downstream byte; reservation released on retry path).

## ADR-010 — Upstream request construction

- Date: 2026-12-17
- Status: accepted
- Decision: build upstream requests from an allowlist, never blind-forward client headers. Forward: `Accept: text/event-stream` when streaming. Optional `upstream.extra_headers` from config (never from client). The `model` field sent upstream is replaced with the deployment's configured `backend_model` (llama-server commonly ignores it, but we control what is sent). Client body JSON is passed through except `model` is rewritten; unknown client fields are preserved (not dropped) per skill. No cookies, no `Authorization` from client unless `upstream.forward_authorization: true` (default false).
- Consequences: clients cannot inject arbitrary upstream headers; safe default for private LAN.
- Verification: Phase 6 tests (allowlist behavior, model rewrite, unknown-field passthrough).

## ADR-011 — Admin API access policy

- Date: 2026-12-17
- Status: accepted
- Decision: server binds `127.0.0.1` by default (`server.bind`). `/admin/*`, `/ui`, `/metrics` are protected by an optional bearer `admin.token` (config). If `server.bind` is a non-loopback address, startup fails unless either a token is set or `server.insecure_admin_exposure: true` is explicitly configured. Dashboard/API never expose prompt bodies, raw session IDs, node credentials, or auth headers.
- Consequences: safe out-of-the-box on a laptop; LAN deployment requires one deliberate flag.
- Verification: Phase 9 tests (non-loopback without token fails fast; token mismatch → 401; snapshot redaction).

## ADR-012 — Metrics export

- Date: 2026-12-17
- Status: accepted
- Decision: hand-rolled Prometheus text-format exporter at `/metrics` (counters: requests_total by profile/state, queue gauge, node up gauge, active reservations gauge; no heavy metrics ecosystem dependency).
- Consequences: minimal deps per skill guidance; format stable and simple.
- Verification: Phase 7 tests (output shape, bounded values).

## ADR-013 — YAML parsing

- Date: 2026-12-17
- Status: accepted
- Decision: use `serde_yaml_ng` 0.10.0. `serde_yaml` 0.9.34 is deprecated upstream; skill forbids relying on abandoned crates.
- Consequences: maintained parser; API compatible with serde_yaml usage patterns.
- Verification: Phase 2 config tests.

## ADR-014 — Dashboard delivery

- Date: 2026-12-17
- Status: accepted
- Decision: single self-contained `ui/index.html` embedded via `include_str!`, served at `/` and `/ui`; plain HTML/CSS/JS, no Node toolchain; updates by polling `GET /admin/api/state` every 2s with cancellation on page unload. SSE event stream deferred (documented polling fallback satisfies the skill requirement).
- Alternatives considered: SSE push (added complexity; polling at this scale is fine); rust-embed (unneeded for one file).
- Consequences: no external runtime dependency; ≤2s state staleness acceptable for ops dashboard.
- Verification: Phase 8 (counts match API; zero-data/stale rendering).

## Decision template

## ADR-NNN — Title
- Date:
- Status: proposed | accepted | superseded | rejected
- Context:
- Decision:
- Alternatives considered:
- Consequences:
- Verification:

## ADR-015: Profile selection semantics per strategy (Phase 5)

- **Context:** Phase 4 shipped a single basic selector (affinity > rank > utilization). The skill requires explicit, documented, deterministic semantics for `quality`, `balanced`, and `throughput`, tested with synthetic node states.
- **Decision:**
  - `quality`: rank order is authoritative. A best-rank-tier backend with a free slot is selected (affinity tie-breaks within the tier only). If the whole best tier is busy, the request waits up to `profile.wait_for_better_model_ms` (`WaitBetterModel`), then falls back to the best-ranked backend with a free slot. Never waits forever.
  - `balanced`: composite score, weights `W_QUALITY=2.0, W_CAPACITY=2.0, W_LATENCY=1.0, W_AFFINITY=1.0`, quality normalised over the profile's target rank range, latency from probe samples (missing samples score best, never penalised). Only backends with a free slot compete. Tie-break: id.
  - `throughput`: most free capacity above the quality floor; tie-break affinity → rank → id.
  - Affinity is a hint everywhere: tie-break (quality/throughput) or bounded score bonus (balanced). It never selects a busy/unhealthy node and never outweighs a materially better alternative.
- **Consequences:** Phase-4 behavior "affinity beats rank" is superseded: under quality, a free better-ranked backend now wins over the affinity hint (documented; test rewritten). Decision reason/score are logged per dispatch for diagnostics (`PolicyReason`).
- **Verification:** 18 policy unit tests (synthetic states, injected `Instant`s) + scheduler integration tests; see TEST_MATRIX routing rows.

## ADR-016: Guard-based request lifecycle at the HTTP boundary (Phase 6)

- **Context:** The API layer must guarantee the scheduler invariants (exactly-once reservation release; no leaked queued entries) across every exit path, including client disconnects. axum/hyper cancel the handler future when the client goes away, so cleanup code after an `.await` may never run.
- **Decision:** Two Drop guards own the lifecycle side-effects:
  - `RequestGuard` (handler scope): phase `Queued` → drop calls `scheduler.cancel(id)` (removes from queue); phase `Assigned` → drop calls `scheduler.complete(id, Cancelled)` (releases the reservation) and cancels the request token; phase `Done` → no-op (caller already reported).
  - `StreamGuard` (response body scope): clean stream end → `complete(Ok)`; mid-stream upstream error → `complete(Err)` + terminated downstream stream (never retried after commit); drop before end (client disconnect) → `complete(Cancelled)` + upstream connection dropped.
  Duplicates are harmless: the actor's `handle_complete` is idempotent for unknown ids (Phase 4 invariant test).
- **Consequences:** No explicit cleanup branches in the handler; retry path swaps the guard's id (`set_queued`) so disconnects during a retry remain covered. Retried requests re-enter the global queue (fairness preserved) with the failed backend in `QueuedRequest::avoid` (ADR-009 "different backend").
- **Verification:** `stream_client_disconnect_cancels_upstream` integration test; release-binary smoke observed `queued request cancelled` on client disconnect.

## ADR-017: Admin token resolution and loopback default (Phase 7)

- **Context:** ADR-011 requires bearer auth on `/admin/*`, `/ui`, `/metrics`. Tokens should not live in YAML (plaintext on disk), but the private-env default (`bind: 127.0.0.1`) must stay zero-config usable.
- **Decision:**
  - Token sources, in precedence order: `admin.token` (YAML) → environment variable named by `admin.token_env` (example sets `LLM_GATEWAY_ADMIN_TOKEN`). Resolution is a pure function (`resolve_admin_token`) with a unit test; empty/whitespace values are ignored.
  - No token configured → admin/metrics accessible only when `server.bind` is loopback; non-loopback binds without a token are rejected at config validation unless `insecure_admin_exposure: true`.
  - Comparison is constant-time over the token bytes (length is not treated as secret); `Bearer` scheme matching is case-insensitive per RFC 7235.
- **Consequences:** Zero-config loopback deployments work out of the box; token-based deployments keep secrets in the environment. The config dump endpoint never renders the token regardless of source.
- **Verification:** `resolve_admin_token_precedence`, `admin_requires_bearer_when_token_set`, `admin_loopback_without_token_is_allowed`, `admin_config_dump_never_renders_token`; live smoke with env token (401/401/200 matrix, no token occurrence in dumps).

## ADR-018: Request limits, CORS posture, and redaction audit (Phase 9)

- **Context:** Phase 9 hardening must confirm the gateway resists abusive input, exposes no cross-origin surface it doesn't need, and never leaks secrets/prompts into logs. Two config knobs existed but were inert: `server.request_body_limit_bytes` was parsed but never enforced, and there was no explicit CORS decision.
- **Decision:**
  - **Body limit enforced.** `server.request_body_limit_bytes` (default 32 MiB) is applied via `tower_http::limit::DefaultBodyLimit` on the `/v1/chat/completions` subtree. Oversized bodies are rejected with HTTP 413 before JSON parsing; a small middleware rewrites the bare 413 into the OpenAI error envelope (`code: request_too_large`, `type: invalid_request_error`) so clients see a consistent shape. `PayloadTooLarge` is deliberately **not** retryable (a client that shrinks the body must resend explicitly).
  - **CORS: none by default.** The gateway is a same-origin surface: the `/ui` dashboard and the OpenAI API are served from one bind, and intended clients (Hermes, OpenCode, curl) are server-side and do not need CORS. Adding permissive CORS headers would broaden the attack surface of the admin/metrics endpoints for no benefit. Operators who need a cross-origin front door should terminate TLS/CORS at a reverse proxy they control, not in the gateway.
  - **Rate protection reviewed.** Bounded queue (`max_queued`, 429 + `Retry-After` when full), per-session pending cap (`max_per_session_pending`, 429), body limit (413), queue-wait and total-request timeouts (independent expiries), and connect-level single retry together cover the abuse cases in scope. No per-IP rate limiter is added in-process (out of scope for a single-host gateway; belongs at the proxy).
  - **Redaction audit clean.** No log statement records prompt/message bodies; admin tokens are never logged (only the boolean "unauthorized admin/metrics request"); session identifiers are logged only as `affinity::redacted_label` (first 10 chars of a keyed digest), never raw. The activity ring buffer (`ActivityEntry`) and `/admin/status`/`/admin/config` payloads carry metadata only — no request content, no secrets.
- **Consequences:** Abusive oversized requests are rejected cheaply and consistently; the deployment has exactly one same-origin surface; logs and admin payloads are safe to expose to operators. The trade-off is that browser clients on a different origin cannot call the API directly (by design).
- **Verification:** `chat_oversized_body_returns_413_with_envelope` (413 + envelope), `queue_wait_timeout_is_independent_of_total_deadline` (timeout matrix); redaction confirmed by code audit of every `info!/warn!/error!/debug!` site and the `ActivityEntry`/config-dump shapes.

## ADR-019: Per-backend upstream Authorization (Phase 10)

- **Context:** The Phase 10 real-node smoke target turned out to be an auth-protected endpoint (reverse proxy in front of an inference service; HTTP 401 without credentials). The gateway had no way to authenticate to backends: `RawBackend`/`BackendConfig` carried no auth field, health probes sent no `Authorization` header, and `chat`/`chat_stream` always passed `extra_headers = None`. A protected backend would be permanently marked unavailable and every chat against it would fail.
- **Decision:**
  - Per-backend `authorization` (verbatim header value, e.g. `Bearer <token>`) plus `authorization_env` (name of an environment variable holding the value). Resolution reuses the admin-token precedence: YAML literal wins, env var is the fallback; values are trimmed and empty ones ignored. Resolution is the pure function `resolve_secret` (generalised from `resolve_admin_token`), unit-tested.
  - The resolved value is attached to **all** upstream requests for that backend: health probe, `/slots`, `/metrics` observation, and chat (stream + non-stream). Client headers are still never forwarded (ADR-010 allowlist); this header is gateway→backend only.
  - Header-value sanity is checked at config-validation time (ASCII control characters rejected — header-injection defence); a value that is invalid at runtime is skipped with a warning that never includes the value itself.
  - Secret discipline follows the admin token (ADR-017/018): the value is never logged and never rendered by `/admin/config` — the dump exposes only a boolean `authorization_configured` per backend.
- **Consequences:** Auth-protected backends (reverse proxies with auth, API-key-gated inference endpoints) become usable gateway nodes. The literal `authorization` in YAML is supported for convenience but documented as discouraged; `authorization_env` keeps secrets off disk.
- **Verification:** `resolve_secret_precedence`, `backend_authorization_literal_accepted`, `backend_authorization_control_chars_rejected` (config), `chat_sends_configured_authorization` (backend client: 200 with header, 401 without), `probe_sends_configured_authorization` (monitor), `chat_forwards_backend_authorization` (end-to-end through the real gateway HTTP surface), `admin_config_dump_never_renders_backend_authorization` (no-leak).

## ADR-020: `/slots` capacity ceiling for chained gateways (post-v0.1.0)

- **Context:** When a gateway is a backend of another gateway (A → B), A's capacity model is its own in-flight reservations; B's real state (its queue, work from other clients, saturation) is invisible to A, so A over-commits and requests silently pile into B's hidden queue (demonstrated on the A→B loopback stand: with B at active=1/queue=2, A still reported gwB idle and dispatched into B's queue). Operators asked whether A can see B's state using only llama.cpp-compatible endpoints.
- **Decision:**
  - Each gateway serves `GET /slots` in llama.cpp shape (JSON array, one object per slot, `is_processing` boolean), inside the `require_admin` auth subtree (ADR-011/017): one slot per `max_parallel` of each backend, in configuration order, `is_processing: true` while covered by an in-flight reservation. It is a corroborating snapshot, never a source of truth, and may lag reality by one probe interval.
  - New per-backend opt-in flag `use_slots_for_capacity` (default `false`). When on, the backend's `/slots` observation acts as a **ceiling**: `free = min(max_parallel − reservations, total_slots − busy_slots)`. It can only *reduce* dispatchable capacity, never increase it; reservations remain the source of truth for exactly-once accounting.
  - Missing/404/unreachable/malformed/non-array `/slots` falls back to the reservation-only quota and never affects node health ("missing never penalises"). Two independent switches: `slots_path` decides whether `/slots` is polled; the flag decides whether the observation may cap capacity. The flag adds no traffic.
  - Parsing is the pure function `parse_slot_counts` (llama.cpp array of objects; `is_processing: true` counts as busy; missing/non-boolean counts as free); the full body is parsed before the 2 KiB display truncation.
- **Consequences:** Chained topologies can cap A's dispatch at B's real free-slot count, closing the demonstrated blindness. `/slots` stays display-only by default, so existing deployments are unchanged. The ceiling is a snapshot (eventually consistent): work placed on B outside the chain is absorbed only within one probe interval, and full atomicity would require a try-reserve endpoint at B (out of scope).
- **Verification:** `use_slots_for_capacity_defaults_off_and_opt_in_parses` (config), `parse_slot_counts_tolerant` + extended `slots_and_metrics_captured_when_present` (parser), `slots_ceiling_can_reduce_capacity`, `slots_ceiling_never_increases_capacity`, `slots_observation_ignored_when_flag_off`, `slots_ceiling_falls_back_without_observation` (policy), `slots_endpoint_reports_llama_cpp_shape`, `slots_endpoint_shows_reservations_as_busy` (endpoint), `/slots` assertions added to `admin_requires_bearer_when_token_set` (auth).

## ADR-021: Multimodal capability declaration and routing (post-v0.2.0)

- **Context:** Fleet nodes differ in vision capability (some `llama-server` instances run with `--mmproj`, some without). No standard llama.cpp endpoint exposes multimodality — `/props` returns only `default_generation_settings` (e.g. `n_ctx`), `/v1/models` and `/slots` say nothing about it — so capability cannot be discovered; per the skill's "never infer characteristics silently" rule (requirement 3, applied to modality), it must be operator-declared. The restriction must be one-directional and opt-out: user caveat — "если этот флаг у какой-то модели не указан, то не ограничивать отправку на нее".
- **Decision:**
  - Per-backend optional `multimodal: Option<bool>` in `RawBackend`/`BackendConfig`. Semantics: `None` (unset) and `Some(true)` = **no restriction** (image requests may route here); `Some(false)` = text-only, image requests never route here. No validation rule is added — an unset field is simply capable.
  - Request scan: `requires_vision(&Value)` in `api/chat.rs` is a pure structural pass over the already-parsed body — a message `content` array containing a part whose `type` is present and not `"text"` (e.g. `image_url`), or carrying an `image_url` field, marks the request. Images are **never downloaded or validated** — the gateway proxies bytes and never fetches URLs (no SSRF surface). String content is pure text.
  - Policy: `PolicyInput.requires_vision` + one extra filter in `eligible()` — `requires_vision && multimodal == Some(false)` makes a backend ineligible. All three strategies and affinity get the filter for free; the restriction is one-directional (text requests still go to `multimodal: false` backends — a VL model handles text, and its place among text backends is decided by `quality_rank`).
  - No-capable-backend case: rejected at submit with HTTP 400 (`invalid_request_error`, `code: vision_not_supported`) — modality never changes while queued, so the request must not sit in the queue (precedent: queue-full 429, bounded deterministic rejection beats silent delay). The check is `profile_has_vision_backend` over enabled targets.
- **Consequences:** Mixed vision/text fleets route correctly without client changes; existing configs are untouched (unset = unrestricted). Operators must declare `multimodal: false` on text-only nodes to benefit; the gateway never guesses. A profile whose targets are all text-only rejects image requests immediately instead of failing at the upstream.
- **Verification:** `multimodal_defaults_unset_and_explicit_values_parse` (config), `requires_vision_scan_detects_image_parts` (scan), `vision_request_skips_text_only_backend`, `unspecified_multimodal_is_not_restricted`, `explicit_true_multimodal_backend_receives_vision_requests`, `text_requests_reach_text_only_backend`, `vision_request_without_capable_backend_is_not_dispatchable`, `vision_request_spills_off_text_only_affinity_node` (policy), `vision_request_without_capable_backend_returns_400`, `vision_request_reaches_unrestricted_backend` (endpoint), `statuses_and_retry_after` extended with the 400 mapping.

## ADR-022: Empty `/slots` arrays mean "no observation", not zero capacity (post-v0.3.0)

- **Context:** ADR-020's `use_slots_for_capacity` ceiling parses a backend's `/slots` into `(total, busy)` and clamps dispatch to `min(quota, total − busy)`. A valid but **empty** array parsed as `total = 0, busy = 0` — zero capacity. Strata (an OpenAI-compatible local inference server with a llama.cpp-shaped API) returns `[]` from `/slots` while its HTTP server is up but its engine is not loaded (lazy mode: the first generation request or `POST /v1/load` loads the engine). With the flag on, the gateway would never dispatch to such a backend, so no request would ever reach Strata, the engine would never load, and `/slots` would stay empty forever — a capacity deadlock created purely by the ceiling. Any server that reports no slots until its engine is ready has the same shape.
- **Decision:**
  - `parse_slot_counts` treats an empty JSON array as **no observation** (`None`), identical to a missing/malformed body: capacity falls back to the reservation-only quota (`max_parallel − reservations`), health is untouched, and the raw `[]` text is still stored for display.
  - Everything else is unchanged: a non-empty array still clamps (`busy` = count of `is_processing: true`), reservations remain the source of truth, and the ceiling can still only reduce capacity, never increase it (the fallback *is* the quota).
- **Consequences:** Lazy backends work with `use_slots_for_capacity: true` — the first request dispatches, the engine loads on demand, and later observations clamp at real slot counts. The ADR-020 invariant is preserved. A chained gateway whose `/slots` is empty (only possible with zero configured backends — a degenerate config) no longer deadlocks its upstream; the downstream's own bounded queue still refuses over-commitment safely. Cost: one probe interval of un-clamped capacity for a backend that transiently reports `[]` (engine restarting) — the same risk class as a missing observation, still bounded by `max_parallel` and reservations.
- **Verification:** `parse_slot_counts_tolerant` (`[]` → `None`), `empty_slots_array_falls_back_to_quota` (flag on + empty observation → `Selected`, quota intact); full suite 132 passed.

## ADR-023: Multiple addresses per backend with strict priority and failover (post-v0.3.1)

- **Context:** One model/backend can be reachable over more than one network path — e.g. the same `llama-server` node on the LAN and through an internet tunnel. The operator wants the gateway to always prefer the higher-priority path while it is up and fail over to the next path when it is down, without duplicating the backend in config (duplication would double `/slots` accounting, split affinity, and show two dashboard entries for one engine).
- **Decision:**
  - `RawBackend`/`BackendConfig` accept an ordered `endpoints` list: plain URL strings or detailed mappings (`url`, optional `authorization`, optional `authorization_env`). Index 0 = highest priority. The legacy single `endpoint` key stays valid and is equivalent to a one-entry list; `endpoint` + `endpoints` together is a validation error; a backend must have at least one address.
  - Per-address auth (variant C): a per-address `authorization`/`authorization_env` overrides the backend-level value for that address only; addresses without an override inherit the backend-level `authorization` (ADR-019). The effective value is stored on `EndpointConfig` and sent verbatim to that address; never logged, never rendered (`/admin/config` exposes only a boolean presence flag).
  - The monitor probes **every** address of a backend each cycle, in priority order; health is tracked per address (`NodeState.endpoints: Vec<EndpointState>`). Aggregate health is derived: a backend is `Healthy` while at least one address is healthy, `Unavailable` only when every address is down. `active_endpoint` = the first healthy address in priority order — strict priority, no stickiness. `/slots` and `/metrics` observations come from the active address; the ADR-020/022 ceiling invariants are unchanged.
  - Dispatch starts from the monitor's active address (`NodeStates::active_endpoint`, index 0 while unknown). On a connection-level failure before any byte is committed to the client (ADR-009), the gateway fails over to the next address of the same backend — preferring addresses the monitor knows healthy, skipping addresses it knows down — within the same single retry; only when no address remains does the retry move to a different backend (existing `avoid` semantics). After commit, existing safe-fail applies (no retry).
  - The active address is exposed to the UI/admin status (`BackendInfo.active_base_url`, filled by the scheduler snapshot from monitor state) and never to Prometheus labels. Affinity stays at the backend-id level: addresses are paths to the same logical backend.
- **Consequences:** LAN+internet exposure of one engine becomes a config concern, not two backends. Failover adds at most one extra connection attempt before commit. A backend with every address down is still one `Unavailable` node — policy, queue, and dashboard semantics are unchanged. Operators see per-path health and which path is in use. Per-address health settings are deliberately not offered (one probe cycle for the whole address set).
- **Verification:** config::tests::endpoints_list_parses_with_priority_order, endpoint_auth_inherits_backend_authorization, endpoint_and_endpoints_together_rejected, missing_all_endpoints_rejected, invalid_url_in_endpoints_rejected, endpoint_authorization_control_chars_rejected; monitor::tests::per_address_health_and_active_endpoint; scheduler::tests::snapshot_reports_active_base_url; api::chat::tests::chat_fails_over_to_next_endpoint_on_connect_failure, chat_dispatches_to_monitor_active_endpoint; full suite 143 passed.

## ADR-024: Pre-dispatch occupancy check closes the probe staleness window (post-v0.3.1)

- **Context:** With `use_slots_for_capacity` (ADR-020), `/slots` observations are refreshed every `probe_interval_secs` (default 10). A request dispatched within that window can land on a backend that became busy right after the last probe — llama.cpp then queues it internally (degradation, not a correctness bug), but the operator sees a busy node "chosen". The alternative of shortening `probe_interval_secs` trades probe traffic for a smaller window without closing it.
- **Decision:**
  - `RawBackend`/`BackendConfig` accept an opt-in per-backend `check_slots_before_dispatch: bool` (default `false`, like every ADR-020 opt-in; per-backend scope follows the ADR-021 precedent). Validation requires both `slots_path` and `use_slots_for_capacity` — the check and the capacity ceiling read the same observations, and the anti-ping-pong feedback only works when the policy consumes them.
  - The check runs **JIT, in the request's own async context** (`api/chat.rs`, after the backend is assigned and the reservation held, immediately before the upstream call — including after an ADR-009 retry, so a re-assigned backend is re-checked): a fresh `GET base + slots_path` through the shared client (`BackendClient::slots_http`), parsed by the same tolerant `parse_slot_counts`. Not in the scheduler actor — a single-owner actor doing HTTP would block the whole gateway.
  - **Reservation-aware formula:** the request being checked holds a reservation but has not reached the backend yet, so the gateway's own in-flight work accounts for `active - 1` busy slots; defer when the observed `busy >= active.max(1)` (the remainder is external load). At `max_parallel: 1` this is exactly "any other processing → do not dispatch".
  - **Busy → `SchedulerCommand::Yield { id }`:** releases the reservation exactly once (same contract as `Complete`) with **no activity entry and no terminal state** — the request did not fail, it goes back to the queue — then the caller resubmits avoiding that backend (`avoid` semantics, existing single-retry/queue machinery; `queue_wait_timeout` still bounds waiting, so starvation-free). The guard switches to the new request id via the existing `set_queued` path.
  - **Anti ping-pong:** the fresh observation is fed back into `NodeStates::update_slots` before the yield, so the ADR-020 policy sees the backend occupied and does not re-select it before the next periodic probe — at most one JIT read per backend per deferral, no yield/resubmit hot loop when all backends are busy (the request settles in the queue like any all-busy request).
  - **Fail-open everywhere:** timeout (fixed 2s `JIT_SLOTS_CHECK_TIMEOUT`), non-2xx, malformed body, `[]` (ADR-022: no observation), or missing `slots_path` → dispatch as usual. Missing data never penalises (ADR-019/022 invariants).
  - Residual limitations (documented, not solved): a microsecond-scale TOCTOU remains between the check and the request reaching llama.cpp; **slot-release detection** still lags by up to `probe_interval_secs` (a backend that frees up is discovered by the next periodic probe, not by the check).
- **Consequences:** The staleness window shrinks from `probe_interval_secs` to ~one LAN round-trip for dispatch decisions; cost is one extra `/slots` GET per dispatched request per checked backend. The scheduler actor stays HTTP-free. Activity/metrics semantics are unchanged (yields are invisible — they are not completions). Zero-code operators can approximate this with a shorter `probe_interval_secs`; the flag exists for those who need the tight window without the probe traffic.
- **Verification:** config::tests::check_slots_before_dispatch_defaults_off_and_validates_deps; monitor::tests::fetch_slot_counts_fresh_read_and_fail_open, update_slots_feeds_observation; scheduler::tests::yield_releases_without_activity; api::chat::tests::jit_check_defers_busy_backend_to_alternate, jit_check_fail_open_when_slots_missing, jit_check_proceeds_when_slot_free, jit_check_all_busy_settles_in_queue; full suite 151 passed.

## ADR-025: `max_parallel: auto` - capacity from the backend's own `/slots` (post-v0.3.3)

- **Context:** `max_parallel` is the operator-declared capacity ceiling - the quota base in the assignment policy (`free_slots`). Operators must know or guess each backend's real parallelism, and for heterogeneous fleets and chained gateways that number is routinely wrong: too low wastes capacity, too high over-commits. The backend's `/slots` already reports the real slot count (`total` = array length = `n_parallel` for llama-server; a chained gateway reports the aggregate of its own backends' capacities, because a gateway's `/slots` emits one slot per `max_parallel` per backend - the same view this gateway exposes). Unlike `busy`, `total` is a stable configuration value, not a lagging snapshot. The refresh side is already in place: both the periodic probe (ADR-022) and the pre-dispatch check (ADR-024) feed `NodeStates::update_slots`, so "the last observation" is always available with no new plumbing.
- **Decision:**
  - `max_parallel` accepts `auto` in addition to a positive integer - represented as an enum (`Fixed(u32)` / `Auto`) so both `max_parallel: 3` and `max_parallel: auto` parse. `auto` is an explicit opt-in; capacity is never silently inferred (ADR-021 precedent: capability/capacity is operator-declared and made visible).
  - When `auto`, the capacity base resolves to the backend's last observed `/slots` `total` (array length), read from `NodeStates` on every policy evaluation. Both the periodic probe and the pre-dispatch check refresh that observation, so it is "the last value from every `/slots` read" - scheduled and JIT alike.
  - Fallback: when no observation is available (never probed, `[]` per ADR-022, malformed, or a TTL backend whose model is not loaded yet), capacity = 1. This is the no-data default, **not** a penalty to a configured capacity - `auto` has none, so ADR-022's "missing never penalises" is preserved in spirit: a previously learned `total` survives a transient `[]` (empty = no observation, keep previous); it is only 1 when there was never a value.
  - **Stacks with ADR-020, does not replace it.** `use_slots_for_capacity` stays an independent opt-in busy-ceiling (`total - busy`). `auto` sets the base; the ceiling can still reduce dispatchable capacity. With both on, `free = min(total - reservations, total - busy)` - the base answers "how big is this backend", the ceiling answers "is it actually free right now". The two flags are orthogonal; `auto` alone (ceiling off) does not see external busy work, so enabling `use_slots_for_capacity` alongside `auto` is the recommended, safer pairing.
  - Validation: `auto` bypasses the `max_parallel >= 1` check (it is not a number); a fixed value must still be >= 1. `auto` requires `slots_path` (the default `/slots` satisfies it) - without a slot endpoint the capacity would be permanently the fallback of 1.
  - Visibility: the dashboard and `/admin/config`/status mark an `auto` backend and show the capacity value currently in effect, so the resolved number is never a silent inference (ADR-021 precedent).
- **Consequences:** Capacity matches the backend's real slot count without the operator hard-coding it; heterogeneous fleets and chained gateways are configured once. No new refresh machinery is needed. This refashions ADR-020: for `auto` backends `/slots.total` becomes the capacity source (previously `/slots` could only reduce a configured ceiling) - the ADR-020 "reservations are the source of truth" invariant now governs fixed-`max_parallel` backends, while `auto` delegates the base to `/slots.total`. TTL backends (llama-swap): the first request before the model loads has no observation -> capacity 1 -> it dispatches and triggers the load, after which `total` is learned; a reload of the same model keeps its learned capacity, a reload with a different slot count is briefly stale until the next observation. `llm_gateway_backend_capacity` must export the resolved capacity (the learned `total`), not the literal `auto`.
- **Verification:** config::tests::max_parallel_auto_parses, max_parallel_auto_without_slots_path_rejected; policy::tests::auto_resolves_to_observed_total, auto_falls_back_to_one_without_observation, auto_stacks_with_use_slots_for_capacity_ceiling; monitor::tests::observed_total_survives_empty_observation (a learned `total` survives `[]`); scheduler::tests::snapshot_resolves_auto_capacity (resolved capacity + `max_parallel_auto` flag exported; the metrics endpoint reads the same resolved `BackendInfo.max_parallel`); api::ui::tests::dashboard_served_at_ui_and_root asserts the `auto` marker is rendered; full suite 168 passed.


---

## ADR-026: Self-update via GitHub Releases with a child-process handoff (post-v0.3.4)

- **Context:** Operators run the gateway from release binaries, so updating means replacing a binary the running process is made of. A running executable cannot be renamed or replaced while the process is alive (Windows locks the image file; on any OS an in-place swap risks a half-written binary if the process dies mid-write), and a fully automatic update is the wrong risk profile for a gateway sitting in front of inference - a bad release should never take the service down without an operator seeing it first.
- **Decision:**
  1. Checks are one cheap HTTPS GET to the GitHub Releases API (`releases/latest`), comparing the latest tag with `CARGO_PKG_VERSION`: opt-out via `updates.enabled: false`, `repo` defaults to `siberianlove/llm-gateway` (validated as `owner/name`), `check_interval_secs` defaults to 21600 (6h) with a 60s floor. An optional `GITHUB_TOKEN` env var raises the API rate limit; without it the check still works.
  2. Downloads are an explicit dashboard action only - never automatic. The release asset (`.tar.gz` on unix, `.zip` on Windows; names pinned to `.github/workflows/release.yml` by a test) is streamed into a sanitized staging directory under the system temp dir, its SHA256 verified against the release's `SHA256SUMS.txt`, and only then is the binary extracted. Progress (received/total bytes) is exported for the dashboard.
  3. Install is a child-process handoff, because the running gateway must never touch its own binary: the staged (new) binary is spawned with the hidden `--update-apply` flag plus the gateway's original arguments, holding the write end of its stdin pipe open. The install action cancels the gateway's shutdown token, `axum` drains in-flight requests, the process exits, the child sees EOF on stdin, copies itself over the old executable through a sibling temp file + rename (atomic on every OS), restarts it with the original arguments, and cleans up staging. If the child dies before the swap, the old binary is untouched.
  4. The state machine lives in `src/update.rs` (`UpdateManager`): phases `disabled` / `idle` / `checking` / `up_to_date` / `available` / `downloading` / `ready` / `installing`, in-memory, surfaced through `/admin/status` as an `update` block (failures ride along as `last_error`) the dashboard polls like everything else. `main.rs` handles `--update-apply` before any config is loaded - the applier never parses the operator's config.
  5. HTTP surface: `POST /admin/update/check|download|install` inside the admin auth subtree - the only mutation endpoints there (an explicit carve-out from the read-only invariant 9, documented here). `/admin/status` carries the update snapshot; the dashboard shows it as a compact pill in the header next to the version/uptime line (blue = update available, yellow = ready to install, red = failed, muted = checking/downloading), which opens a small menu with the release notes and per-phase action buttons.
  6. Config surface: `updates: { enabled, repo, check_interval_secs }` in `GatewayConfig` (`deny_unknown_fields`, RawUpdates -> UpdatesConfig per project convention); `examples/gateway.yaml` ships it disabled.
- **Consequences:** Windows fleets can self-update through the same protocol as unix (the handoff is uniform and safe everywhere, not just where rename is permitted). The admin subtree is no longer purely read-only - the carve-out is this ADR. A restart mid-download returns to `idle` (staging remnants are overwritten by the next download). Release workflow obligations grow: every release must ship `SHA256SUMS.txt` and keep asset names matching `asset_name_for`, or checks/downloads fail loudly rather than silently.
- **Verification:** config::tests::updates_section_defaults_when_absent + minimal_valid_config extended for the new section; update::tests::disabled_manager_rejects_everything, idle_manager_has_nothing_to_download_or_install, periodic_checker_is_noop_when_disabled, asset_names_match_release_workflow (pins names to release.yml), staging_dir_is_sanitized (no path traversal, dot runs collapsed), truncate_notes_respects_char_boundaries; api::update::tests::update_state_is_exposed_and_actions_are_guarded (`/admin/status` carries the update block with `current_version` == `CARGO_PKG_VERSION`; no bearer -> 401; authenticated but disabled -> 502, never the network); full suite 181 passed, `cargo clippy --all-targets` clean, `cargo fmt` clean.


---

## ADR-027: Minimal multi-arch container images on GHCR (post-v0.3.5)

- **Context:** Run the gateway through Docker, without installing a binary. Packaging must not break the ADR-001 shape (one binary, one config file, one process, no external services) - the image may add nothing beyond the gateway itself. CI already builds native Linux binaries for x86_64/aarch64 (release.yml matrix), and outbound TLS (backend endpoints, GitHub release checks) uses rustls + `rustls-native-certs`: no OpenSSL, only a CA bundle.
- **Decision:**
  1. `Dockerfile` is two-stage: `rust:1-alpine` (musl) builds a fully static release binary - a stub-crate warm-up pass compiles the dependency tree once so source-only changes do not recompile deps (sources are `touch`ed after `COPY`: BuildKit copies older mtimes, and cargo's mtime fingerprinting would otherwise skip the rebuild and ship the stub binary - caught during verification). The runtime stage is `scratch` + static binary + CA bundle (`/etc/ssl/certs/ca-certificates.crt`) + a writable `/tmp` (scratch ships none; the self-update staging dir needs it). No shell, no package manager, no libc; numeric `USER 65534:65534`; `EXPOSE 8080`; `ENTRYPOINT ["/llm-gateway"]`, default `CMD --config /etc/llm-gateway/gateway.yaml`. Final image ~11 MB.
  2. `.github/workflows/docker.yml` builds natively per platform (`ubuntu-latest` = linux/amd64, `ubuntu-24.04-arm` = linux/arm64 - the same labels release.yml uses; no QEMU). Each build job pushes BY DIGEST; a merge job assembles the multi-arch manifest and moves the tags. Publishing happens on `v*` tags only: `<version>`, `<major>.<minor>`, `latest` -> `ghcr.io/siberianlove/llm-gateway` (public repo; `GITHUB_TOKEN` with `packages: write`; no extra secrets). Pushes to main and PRs are build checks that publish nothing (PRs also skip cache writes).
  3. Container posture: config mounted read-only at `/etc/llm-gateway/gateway.yaml`; the existing validator is unchanged - a non-loopback bind still requires an admin token, so `/admin/*`, `/ui` and `/metrics` stay protected inside the container (verified: 401 without bearer, 200 with). Self-update does not apply inside a container (the image is the update unit; `updates.enabled: false` recommended). CLI args passed to `docker run` replace the CMD - pass `-c` explicitly when overriding flags. No in-image `HEALTHCHECK` (scratch has no shell); orchestrators probe `GET /healthz`.
- **Consequences:** The gateway runs anywhere Docker runs, without install and without root, with a minimal attack surface (binary + CA bundle). Adding an architecture is a one-line matrix addition. The GHCR package must be Public for anonymous pulls (check once after the first publish). The dep-cache trick carries the mtime-fingerprint pitfall - guarded by `touch`, with the `--version` smoke test catching regressions.
- **Verification:** local arm64 build: 10.7 MB image; `llm-gateway 0.3.5`; static musl binary (`ldd`: not a dynamic program); `/tmp` present (`docker export`); `USER 65534:65534`. Runtime (examples/gateway.yaml with `bind: 0.0.0.0:8080`): `--check-config` OK; `/healthz` -> ok; `/v1/models` lists profiles + aliases; `/admin/status` -> 401 without token / 200 with bearer; SIGTERM -> drain -> exit 0. amd64 cross-platform build verified locally. CI: docker.yml builds on every main push (check only) and publishes on `v*` tags (WORK_LOG Session 30).


---

## ADR-028: Managed child processes with fullscreen pause (post-v0.3.5)

- **Context:** The gateway routes to inference servers that are already running. Operators who game on the same machine keep a separate Windows-only PowerShell wrapper (start-llama-swap.ps1) that stops llama-swap when a fullscreen app appears - outside the gateway, with ad-hoc handling of in-flight requests. The ask: the gateway itself should be able to own the lifecycle of local inference servers (llama-server, Strata, omlx), stop them when a game/fullscreen app takes over, restore them afterwards, and make the fate of unfinished requests configurable (redirect to another backend / drop / wait for completion).
- **Decision:**
  1. **Config surface - per-backend `process` block** (`RawProcess` -> `ProcessConfig`, `deny_unknown_fields`), with two mutually exclusive command forms: (a) `command` + `args` - argv list, passed verbatim, no expansion; (b) llama-swap-compatible `cmd` - one string (YAML block scalars work), split into argv by a quote-aware tokenizer that is **not a shell**: whitespace separates words, `'...'` is literal, `"..."` expands `$VAR`/`${VAR}` (block `env` first, then the gateway environment; undefined variables fail startup naming the variable, never a value), unix bare-`\` escapes, and shell metacharacters (`;`, `|`, `&&`, `$()`, `>`) are ordinary characters. Expansion happens per word and is never re-split, so `"$HOME/Library/Application Support/..."` stays one argument. Both forms feed the same validated `command`+`args` runtime shape. Plus: `env`, `cwd`, `autostart` (default `true`), `stop_timeout_secs` (default 10), `drain_timeout_secs` (default 60), `on_stop` (`drain` | `redirect` | `drop`, default `drain`), `restart_on_crash` (default `true`). Unlike llama-swap the gateway does **not** auto-assign `${PORT}` - the backend `endpoint` is explicit config, so a referenced PORT must be defined in `env` (checked at startup). Env values may be secrets (API keys): they - and `args`/`cwd` - are never rendered in `/admin/config`, logs, or the dashboard; only the command path is. Readiness is **not** the process manager's job: the monitor's health probes remain the sole dispatch gate, so slow-loading engines (Strata lazy engine load, omlx) simply stay `Unavailable` until they answer - no new readiness machinery, and no `start_timeout_secs` field.
  2. **Config surface - top-level `fullscreen` block** (`RawFullscreen` -> `FullscreenConfig`): `enabled` (default `false`), `poll_interval_ms` (default 500, floor 100), `stable_secs` (default 3), `exclude_processes` (curated list of shells/browsers/media players that never count as a "game" app, mirroring the reference script's exclusion list).
  3. **Suspend, orthogonal to probe health:** `NodeState.suspended` is an independent flag; a backend is dispatchable iff `Healthy && !suspended`. Health probes never clear the flag - only the process manager sets and clears it. When every target of a profile is suspended, admission fast-fails with 503 `backend_suspended` + `Retry-After: 30`. New symbols: `SubmitEvent::Suspended`, `RejectReason::AllTargetsSuspended`, `RequestState::Suspended`, `GatewayError::BackendSuspended` (503 + Retry-After; retryable at the connection level per ADR-009 - nothing was committed).
  4. **`StopPolicy` maps the stop to queued-request handling:** `drain` -> `QueuedAction::Keep` (in-flight requests run to completion within a bounded `drain_timeout_secs` wait; queued entries wait and reroute when another eligible backend appears); `redirect` -> `FailUnroutable` (queued entries fail fast with 503 **only when the profile has no other eligible backend**; in-flight streams are never moved after committed bytes - ADR-009); `drop` -> `FailAll` (every queued entry targeting the backend fails with 503 `backend_suspended`; the stop is immediate). Scheduler side: `SchedulerCommand::SuspendBackend { backend, action }` -> `SuspendReport { in_flight, queued_failed }`; `Queue::extract_matching` removes entries in order.
  5. **ProcessManager** (`src/process.rs`): one supervisor task per managed backend, states `Starting/Running/Stopping/Stopped/Failed{reason}`. Stop sequence: suspend per `on_stop` -> bounded drain wait -> unix: `SIGTERM` to the **process group** (children spawn with `process_group(0)`, stopped via `libc::killpg`), `SIGKILL` escalation after `stop_timeout_secs`; Windows: immediate kill (no graceful non-console termination exists there). Crash restart after a delay when `restart_on_crash`; fast-exit guard - 3 exits within 10s mark the backend `Failed` instead of restart-looping. `shutdown_all` **freezes** the manager: no start survives it, so a watchdog Resume racing the shutdown cannot resurrect children.
  6. **Fullscreen detection** (`src/fullscreen.rs`), platform detectors with **no new crates**: macOS - raw CoreGraphics FFI (`CGWindowListCopyWindowInfo`, layer 0, window covers any active display within tolerance, exclusions applied by owner name); Windows - `EnumWindows` + `MonitorFromWindow`/`GetMonitorInfo` with the reference script's 2px tolerance, process name via `QueryFullProcessImageNameW`; Linux - best-effort X11 (`_NET_WM_STATE_FULLSCREEN` on the active window), behind the off-by-default `fullscreen-x11` feature so normal builds never link libX11 (Wayland is not covered). A symmetric debounce gate: pause only after `stable` of continuous fullscreen presence, resume only after `stable` of continuous absence - switching between fullscreen apps stays paused (no churn). Exclusion matching normalizes both sides (lowercase, spaces/`-`/`_` stripped): "Google Chrome" matches `google-chrome`. The watchdog runs as two tasks (detection emits `GateEvent::{Pause,Resume}` over an mpsc channel; a coordinator applies `stop_all`/`start_all`), so the debounce stays exact even while a long drain is running.
  7. **Shutdown ordering** (`main.rs`): on ctrl-c/SIGTERM/shutdown-token the gateway first runs `ProcessManager::shutdown_all()` (bounded by `server.shutdown_grace`) - the graceful per-backend stop sequence - and only then cancels the shared token. The supervisors kill their children immediately on cancellation, so cancelling first would skip the drain; the freeze makes a concurrent watchdog Resume a no-op.
  8. **Visibility:** `/admin/status` carries a `process` array (backend, state, pid, on_stop, autostart - never env/args); `/admin/config` renders the sanitized process summary plus the fullscreen block; the dashboard shows a Processes section only when at least one backend declares a `process` block.
  9. **Dependency footprint:** tokio gains the `process` feature; `libc` is a unix-only target dependency (SIGTERM/SIGKILL to the process group). No other additions.
- **Consequences:** The gateway becomes a mini llama-swap for backends it owns; the Windows-only external wrapper is no longer needed for this use case. Operators declare managed models purely in YAML (no runtime admin API - config is the source of truth, validated at startup). Residual, documented: the self-update install path (ADR-026) cancels the token directly, so managed children are killed immediately during an update handoff (same class as in-flight cancellation there); Linux detection is X11-only and best-effort (Wayland sessions get no detection - the feature flag keeps this honest); inside the ADR-027 scratch container there is no shell or inference binary, so `process` blocks are for bare-metal hosts and containers keep external backends.
- **Verification:** config::tests::process_block_defaults, process_block_full, process_empty_command_rejected, process_zero_timeouts_rejected, process_unknown_field_rejected, process_env_control_chars_rejected_without_echoing_value, backend_without_process_block_is_unmanaged, process_cmd_form_tokenizes_and_expands, process_cmd_undefined_variable_rejected_by_name_only, process_cmd_forms_are_mutually_exclusive, split_cmdline_rules, fullscreen_defaults_when_absent, fullscreen_section_parsed, fullscreen_poll_interval_floor, fullscreen_unknown_field_rejected; monitor::tests::suspended_flag_blocks_dispatch_and_survives_health_updates; scheduler::tests::suspend_keep_holds_queue_and_resume_reroutes_away, suspend_fail_unroutable_fails_entries_without_alternative, suspend_fail_all_fails_queued_and_reports_in_flight, submit_rejected_when_all_targets_suspended; scheduler::queue::tests::extract_matching_removes_matches_in_order; process::tests::lifecycle_start_stop_start, drop_policy_stops_and_suspends, crash_without_restart_marks_failed, spawn_failure_marks_failed, fast_exit_guard_trips, drain_waits_for_inflight_bounded, shutdown_all_stops_everything, unmanaged_backend_is_ignored; fullscreen::tests::gate_pauses_after_stable_fullscreen_and_resumes_after_stable_absence, gate_switching_apps_stays_paused, normalize_matches_across_naming_styles, exclusion_is_exact_after_normalization, watchdog_pauses_and_resumes_managed_backends; api::admin::tests::admin_config_renders_process_summary_without_secrets, admin_status_reports_managed_process_state; full suite 218 passed, `cargo clippy --all-targets --all-features` 0 warnings, `cargo fmt` clean. Windows/Linux FFI code is compiled by the CI matrix (native runners, `--all-features` includes `fullscreen-x11` on linux-x64); it cannot be executed on the macOS host.
