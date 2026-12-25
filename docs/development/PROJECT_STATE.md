# Project state — Rust LLM Gateway

> Keep this file concise and authoritative. Update it at every checkpoint.

## Status

- Overall: `COMPLETE`
- Current phase: `10 — Full verification + handoff` (done: cleanup, backend auth, CI, real-node smoke, A-17 test); post-release: v0.1.0 published, ADR-020 `/slots` capacity ceiling (Session 12), ADR-021 multimodal routing (Session 13), release hygiene + attestations (Session 14), v0.3.0 released attested (Session 15), ADR-022 empty-`/slots` fix + v0.3.1 patch release (Session 16), ADR-023 multi-address backends (Session 17), ADR-024 pre-dispatch occupancy check (Session 19), active-request visibility (Session 20), v0.3.2 patch release (Session 21), activity metrics + human-readable uptime (Session 22), dashboard slot occupancy (Session 23), external slot occupancy + `probe_slots_interval` opt-out (Session 24), two-color bar redesign (Session 25), v0.3.3 released attested (Session 26), yellow-bar accuracy fix + ADR-025 `max_parallel: auto` capacity (Session 27), v0.3.4 released attested (Session 28), ADR-026 self-update + v0.3.5 released attested (Session 29), minimal multi-arch container images (ADR-027, Session 30)
- Last updated: `2026-12-25 +05`
- Current branch / commit: `main` (commits per phase; see git log)

## Goal

One Rust OpenAI-compatible gateway for multiple llama.cpp nodes, with public model-profile IDs (`quality`, `balanced`, `throughput`), soft per-chat node affinity, dynamic load/quality scheduling, bounded in-memory global queue, streaming proxy, and llama-swap-inspired dashboard.

## Confirmed decisions

- No Redis/database/message broker/Kubernetes (ADR-001).
- Runtime queue and session affinity are in memory; restart loses pending queue and affinity (ADR-001/004).
- A chat may move to another backend when its previous backend is busy/unavailable (ADR-002).
- Quantization preference is explicit configuration, not an inferred universal ranking (ADR-003 + config schema).
- Dashboard must show global active/queued counts and per-node/model active capacity (ADR-014).
- Actor scheduler, session precedence, strategy-A streaming wait, queue limits, retry policy, admin security: ADR-005..ADR-011; per-strategy selection semantics: ADR-015 (see `DECISIONS.md`).
- Chained gateways (ADR-020): each gateway serves `GET /slots` (llama.cpp shape, admin auth subtree); opt-in per-backend `use_slots_for_capacity` lets an upstream cap dispatch at the downstream's real free-slot count — ceiling only, reservations remain the source of truth.
- Multimodal routing (ADR-021): per-backend `multimodal: Option<bool>` — unset/`true` = no restriction (user caveat), `false` = text-only; image requests (structural scan, images never fetched) never route to `false` backends; no capable target → 400 `vision_not_supported` at submit.
- Empty `/slots` (ADR-022): an empty array = no observation → capacity falls back to the quota; lazy backends (e.g. Strata with the engine unloaded) still get their first request instead of deadlocking at zero capacity.
- Multi-address backends (ADR-023): ordered `endpoints` list per backend (plain or detailed with per-address `authorization`/`authorization_env` overriding the backend-level value, ADR-019 inheritance); strict priority — active address = first healthy, failover to the next address on connection failure before any byte reaches the client; backend unavailable only when every address is down; `/slots`+`/metrics` from the active address; active address shown in UI/admin status, never in Prometheus; affinity stays at backend-id level.
- Pre-dispatch occupancy check (ADR-024): opt-in per-backend `check_slots_before_dispatch` (requires `slots_path` + `use_slots_for_capacity`) re-reads `/slots` right before sending — a backend busy with external work is not dispatched to (assignment yielded, request re-queued avoiding it); reservation-aware formula; fed-back observations prevent yield/resubmit hot loops; fails open on any check error.
- Active-request visibility (Session 20): the scheduler snapshot carries `active_requests` (per in-flight request: id, backend, profile, redacted session label, running/total ms, stream flag); `/admin/status` exposes it and the dashboard has an Active tab + Overview preview — in-flight requests are no longer only inferable from the `1/1` node counter.
- Activity metrics (Session 22): per-request backend-reported `usage`/`timings` (prompt/completion tokens, prefill/decode tok/s) + finish age ride the activity ring as a side channel — passthrough bytes untouched, values never fabricated (`—` when absent); dashboard Activity gains metric columns, header uptime renders days/hours/minutes.
- Slot occupancy display (Session 23): `/admin/status` backends carry `slots_busy`/`slots_total` from the latest `/slots` observation (ADR-020 data, previously enforced but invisible); Nodes table + Overview cards render `N / M` with a red BUSY badge; `None` without a valid observation (ADR-022: never fabricate "0/N").
- External slot occupancy + probe opt-out (Session 24, UI redesigned in Session 25): `BackendInfo.slots_busy_external` (observed busy minus the gateway's own reservations, clamped) drives a two-color Overview load bar — blue = the gateway's own requests, yellow = external work — and the Nodes table shows three columns ACTIVE / FREE / CAP (no separate slots column); per-backend `probe_slots_interval: false` (default on) skips the periodic `/slots` poll so TTL-unloaded backends (llama-swap) are not autoloaded — health/metrics polling and the ADR-024 dispatch-time check are unaffected.
- Yellow-bar accuracy (Session 27): the external-occupancy segment is suppressed while the latest `/slots` observation predates the backend's last release (observation timestamps + `last_release_at`), and every completion triggers a one-shot `/slots` re-probe — the bar reflects reality within one RTT instead of lagging by `probe_interval_secs`; stale data renders as no data, never as phantom external work.
- Auto capacity (ADR-025, Session 27): `max_parallel: auto` resolves the capacity base from the backend's last observed `/slots` `total` (sticky — a learned total survives `[]`; fallback 1 only without any data); requires `slots_path`; stacks with ADR-020 (`free = min(total - reservations, total - busy)`); the resolved value plus an `auto` marker are exported to dashboard/admin/metrics, never silently inferred.
- Self-update (ADR-026, Session 29): opt-out periodic check against GitHub Releases (`updates.enabled`, `repo`, `check_interval_secs`; one HTTPS GET, 6h default, 60s floor); download is operator-explicit only, SHA256-verified against the release `SHA256SUMS.txt`, extracted into a sanitized staging dir; install is a child-process handoff (`--update-apply`, handled before config load) — the running gateway drains, exits, the child swaps the exe via sibling temp + rename (atomic on every OS; Windows locks the running image) and restarts; state machine rides `/admin/status`, mutations admin-auth-guarded; dashboard shows a compact header pill + menu next to version/uptime, never a separate block. See ADR-026.
- Container images (ADR-027, Session 30): minimal scratch-based multi-arch image (linux/amd64 + linux/arm64, native runners, no QEMU) published to GHCR on `v*` tags (`<version>`, `<major>.<minor>`, `latest`); static musl binary + CA bundle, non-root, config mounted read-only, `/healthz` for liveness; main/PR builds are checks that publish nothing. See ADR-027.
- Release hygiene (Session 14): published v0.1.0/v0.2.0 bodies filled (changelog + embedded checksums); future releases get auto-generated notes (`scripts/release-notes.sh`) and Sigstore build provenance attestations (`actions/attest@v4`) — repo is public, so attestations work on Free plans.

## Current phase result

- Deliverables completed:
  - Phase 0: repo discovered (empty new repo), toolchain confirmed (rustc 1.100.1 stable, macOS arm64), crate baseline built, checkpoint docs initialized, crate versions verified (ADR-013: serde_yaml_ng, not deprecated serde_yaml).
  - Phase 1: architecture frozen — ADR-001..ADR-014 written; requirement→module→acceptance mapping in `IMPLEMENTATION_PLAN.md`.
  - Phase 2: crate skeleton, validated YAML config (23 unit tests), OpenAI error taxonomy, CLI (--config/--check-config/--version), sample config, server skeleton with /healthz + graceful shutdown. fmt/clippy/test green; binary smoke-tested.
  - Phase 3: `src/backend.rs` (BackendClient: JSON chat + SSE byte passthrough, cancellation, header allowlist, error mapping), `src/monitor.rs` (health probe with backoff, failure/recovery thresholds, optional /slots + /metrics that never affect health, Prometheus parser), `src/testutil.rs` mock upstream helper. 14 new tests; total 37 passed.
  - Phase 4: `src/types.rs` (request state machine, SubmitEvent protocol, bounded activity ring), `src/scheduler/affinity.rs` (session-key precedence per ADR-006, normalization, keyed digest, TTL map), `src/scheduler/queue.rs` (bounded FIFO with priority + aging, per-session cap, deadline sweep), `src/scheduler/mod.rs` (single-owner actor: mpsc commands, atomic reservations, session gate, affinity, activity ring, shutdown drain; SubmitEvent channel: acceptance + terminal events per ADR-005/007). 30 new tests; total 67 passed. Deterministic concurrency tests prove: no double reservation under race, same-session serialization, queue recovery after node health change, cancel removal, bounded queue rejection (429 semantics), exactly-once reservation release, starvation-free aging, affinity as tie-breaker that never pins a busy backend.
  - Phase 5: `src/scheduler/policy.rs` — pure per-strategy selectors (quality/balanced/throughput) with documented semantics and weights, `PolicyDecision` reason/score for diagnostics, fake-clock-friendly `PolicyInput`; wired into the actor (`select_backend` delegation, decision logging, `WaitReason::QualityWait`). 19 new tests; total 86 passed. Exit gate proven: quality ranking honored, busy preferred node spills (wait budget + fallback), quality floor respected, affinity never blocks useful capacity (tie-break only), balanced/throughput scoring deterministic.
  - Phase 6: `src/api/{mod,errors,chat}.rs` — OpenAI API surface: `/v1/models` (profiles + aliases), `/v1/chat/completions` (validation, ADR-006 session extraction, ADR-007 strategy-A queued wait, SSE byte passthrough with `[DONE]` preserved, `RequestGuard`/`StreamGuard` exactly-once lifecycle, one connection-level retry onto a different backend via `QueuedRequest::avoid`, OpenAI error envelopes with `Retry-After`). Scheduler: independent queue-wait timeout enforcement (`Queue::expire_wait_timeout`). `main.rs` fully wired (monitor + scheduler + API + graceful drain). 10 new tests; total 96 passed. Real-server smoke: queuing holds, client-disconnect cancels queued request, SIGTERM drains cleanly.
  - Phase 7: `src/api/{admin,metrics}.rs` — admin API + observability: `GET /admin/status` (read-only ADR-014 snapshot), `GET /admin/config` (allowlisted sanitized dump, never renders the token), Prometheus `GET /metrics` (gauges: active/queued/uptime + per-backend active/capacity/rank/health), bearer-auth middleware on the admin subtree (ADR-017: YAML token or `admin.token_env` env var, constant-time compare; loopback-only when no token). `admin.token_env` + pure `resolve_admin_token` in config. 6 new tests; total 102 passed.
  - Phase 8: `src/api/ui.rs` + embedded `src/api/ui/index.html` — `/ui` dashboard (include_str!, no external runtime): Overview/Nodes/Queue/Activity/Profiles views, 2s polling, token prompt, all-nodes-unavailable banner, zero-data states. Shell public (no secrets), data endpoints bearer-protected. 2 new tests; total 104 passed; live browser-verified.
  - Phase 9: request-body limit enforced (`DefaultBodyLimit` + `body_limit_envelope` middleware → 413 + OpenAI `request_too_large` envelope; `PayloadTooLarge` not retryable), timeout matrix proven (queue-wait budget independent of total deadline), log-redaction audit clean (no prompts/tokens/raw sessions; sessions only via keyed-digest label), CORS decided none-by-default (same-origin surface), `README.md` operational docs, ADR-018. Admin-auth live verification closed: correct-token → 200 / no+wrong → 401 over real HTTP (Session 7's "401 with correct token" confirmed a tooling redaction artifact, not a gateway bug). 2 new tests; total 106 passed.
  - Phase 10 (code cleanup): resolved temporary allowances — removed unused direct `tower-http` dep + `unused_dependencies` lint block, removed genuinely dead code (`as_str`, `from_backend`, `with_client`, `is_terminal`), wired `routable_profiles` into `/v1/models` (routable-ids-only), replaced the stale dead-code allow with a scoped documented justification. clippy -D warnings clean; 106 passed.
  - Phase 10 (backend auth, ADR-019): per-backend `authorization` / `authorization_env` (verbatim `Authorization` header value; YAML wins, env fallback; control characters rejected at validation). Applied to health probe, `/slots`, `/metrics`, and chat (stream + non-stream). Never logged; `/admin/config` exposes only `authorization_configured` (boolean). 6 new tests; 112 passed. Unblocks the real-node smoke against the auth-protected endpoint.
  - Phase 10 (CI): `.github/workflows/ci.yml` — fmt/clippy/test on linux x64+arm64, macOS arm64+x64, Windows x64+arm64, plus release LTO build (`--locked`) on linux x64.
  - Phase 10 (real-node smoke, PASS): against the auth-protected `https://llm.siberianlove.ru` (llama-swap front, model `qwen4-35b-mtp`): `/health` probe 200 with `Authorization` → node healthy; `/v1/models` 200; live non-stream completion 200 (1.1s, real tokens); live stream → 25 SSE frames + `[DONE]` (`text/event-stream`); clean graceful shutdown (exit 0). Checklist items 1/2/4/5/8 verified live; item 3 (slots/metrics absence) is handled by design (never affects health); item 6 (queueing) and item 7 (/metrics under load) are covered by the automated suite rather than the single-node live run.
  - Phase 10 (A-17 closed): `no_retry_after_stream_bytes_committed` — mid-stream upstream failure after committed bytes terminates the stream; upstream hit counter stays 1 (no retry post-commit, ADR-009). ACCEPTANCE A-17 flipped NOT TESTED → PASS; all A-01..A-25 now PASS.
  - Post-v0.1.0 (ADR-020, Session 12): `/slots` capacity ceiling for chained gateways — gateway-side `GET /slots` (llama.cpp shape, admin auth subtree), pure `parse_slot_counts`, cap-only `free_slots` clamp behind opt-in `use_slots_for_capacity` (default off). 8 new tests; total 121 passed. A→B stand demo (`run_demo_slots.py`): blindness closed — A queues with `no_capacity` while B is externally saturated; no over-commit into B's hidden queue; dispatch on recovery.
  - Post-v0.2.0 (ADR-021, Session 13): multimodal capability routing — per-backend `multimodal: Option<bool>` (unset/`true` = no restriction per user caveat, `false` = text-only); structural request scan (`requires_vision`, images never fetched); policy eligibility filter; 400 `vision_not_supported` at submit when no capable target. 10 new tests; total 131 passed. ACCEPTANCE A-27.
  - Post-v0.3.1 (ADR-024, Session 19): pre-dispatch occupancy check — opt-in per-backend `check_slots_before_dispatch` (default off; requires `slots_path` + `use_slots_for_capacity`); JIT `/slots` re-read in the request context right before the upstream call (incl. after ADR-009 retry); reservation-aware deferral (`busy >= active.max(1)` → `SchedulerCommand::Yield`: exactly-once release, no activity entry, no terminal state) + resubmit avoiding the backend; fresh observation fed back via `NodeStates::update_slots` (anti ping-pong, bounded JIT reads); fail-open on timeout/404/malformed/`[]`. 8 new tests; total 151 passed. ACCEPTANCE A-30.
  - Post-v0.3.3 (Session 27): yellow-bar accuracy fix — stale external-occupancy suppression (observation vs. last-release timestamps) + post-completion one-shot `/slots` re-probe — and ADR-025 `max_parallel: auto`: capacity base from the backend's own last observed `/slots` total (sticky across `[]`, fallback 1 only without data), enum `MaxParallel`, resolved-capacity plumbing through policy/scheduler/snapshot/metrics/admin, stacking with the ADR-020 ceiling, "auto" badge in the dashboard. 8 new tests; total 168 passed. ACCEPTANCE A-35.
  - Post-v0.3.3 (Session 28): v0.3.4 released and attested — Session 27's work visually verified on an isolated mock stand (dashboard login, auto badge, occupancy bars mid-request and after completion), tag `v0.3.4` at `afc6178`, release run green after 5 attempts (macOS ARM runner pool exhaustion), 6/6 archives checksum- and attestation-verified, binary reports 0.3.4.
  - Post-v0.3.4 (ADR-026, Session 29): self-update implemented — `src/update.rs` (`UpdateManager`, 8 phases) + `src/api/update.rs` + `updates` config section; opt-out check (single GET, `repo` default `siberianlove/llm-gateway`), explicit SHA256-verified download (asset names pinned to `release.yml` by test, sanitized staging dir), child-process install handoff (`--update-apply` before config load; sibling-temp + rename swap, restart with original args); `POST /admin/update/{check,download,install}` in the admin auth subtree (invariant 9 carve-out); dashboard header pill + menu (no new polling — rides `/admin/status`). 13 new tests; total 181 passed; fmt/clippy clean; visual lifecycle v0.3.4 -> v0.3.5 verified with screenshots. ACCEPTANCE A-36. Released: tag `v0.3.5` at `b759c2f`, run 51759651133 green first attempt, 6/6 checksums + 6/6 attestations verified, binary reports 0.3.5 (WORK_LOG Session 29).
  - Post-v0.3.5 (ADR-027, Session 30): minimal multi-arch container images - `Dockerfile` (rust:alpine musl static build -> scratch + CA bundle, ~11 MB, non-root, writable /tmp) + `.github/workflows/docker.yml` (native amd64/arm64 runners, push-by-digest + merge manifest, GHCR, `v*` tags only). Locally verified: `--version`/`--check-config`/`/healthz`/`/v1/models`, admin 401 no token / 200 bearer, SIGTERM drain exit 0; the dep-cache stub-binary mtime pitfall caught and fixed during verification. ACCEPTANCE A-37.
- Verification run:
  - `cargo fmt`, `cargo clippy --all-targets --all-features -- -D warnings` (0 warnings), `cargo test` → 131 passed, 0 failed — all OK; see WORK_LOG Sessions 8–13.
- Known gaps / blockers:
  - CI matrix first green run pending (watch `.github/workflows/ci.yml` on the final push; expected green — pure-Rust deps, rustls, cfg-guarded signals).
  - Temporary `#![allow(dead_code)]` retained deliberately (scoped, documented in `main.rs`): bin crate with test-exercised helpers + documented domain-model surface; genuinely dead code was removed.

## Exact resume instructions

1. Read `docs/development/IMPLEMENTATION_PLAN.md` (phase table) and latest `WORK_LOG.md` entry.
2. Inspect `git status` and current diff.
3. Project is COMPLETE: all phases done, real-node smoke passed, ACCEPTANCE A-01..A-25 PASS. Remaining hygiene: confirm the CI matrix's first green run on GitHub Actions; tag a release if desired.

## Next action

`None - minimal multi-arch container images added (WORK_LOG Session 30, ADR-027): Dockerfile + .github/workflows/docker.yml, verified locally (arm64 native + amd64 cross-build, runtime smoke). First GHCR publish happens with the next `v*` tag; check once that the GHCR package visibility is Public.`

## Risks / assumptions to verify

- Exact deployed llama.cpp version and `/health`, `/slots`, `/metrics` behavior — verify on real node before handoff (Phase 10 checklist below).
- Whether Hermes/OpenCode send a stable session/chat identifier; do not assume they do (assume NOT; affinity is opt-in via headers/metadata).
- Strategy-A queued-stream behavior with real clients (idle timeouts) — validate at Phase 6/10.
- Backend max parallel capacity and slot reporting vary by deployment; default `max_parallel` conservatively.

## Deferred ideas (proposed, not approved — do not implement without a new go-ahead)

- **Context-window-aware routing** (2026-12-21, deferred by user: "Пока что мне
  это не нравится"). Proposal: per-backend `context_window: <tokens>` config
  (unset = no constraint, "missing never penalises"); prompt-size estimate as a
  pure function (per-script char heuristic — latin ~4 chars/token, cyrillic
  ~2.5, CJK ~1, + ~4 tokens/message template overhead + `max_tokens`/
  `max_completion_tokens` reserve; deliberately over-estimating, since
  under-estimating risks post-commit upstream overflow); policy eligibility
  filter `estimate <= context_window` so the quality strategy naturally falls
  back to a larger-window backend; 400 `context_length_exceeded` at submit
  (before queueing — size does not change while waiting) when no eligible
  backend fits. Out of scope even if revived: `/props` `n_ctx` discovery,
  `/tokenize` exact counting, per-profile overrides. Confirmed facts:
  llama.cpp `GET /props` returns `default_generation_settings.n_ctx`;
  `POST /tokenize` exists; our request path is raw-JSON passthrough with
  `messages` validated at `api/chat.rs:116`.

## Phase 10 manual checklist — real-node smoke (run before tagging)

Blocked in the build environment (no reachable llama.cpp node; verified 2026-12-17:
localhost + skill example IPs all unreachable, no local `llama-server`). Run these
against a real `llama-server` deployment, then tag:

1. **Config** — point `backends[].endpoint` at the real node(s); `llm-gateway --check-config -c <cfg>` passes.
2. **Health** — node flips to `healthy` after probes; dashboard `/ui` shows it online; killing the node moves it to `unavailable` after `failure_threshold`.
3. **Optional endpoints** — `/slots` and `/metrics` captured when present; their absence never marks the node offline.
4. **Live completion (non-stream)** — `POST /v1/chat/completions` with `"stream": false` returns a real completion; `model` rewritten to `backend_model` upstream (ADR-010).
5. **Live completion (stream)** — `"stream": true` returns SSE frames ending in `data: [DONE]`, forwarded without buffering; client disconnect cancels the upstream call and frees the slot.
6. **Queueing** — with all nodes busy/down, a request waits in the bounded queue and dispatches on recovery; queue-full returns 429 + `Retry-After`.
7. **Observability** — `/metrics` (Prometheus) reflects live active/queued + per-backend series; `/admin/status` snapshot matches the scheduler under load.
8. **Graceful shutdown** — SIGTERM drains in-flight requests within `shutdown_grace` and discards the queued backlog.

When this checklist passes, flip PROJECT_STATE Overall → `COMPLETE`, sign off
`ACCEPTANCE.md` (A-17 "no retry after committed bytes" is the one criterion still
marked NOT TESTED — confirm it during the live stream test), and tag.