# Implementation plan — llm-gateway (this repo)

Repository: `/Users/rybakov/github/llm-gateway` — new empty Git repo (branch `main`, no commits at Phase 0).
Skill: `rust-llm-gateway` v1.0.0 (`~/.hermes/skills/rust-llm-gateway`).

| Phase | Scope | Status | Exit evidence |
|---|---|---|---|
| 0 | Repository discovery, toolchain, llama.cpp version/endpoints, baseline, checkpoint docs | DONE | Repo map + baseline commands/results (below) |
| 1 | Requirements, architecture, API contract, ADRs, UI wireframe | DONE | All requirements mapped to modules/tests (below + DECISIONS.md) |
| 2 | Rust skeleton, validated YAML config, CLI | DONE | Config tests (21) + fmt/clippy/test green; binary smoke (WORK_LOG S1) |
| 3 | Backend client, health monitor, optional slots/metrics | DONE | 14 mock-upstream tests: transitions, backoff, recovery, optional metrics absence (WORK_LOG S2) |
| 4 | Request lifecycle, session map, bounded queue, cancellation, reservations | DONE | 30 scheduler/queue/affinity tests: race, session serialization, recovery, cancel, bounded, exactly-once, aging (WORK_LOG S3) |
| 5 | Profile policies and scheduler | DONE | 19 policy/scheduler tests: rank order, spill+wait budget, floor, affinity tie-break, balanced/throughput scoring (WORK_LOG S4) |
| 6 | OpenAI models + chat completions, SSE, disconnect handling | DONE | 8 API integration tests + retry/disconnect/guards (WORK_LOG S5) |
| 7 | Admin APIs, metrics, bounded activity | DONE | Snapshot consistency + privacy tests |
| 8 | Embedded web UI | DONE | Active counts and total queue shown correctly |
| 9 | Resilience, security, shutdown, docs | DONE | Body-limit 413 + timeout-matrix tests (106 green), redaction audit, CORS-none decision, README, ADR-018 (WORK_LOG S8) |
| 10 | Full verification and handoff | DONE | Cleanup + backend auth (ADR-019) + CI matrix + real-node smoke (PASS, WORK_LOG S10) + A-17 test; 113 tests green; ACCEPTANCE A-01..A-25 PASS |

## Phase 0 — Repository discovery and baseline (facts)

- Directory was empty except `.git` (branch `main`, zero commits) → **new project**, no existing conventions to preserve.
- Toolchain: `rustc 1.100.1`, `cargo 1.100.1` (stable), macOS 27.2.1, arm64. No nightly needed.
- `cargo init --name llm-gateway` done; `cargo build` passes (baseline, trivial main.rs).
- Crates verified via `cargo search` (2026-12): tokio 1.54.2, axum 0.8.9, reqwest 0.13.5, serde_yaml_ng 0.10.0 (`serde_yaml` is **deprecated**, do not use), tokio-util 0.7.20, tower-http 0.7.1.
- llama.cpp nodes: sample addresses from the skill example (192.168.36.10-12:8080) are **not reachable** from this machine right now; no local llama-server process. → Real-node smoke test deferred to Phase 10 manual checklist; all automated tests use mock axum upstreams (allowed by the skill). Exact deployed llama.cpp version/endpoints must be verified against a real node before handoff.
- Checkpoint docs initialized from skill templates in `docs/development/`.

## Phase 1 — Architecture freeze (summary)

Full decisions in `DECISIONS.md` (ADR-001..ADR-014). Key frozen choices:

1. **Concurrency model (ADR-005):** single-owner actor scheduler task; mutable state (queue, reservations, sessions, activity) owned by one task, commands via `tokio::sync::mpsc`, per-request oneshot reply channels. No mutex held across I/O.
2. **Session key precedence (ADR-006):** configured `session_header` → `X-Session-ID` → `X-Chat-ID` → `X-Conversation-ID` → `metadata.session_id`. Highest precedence wins. Normalize (length/charset); keyed-hash display only; never logged raw. No affinity without a key.
3. **Streaming queue wait (ADR-007):** Strategy A — hold response headers until a backend is assigned (compatibility-first). No pseudo queue events. Dashboard polls `/admin/api/state` (SSE later).
4. **Queue (ADR-008):** bounded global FIFO-with-aging; defaults: `max_queued=64`, `queue_wait_timeout=300s`, `total_request_timeout=1800s`, `max_per_session_pending=8`. Queue full → HTTP 429 + `Retry-After: 5`, OpenAI error shape.
5. **Retry (ADR-009):** only before response commitment, only on connect-level failures (connect refused/DNS/timeout), bounded to 1; never on HTTP status errors, never after any downstream stream byte. Old reservation released before new one.
6. **Profile semantics (frozen, testable):**
   - `quality`: eligible backends in configured `quality_rank` ascending (smaller = better). Best-ranked with a free slot wins; while waiting, keep preferred rank but after `wait_for_better_model_ms` (default 60000) fall back to best available respecting quality floor (`max_rank`).
   - `balanced`: normalized score = 0.4·quality + 0.3·utilization + 0.2·latency (only ≥3 latency samples) − 0.1·affinity, all terms in [0,1]; deterministic tie-break (score, rank, id). Affinity is a bonus only.
   - `throughput`: lowest utilization `(in_flight+1)/max_parallel`, tie-break quality rank asc; respects `max_rank` floor.
7. **Failure semantics:** node unavailable after 3 failed probes, recover after 1 success; probe interval 10s, backoff to 30s while failing. Missing `/slots` or `/metrics` never marks a node offline. Gateway reservations are the capacity source of truth.
8. **Admin security (ADR-011):** default bind `127.0.0.1`; optional bearer `admin_token` for `/admin/*` and `/ui`; non-loopback bind requires token or explicit `insecure_admin_exposure: true`.
9. **Body limit:** 32 MiB request body cap (configurable), rejected with 413 before scheduling.
10. **Module layout:** `config`, `types`, `error`, `scheduler/{mod,queue,policy,affinity}`, `monitor`, `backend`, `api/{chat,admin,metrics,errors}`, `state` (snapshots), `ui` (embedded single-file dashboard). Domain layer has no axum types.

Requirement → module mapping:

| Non-negotiable req | Module(s) | Acceptance |
|---|---|---|
| 1 one endpoint | `api/chat.rs` | A-01 |
| 2 model IDs = profiles | `config`, `api/chat.rs` | A-02, A-03 |
| 3 user quality order | `config` (quality_rank), `scheduler/policy` | A-04, A-05 |
| 4 soft affinity | `scheduler/affinity`, `policy` | A-06, A-08 |
| 5 per-chat serialization | `scheduler` session gate | A-09, A-10 |
| 6 global queue | `scheduler/queue` | A-11..A-14 |
| 7 streaming | `backend`, `api/chat` | A-15..A-17 |
| 8 dashboard | `state`, `api/admin`, `ui` | A-18..A-21 |
| 9 safe failure | `scheduler`, `backend` | A-17, A-24 |
| 10 resumable process | this `docs/development/` | checkpoints |
| no Redis/DB | whole design | A-22, A-23 |

## Phase detail

### Phase 2 — Rust skeleton and validated configuration
- Objective: crate skeleton, `config.rs` with full YAML schema + validation, CLI (`--config`, `--check-config`, `--version`), sample YAML, graceful shutdown skeleton.
- Files: `Cargo.toml`, `src/main.rs`, `src/config.rs`, `src/error.rs`, `examples/gateway.yaml`, config unit tests.
- Exit criteria: validation rejects duplicate node/profile IDs, unknown profile targets, zero capacity, bad URLs, rank violations; fmt/clippy/test pass.

### Phase 3 — Backend client and health monitor
- Files: `src/backend.rs`, `src/monitor.rs`, mock upstream test fixtures.
- Exit: healthy/down/degraded/recovering transitions correct; probe timeout/5xx/malformed safe; optional metrics absence harmless.

### Phase 4 — Request lifecycle, queue, sessions, reservations
- Files: `src/scheduler/mod.rs`, `queue.rs`, `affinity.rs`, `src/types.rs`.
- Exit: deterministic tests: no double reservation (concurrent race), no same-session overlap, recovery dispatch, cancel removal, bounded queue, exactly-once release, aging starvation test.
- **DONE (WORK_LOG Session 3):** all exit criteria covered by 30 tests; 67 total green. Event protocol: `SubmitEvent` (acceptance + terminal events). Selection hook `select_backend()` in `mod.rs` is intentionally basic (affinity > rank > utilization) pending Phase 5 policies.

### Phase 5 — Scheduler and profile policies
- Files: `src/scheduler/policy.rs`.
- Exit: synthetic node-state tests for quality/balanced/throughput incl. fallback wait budget (fake clock) and quality floor.
- Note: replace/augment `select_backend()` in `mod.rs` with per-strategy scoring from `policy.rs`; keep the same signature so the actor loop is unchanged.
- **DONE (WORK_LOG Session 4):** `policy.rs` implements all three strategies with documented weights; actor delegates and logs decision reason/score; `WaitReason::QualityWait` added. Semantics note: under quality, rank wins over affinity (affinity tie-breaks within the best tier only).

### Phase 6 — OpenAI API and streaming proxy
- Files: `src/api/chat.rs`, `src/api/errors.rs`, integration tests with mock axum upstream.
- Exit: stream/non-stream passthrough, `[DONE]`, split reads, usage fields, upstream fail before/after commit, disconnect cancels upstream, 429 queue-full shape.


- **DONE (WORK_LOG Session 5):** `src/api/{mod,errors,chat}.rs`; SSE passthrough + `[DONE]` preserved; `RequestGuard`/`StreamGuard` exactly-once lifecycle (ADR-016); one connection-level retry via `QueuedRequest::avoid` (ADR-009); queue-wait timeout enforced independently; release-binary smoke verified queuing/disconnect-cancellation/graceful-drain.

### Phase 7 — Admin APIs and observability
- Files: `src/api/admin.rs`, `src/api/metrics.rs`, `src/state.rs`.
- Exit: snapshot matches scheduler under load; bounded lists; no prompt/token/session leakage.


- **DONE (WORK_LOG Session 6):** `src/api/{admin,metrics}.rs`; `/admin/status`, `/admin/config` (allowlisted dump), Prometheus `/metrics`; bearer middleware (ADR-017: `admin.token_env`, constant-time compare, loopback default). Deviation: no `src/state.rs` — `AppState` suffices.

### Phase 8 — Embedded dashboard
- Files: `src/ui.rs`, `ui/index.html` (single file, include_str!).
- Exit: Overview/Nodes/Queue/Activity/Profiles views; counts match API; zero-data and stale states render; no runtime external deps.


- **DONE (WORK_LOG Session 7):** `src/api/ui.rs` + embedded `ui/index.html` (include_str!); Overview/Nodes/Queue/Activity/Profiles views; 2s polling + token prompt; all-nodes-unavailable banner; zero-data states; live browser-verified. Polling chosen over SSE for MVP (skill-allowed).

### Phase 9 — Resilience, security, polish
- Files: shutdown drain, admin auth middleware, timeout matrix, log redaction review, README.
- Exit: bounded everything; loopback default; graceful shutdown releases reservations; docs complete.
- **DONE (WORK_LOG Session 8):** request-body limit enforced (`DefaultBodyLimit` + `body_limit_envelope` → 413 + `request_too_large` envelope, ADR-018); timeout matrix proven (queue-wait budget independent of total deadline); log-redaction audit clean (no prompts/tokens/raw sessions); CORS decided none-by-default (same-origin surface); `README.md` operational docs; ADR-018. Admin-auth live verification closed (correct→200 / no+wrong→401 over real HTTP; Session 7's "401 with correct token" was a tooling redaction artifact). 106 tests green.

### Phase 10 — Full verification and handoff
- fmt/clippy/test all pass; acceptance matrix filled with evidence; real-node smoke checklist (manual) documented; PROJECT_STATE → COMPLETE.