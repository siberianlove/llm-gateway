# Project state — Rust LLM Gateway

> Keep this file concise and authoritative. Update it at every checkpoint.

## Status

- Overall: `IN PROGRESS`
- Current phase: `5 — Scheduler and profile policies`
- Last updated: `2026-12-17 19:30 +05`
- Current branch / commit: `main` (commits per phase; see git log)

## Goal

One Rust OpenAI-compatible gateway for multiple llama.cpp nodes, with public model-profile IDs (`quality`, `balanced`, `throughput`), soft per-chat node affinity, dynamic load/quality scheduling, bounded in-memory global queue, streaming proxy, and llama-swap-inspired dashboard.

## Confirmed decisions

- No Redis/database/message broker/Kubernetes (ADR-001).
- Runtime queue and session affinity are in memory; restart loses pending queue and affinity (ADR-001/004).
- A chat may move to another backend when its previous backend is busy/unavailable (ADR-002).
- Quantization preference is explicit configuration, not an inferred universal ranking (ADR-003 + config schema).
- Dashboard must show global active/queued counts and per-node/model active capacity (ADR-014).
- Actor scheduler, session precedence, strategy-A streaming wait, queue limits, retry policy, admin security: ADR-005..ADR-011 in `DECISIONS.md`.

## Current phase result

- Deliverables completed:
  - Phase 0: repo discovered (empty new repo), toolchain confirmed (rustc 1.100.1 stable, macOS arm64), crate baseline built, checkpoint docs initialized, crate versions verified (ADR-013: serde_yaml_ng, not deprecated serde_yaml).
  - Phase 1: architecture frozen — ADR-001..ADR-014 written; requirement→module→acceptance mapping in `IMPLEMENTATION_PLAN.md`.
  - Phase 2: crate skeleton, validated YAML config (23 unit tests), OpenAI error taxonomy, CLI (--config/--check-config/--version), sample config, server skeleton with /healthz + graceful shutdown. fmt/clippy/test green; binary smoke-tested.
  - Phase 3: `src/backend.rs` (BackendClient: JSON chat + SSE byte passthrough, cancellation, header allowlist, error mapping), `src/monitor.rs` (health probe with backoff, failure/recovery thresholds, optional /slots + /metrics that never affect health, Prometheus parser), `src/testutil.rs` mock upstream helper. 14 new tests; total 37 passed.
  - Phase 4: `src/types.rs` (request state machine, SubmitEvent protocol, bounded activity ring), `src/scheduler/affinity.rs` (session-key precedence per ADR-006, normalization, keyed digest, TTL map), `src/scheduler/queue.rs` (bounded FIFO with priority + aging, per-session cap, deadline sweep), `src/scheduler/mod.rs` (single-owner actor: mpsc commands, atomic reservations, session gate, affinity, activity ring, shutdown drain; SubmitEvent channel: acceptance + terminal events per ADR-005/007). 30 new tests; total 67 passed. Deterministic concurrency tests prove: no double reservation under race, same-session serialization, queue recovery after node health change, cancel removal, bounded queue rejection (429 semantics), exactly-once reservation release, starvation-free aging, affinity as tie-breaker that never pins a busy backend.
- Verification run:
  - `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings` (0 warnings), `cargo test` → 67 passed, 0 failed — all OK; see WORK_LOG Session 3.
- Known gaps / blockers:
  - No reachable llama.cpp node right now (skill example IPs unresponsive, no local llama-server). Real-node smoke deferred to Phase 10 manual checklist; automated tests use mock upstreams.
  - reqwest 0.13 streaming verified at client level only; SSE edge cases (split frames, backpressure) land in Phase 6.

## Exact resume instructions

1. Read `docs/development/IMPLEMENTATION_PLAN.md` (phase table) and latest `WORK_LOG.md` entry.
2. Inspect `git status` and current diff.
3. Continue with Phase 5: profile selectors (`quality`, `balanced`, `throughput`) with synthetic node states and fake time; profile listing data for `/v1/models`; decision explanation for diagnostics. The Phase-4 selection hook is `select_backend()` in `src/scheduler/mod.rs` (currently rank+affinity+utilization); per-strategy scoring replaces it behind the same signature.

## Next action

`Phase 5: scheduler and profile policies (quality/balanced/throughput selectors, model listing, decision explanations).`

## Risks / assumptions to verify

- Exact deployed llama.cpp version and `/health`, `/slots`, `/metrics` behavior — verify on real node before handoff (Phase 10 checklist).
- Whether Hermes/OpenCode send a stable session/chat identifier; do not assume they do (assume NOT; affinity is opt-in via headers/metadata).
- Strategy-A queued-stream behavior with real clients (idle timeouts) — validate at Phase 6/10.
- Backend max parallel capacity and slot reporting vary by deployment; default `max_parallel` conservatively.