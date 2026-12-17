# Work log

Chronological, factual record. Never claim a command ran unless it actually ran.

## 2026-12-17 — Session 1 (Phases 0-1)

### Starting point
- Current phase: 0 — Repository discovery and baseline
- Git status: empty repo, branch `main`, no commits, only `.git/`
- Baseline: none

### Work performed
- Files inspected: repo dir (empty), skill references (architecture, openai-api-and-sse, llama-cpp-integration, ui-reference) and all templates.
- Files changed:
  - `cargo init --name llm-gateway` (src/main.rs, Cargo.toml)
  - `docs/development/*.md` initialized from skill templates, then PROJECT_STATE/IMPLEMENTATION_PLAN/DECISIONS filled in (Phase 0+1 freeze).
- Design/code changes: none yet (Phase 2 starts code).
- Environment checks:
  - `rustc --version` → 1.100.1; `cargo --version` → 1.100.1; macOS 27.2.1 arm64.
  - `cargo search` for tokio/axum/reqwest/serde_yaml/serde_yaml_ng/tokio-util/tower-http → versions recorded in ADR-013 and plan.
  - Probe `http://192.168.36.10-12:8080/health` and 127.0.0.1 → no response; `pgrep llama` → nothing. No reachable backend node at this time.

### Verification
- Command: `cargo build`
- Result: OK (Finished dev profile).
- Failed/skipped checks and reason: none.

### Decisions / deviations
- ADRs updated: ADR-001..004 accepted; ADR-005..014 added and accepted (actor scheduler, session precedence, strategy-A streaming, queue limits/defaults, retry policy, upstream allowlist, admin security, metrics, serde_yaml_ng, dashboard polling).
- Plan changes: repo-specific phase plan written into IMPLEMENTATION_PLAN.md.

### Remaining issues
- Blockers: none for coding; real llama.cpp node unreachable for live verification (deferred, mock-based testing per skill).
- Risks: llama-server endpoint schemas may differ from documented; verify on real node in Phase 10.

### Exact next action
- `Phase 2: Cargo.toml deps + src/config.rs (schema+validation) + CLI + examples/gateway.yaml + config unit tests; run fmt/clippy/test.`

## 2026-12-17 — Session 1 continued (Phase 2)

### Starting point
- Current phase: 2 — Rust skeleton + validated config
- Git status: clean after Phase 0-1 commit `605d3fd`

### Work performed
- Files changed:
  - `Cargo.toml`: deps added (tokio, axum 0.8, reqwest 0.13, serde, serde_json, serde_yaml_ng 0.10, tokio-util, tower-http, tracing, tracing-subscriber, clap, futures-util, bytes, url).
  - `src/config.rs`: full YAML schema (Raw* + validated types), validation collecting all errors, alias resolution, `routable_profiles()`; 23 unit tests.
  - `src/error.rs`: OpenAI error envelope + `GatewayError` taxonomy + retryable classification; 2 unit tests.
  - `src/main.rs`: CLI (`--config`, `--check-config`, `--version` via clap), config load/validate, axum skeleton with `/healthz`, 501 fallback, graceful shutdown (ctrl-c/SIGTERM + watch channel).
  - `examples/gateway.yaml`: 3 backends, 3 profiles, alias.
- Dependency fixes discovered by compiling: reqwest 0.13 renamed `rustls-tls` → `rustls`(+`rustls-native-certs`); tokio-util has no `sync` feature (CancellationToken is default).
- Bug found+fixed: `#[derive(Default)]` on Raw* structs produced empty/zero values for omitted config sections; replaced with manual Default impls mirroring serde field defaults.
- Temporary `#![allow(dead_code)]` in main.rs for phased build (config/error consumed in later phases); remove in Phase 10.

### Verification
- Commands: `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test`, binary smoke.
- Results: fmt OK; clippy OK (0 warnings); `cargo test` → 23 passed, 0 failed.
- Smoke: `--version` → `llm-gateway 0.1.0`; `--check-config -c examples/gateway.yaml` → `config OK: 3 backend(s), 3 profile(s), bind 127.0.0.1:8080`; empty config → all errors listed, exit 1; server start → `GET /healthz` → `ok`; `POST /v1/chat/completions` → 501 OpenAI-shaped error; `SIGTERM` → graceful stop (process exited, log drained).

### Decisions / deviations
- ADRs updated: none new (implementation followed ADR-008/011/013 defaults).
- Plan changes: none.

### Remaining issues
- Blockers: none.
- Risks: reqwest 0.13 streaming API to be verified in Phase 3/6 against docs (version is recent).

### Exact next action
- `Phase 3: src/backend.rs (upstream client, streaming, allowlist headers) + src/monitor.rs (health probe with backoff, optional slots/metrics) + mock upstream tests.`