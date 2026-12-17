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