# Rust LLM Gateway

A single-process, OpenAI-compatible gateway in front of multiple `llama.cpp`
(`llama-server`) nodes. Clients see one endpoint and a set of **model routing
profiles** (`quality` / `balanced` / `throughput`); the gateway owns a bounded
in-memory queue, soft per-chat node affinity, and a load/quality-aware
scheduler, then streams responses back with byte-for-byte SSE passthrough.

No Redis, no database, no message broker, no Kubernetes. One binary, one
config file, one process.

> **Honest scope:** this is **soft session affinity + load/quality-aware
> scheduling**. It is *not* "KV-cache aware" — a remembered backend is a hint,
> never a guarantee of a KV-cache hit.

## Build

Requires a stable Rust toolchain (developed on 1.100.x, edition 2024).

```sh
cargo build --release
# binary: target/release/llm-gateway
```

## Run

```sh
# 1. Validate the config without starting the server
./target/release/llm-gateway --check-config --config examples/gateway.yaml

# 2. Start the gateway
./target/release/llm-gateway --config examples/gateway.yaml
```

CLI flags:

| Flag | Meaning | Default |
| --- | --- | --- |
| `-c, --config <path>` | Path to the YAML configuration | `gateway.yaml` |
| `--check-config` | Validate the config and exit (no server) | off |
| `-V, --version` | Print version and exit | — |

Logging is controlled by `RUST_LOG` (default `info,llm_gateway=debug`):

```sh
RUST_LOG=info,llm_gateway=debug ./target/release/llm-gateway -c gateway.yaml
```

The server binds to `127.0.0.1:8080` by default (see `server.bind`). On
`SIGTERM`/`SIGINT` it drains gracefully within `server.shutdown_grace`
(default 30s): in-flight requests finish, the queued backlog is discarded.

## Docker

Minimal multi-arch images (`linux/amd64`, `linux/arm64`) are published to
GHCR on every `v*` tag - run the gateway with Docker, no install needed:

```sh
docker pull ghcr.io/siberianlove/llm-gateway:latest
```

The image is `scratch`-based: a static musl binary + CA certificates, no
shell, runs as unprivileged UID 65534, ~11 MB. Mount your config read-only;
the container's default config path is `/etc/llm-gateway/gateway.yaml`:

```yaml
# gateway.yaml - container posture:
server:
  bind: "0.0.0.0:8080"       # inside a container 127.0.0.1 is unreachable
admin:
  token_env: "LLM_GA...OKEN"
updates:
  enabled: false             # the image is the update unit, not self-update
```

```sh
docker run -d --name llm-gateway \
  -p 8080:8080 \
  -v "$PWD/gateway.yaml:/etc/llm-gateway/gateway.yaml:ro" \
  -e LLM_GATEWAY_ADMIN_TOKEN='***' \
  ghcr.io/siberianlove/llm-gateway:latest
```

A non-loopback bind requires an admin token (config validation rejects it
otherwise), so `/admin/*`, `/ui` and `/metrics` stay protected - pass the
token via the environment. Notes:

- Tags: `<version>` (e.g. `0.4.0`), `<major>.<minor>`, `latest` - published
  on `v*` tags only; pushes to `main` are build checks.
- Liveness: `GET /healthz` (the scratch image ships no shell for a Docker
  `HEALTHCHECK`).
- Args passed to `docker run` replace the default CMD - pass `-c` explicitly
  when overriding flags, e.g.
  `docker run ... ghcr.io/siberianlove/llm-gateway:latest --check-config -c /etc/llm-gateway/gateway.yaml`.

## Endpoints

| Path | Method | Auth | Purpose |
| --- | --- | --- | --- |
| `/v1/models` | GET | none | OpenAI model list: routing profiles + aliases |
| `/v1/chat/completions` | POST | none | Chat completions (streaming and non-streaming) |
| `/ui` | GET | shell public, data via `/admin/*` | Embedded dashboard (no external assets) |
| `/` | GET | shell public | Landing → dashboard |
| `/healthz` | GET | none | Liveness probe |
| `/admin/status` | GET | **bearer** | Read-only JSON snapshot (counts, nodes, queue, activity) |
| `/admin/config` | GET | **bearer** | Allowlisted, sanitized config dump (never renders the token) |
| `/metrics` | GET | **bearer** | Prometheus exposition |

### Authentication model

`/admin/*` and `/metrics` are protected by a bearer token:

- Token source, in precedence order: `admin.token` (YAML) → the environment
  variable named by `admin.token_env` (the example uses
  `LLM_GATEWAY_ADMIN_TOKEN`).
- `Bearer` scheme matching is case-insensitive; comparison is constant-time.
- **No token configured → admin/metrics are reachable only when `server.bind`
  is loopback.** A non-loopback bind without a token is rejected at config
  validation unless `admin.insecure_admin_exposure: true`.
- The dashboard shell (`/ui`, `/`) is public and carries no state; all data is
  fetched from the bearer-protected `/admin/*` endpoints. The dashboard stores
  the token in `sessionStorage`, never in the URL.

Recommended: keep the token in the environment, not in YAML.

```sh
export LLM_GATEWAY_ADMIN_TOKEN='***'
./target/release/llm-gateway -c gateway.yaml
```

## Configuration

See [`examples/gateway.yaml`](examples/gateway.yaml) for a complete annotated
example. Top-level sections:

```yaml
server:            # bind, request body limit, shutdown grace
admin:             # token / token_env / insecure_admin_exposure
defaults:          # queue + timeout defaults
session_header:    # optional explicit session header name
backends:          # llama-server nodes (id, endpoint, model, quant, rank, capacity, optional auth)
profiles:          # routing profiles (quality/balanced/throughput) + strategy
aliases:           # optional bare-name -> profile mapping
fullscreen:        # optional: pause/resume managed processes on fullscreen apps (ADR-028)
```

Backends may also carry a `process` block that makes the gateway own the
inference server's lifecycle (ADR-028, see below).

Key defaults (overridable):

| Setting | Default | Notes |
| --- | --- | --- |
| `server.bind` | `127.0.0.1:8080` | loopback by default |
| `server.request_body_limit_bytes` | `32 MiB` | oversized bodies → HTTP 413 |
| `server.shutdown_grace` | `30s` | graceful drain window |
| `defaults.max_queued` | `64` | bounded queue; full → 429 + `Retry-After` |
| `defaults.queue_wait_timeout` | `300s` | max time a request may wait in queue |
| `defaults.total_request_timeout` | `1800s` | absolute per-request deadline |
| `defaults.max_per_session_pending` | `8` | per-session cap; exceeded → 429 |
| `backends[].max_parallel` | `1` | concurrent reservations per node |
| `backends[].health.probe_interval` | `10s` | health probe cadence |
| `backends[].health.probe_timeout` | `5s` | per-probe timeout |
| `backends[].health.failure_threshold` | `3` | consecutive failures → unavailable |
| `backends[].health.recovery_threshold` | `1` | consecutive successes → healthy |
| `profiles[].wait_for_better_model_ms` | `60000` | quality wait budget before fallback |
| `fullscreen.enabled` | `false` | fullscreen pause/resume of managed processes (ADR-028) |
| `fullscreen.poll_interval_ms` | `500` | detection cadence (floor 100) |
| `fullscreen.stable_secs` | `3` | debounce for both pause and resume |
| `backends[].process.on_stop` | `drain` | fate of unfinished requests when stopping (ADR-028) |
| `backends[].process.stop_timeout_secs` | `10` | SIGTERM -> SIGKILL escalation window (unix) |
| `backends[].process.drain_timeout_secs` | `60` | max wait for in-flight requests (`drain` policy) |

### Backend authentication

Backends can require an `Authorization` header (reverse proxies, gated
inference endpoints). Per backend:

```yaml
backends:
  - id: secure-node
    endpoint: "https://inference.example.com"
    authorization_env: "SECURE_NODE_AUTH"   # preferred: secret stays in the env
    # authorization: "Bearer <token>"       # literal wins if both are set; discouraged
```

- The value is sent **verbatim** as the `Authorization` header on every
  upstream request for that backend: health probe, `/slots`, `/metrics`, and
  chat completions (stream + non-stream).
- Resolution precedence mirrors `admin.token`: YAML literal wins, the
  environment variable named by `authorization_env` is the fallback.
- The value is never logged and never rendered by `/admin/config` (only a
  boolean `authorization_configured` flag is exposed there).
- Values containing ASCII control characters are rejected at config
  validation (header-injection defence).

Recommended: keep the secret in the environment, not in YAML.

```sh
export SECURE_NODE_AUTH='***'
./target/release/llm-gateway -c gateway.yaml
```

### Managed local processes (ADR-028)

A backend can declare a `process` block, and then the gateway starts, stops
and restarts the inference server itself (`llama-server`, Strata, omlx, or
anything else that speaks an OpenAI-compatible API). This replaces external
wrapper scripts (llama-swap + a fullscreen killer) for the local case. The
command can be written two mutually exclusive ways: a verbatim `command` +
`args` argv list, or the llama-swap-compatible `cmd` string.

```yaml
backends:
  - id: local-qwen
    endpoint: "http://127.0.0.1:8081"
    health:
      path: "/health"          # readiness = your server's health endpoint
    process:
      command: "llama-server"  # passed verbatim, no expansion
      args: ["-m", "models/qwen4.gguf", "--port", "8081", "-c", "16384"]
      env:                     # values may be secrets; never rendered anywhere
        HF_TOKEN: "***"
      autostart: true          # start with the gateway
      on_stop: drain           # drain | redirect | drop (see below)
      drain_timeout_secs: 60   # max wait for in-flight requests (drain)
      stop_timeout_secs: 10    # SIGTERM -> SIGKILL escalation (unix)
      restart_on_crash: true   # restart crashes (with a fast-exit guard)

fullscreen:
  enabled: true
  poll_interval_ms: 500
  stable_secs: 3               # pause AND resume debounce
  exclude_processes: ["explorer", "chrome", "vlc"]   # never count as a game
```

The llama-swap-compatible `cmd` form writes the whole command line as one
string (YAML block scalars like `cmd: |` work):

```yaml
    process:
      cmd: |
        "/opt/llama.cpp/llama-server" --port ${PORT}
        -hf unsloth/Qwen4-35B-A3B-GGUF:UD-IQ3_XXS
        --lookup-cache-dynamic "$HOME/Library/Application Support/LLM/ngram.bin"
      env:                 # ${PORT} is NOT auto-assigned (unlike llama-swap):
        PORT: "8081"       # the backend endpoint is explicit config, so a
                           # referenced variable must be defined here (or in
                           # the gateway environment) or startup fails.
```

`cmd` is split into argv by a quote-aware tokenizer, **not a shell**:
whitespace separates words, `'...'` is literal, `"..."` expands `$VAR` /
`${VAR}` (block `env` first, then the gateway environment), unix `\` escapes
the next character. Shell metacharacters (`;`, `|`, `&&`, `$()`, `>`) are
ordinary characters and never execute anything. Expanded text is never
re-split, so a quoted value with spaces stays one argument. An undefined
variable fails `--check-config`/startup naming the variable (never its
value). `command` + `args` and `cmd` are mutually exclusive; `cmd` is
treated like `command` + `args` for secrecy (never rendered). Note that
expanded values end up in the child's argv, which local users can see via
`ps` - keep real secrets in the `env:` block (inherited environment) or in
the gateway environment instead.

- **`on_stop` - the fate of unfinished requests when a stop is triggered**
  (fullscreen pause, shutdown):
  - `drain` (default): in-flight requests run to completion (bounded by
    `drain_timeout_secs`); queued requests keep waiting and reroute to
    another eligible backend when one appears.
  - `redirect`: like `drain`, but queued requests of a profile with **no**
    other eligible backend fail fast with 503 instead of waiting.
  - `drop`: every queued request for that backend fails immediately with
    503 `backend_suspended` + `Retry-After`; the stop is immediate.
  Requests already streaming are never moved once bytes are committed
  (single-retry policy, ADR-009).
- **Suspended ≠ down.** A suspended backend is never dispatched to; while
  *every* target of a profile is suspended, new requests fast-fail with 503
  `backend_suspended` + `Retry-After: 30`.
- **Platform detection:** Windows (EnumWindows + monitor geometry) and
  macOS (CoreGraphics) natively; Linux via X11 behind the `fullscreen-x11`
  build feature (best-effort; Wayland is not covered).
- **Graceful stops:** on unix the child runs in its own process group and
  receives SIGTERM (SIGKILL after `stop_timeout_secs`); on Windows the
  child is killed immediately. On gateway shutdown managed processes are
  stopped (with their `on_stop` policy) before the server finishes draining.
- **Secrets:** `env` values and `args` are never logged, never rendered by
  `/admin/config`, and not shown on the dashboard (the command path is).
- **Containers:** the ADR-027 image has no shell or inference binaries -
  `process` blocks are for bare-metal/VM hosts; inside a container keep
  backends external.

### Quality ranking is user-controlled

The gateway never infers that one quantization (FP8, Q4_K_M, Q4_K_XL, …) is
universally better. Each backend carries an explicit `quality_rank`
(**lower number = preferred**) that you assign. Profiles then select among
their targets using that ranking under one of three strategies:

- `quality` — honor the rank order; wait up to `wait_for_better_model_ms` for
  a better-ranked node, then fall back to the best free slot.
- `balanced` — composite score across quality and free capacity.
- `throughput` — maximize free capacity above a floor.

## Session affinity

Affinity is **soft and opt-in**. A request can be tagged with a session via
`server.session_header`, or the standard `X-Session-ID` / `X-Chat-ID` /
`X-Conversation-ID` headers, or `metadata.session_id` in the body. The session
id is normalized (and hashed before it is ever logged). The last successful
backend for a session is remembered as a *tie-breaker* — it is never a hard
pin, and a chat may move to another backend when its usual one is busy or
down. Requests without a session id get no affinity and no per-session
serialization.

## Limitations (read before deploying)

- **In-memory state.** The queue, session affinity, and counters live only in
  process memory. A restart loses the pending queue and affinity. This is a
  deliberate trade-off (no external store); do not run multiple gateway
  replicas behind a load balancer expecting shared state.
- **Same-origin only (no CORS).** The gateway serves no CORS headers. The
  dashboard and API are meant to be reached from one origin; server-side
  clients (Hermes, OpenCode, curl) are unaffected. If you need a cross-origin
  or TLS front door, put a reverse proxy you control in front.
- **Single retry, connect-level only.** A failed connect is retried once onto a
  different backend before any response bytes are committed. This is not a
  general retry policy.
- **Supported surface.** Only the OpenAI-compatible endpoints listed above are
  implemented. Other `/v1/*` paths return a `501` stub.
- **Managed processes (ADR-028).** Windows stops are immediate kills (no
  graceful console termination exists there); Linux fullscreen detection is
  X11-only and best-effort (Wayland sessions get none - the `fullscreen-x11`
  feature must also be enabled at build time); the self-update handoff
  (ADR-026) kills managed children without drain; the container image ships
  no inference binaries, so `process` blocks do not apply there.

## CI

GitHub Actions (`.github/workflows/ci.yml`) runs `cargo fmt --check`,
`cargo clippy --all-targets --all-features -- -D warnings`, and the full test
suite on every push/PR across the supported platform matrix:

| Platform | Arch | Runner |
| --- | --- | --- |
| Linux | x64 | `ubuntu-latest` |
| Linux | arm64 | `ubuntu-24.04-arm` |
| macOS | arm64 | `macos-latest` |
| macOS | x64 (Intel) | `macos-15-intel` |
| Windows | x64 | `windows-latest` |
| Windows | arm64 | `windows-11-arm` |

Plus a `cargo build --release --locked` job (LTO release build) on Linux x64.

## Releases

Pushing a `v*` tag runs `.github/workflows/release.yml`: it builds the
release binary (LTO, `--locked`) for all six platforms above and attaches
the archives plus a `SHA256SUMS.txt` to a GitHub Release:

| Artifact | Contents |
| --- | --- |
| `llm-gateway-linux-x86_64.tar.gz` | `llm-gateway` binary (Linux x64) |
| `llm-gateway-linux-aarch64.tar.gz` | `llm-gateway` binary (Linux arm64) |
| `llm-gateway-macos-x86_64.tar.gz` | `llm-gateway` binary (macOS Intel) |
| `llm-gateway-macos-aarch64.tar.gz` | `llm-gateway` binary (macOS arm64) |
| `llm-gateway-windows-x86_64.zip` | `llm-gateway.exe` (Windows x64) |
| `llm-gateway-windows-aarch64.zip` | `llm-gateway.exe` (Windows arm64) |

Releases: <https://github.com/siberianlove/llm-gateway/releases>. Binaries
are unsigned (no notarization/codesigning); verify against `SHA256SUMS.txt`.

The same `v*` tag also runs `.github/workflows/docker.yml`, publishing the
minimal multi-arch container image to GHCR (see [Docker](#docker)).

## Project status & checkpoints

This project is developed against a checkpoint protocol. The authoritative,
up-to-date records live in [`docs/development/`](docs/development/):

- `PROJECT_STATE.md` — current phase, status, exact resume instructions.
- `IMPLEMENTATION_PLAN.md` — phase table and requirement→module mapping.
- `DECISIONS.md` — ADR-001…ADR-027 (architecture and security decisions).
- `WORK_LOG.md` — per-session work log.
- `TEST_MATRIX.md` — requirement→test coverage.
- `ACCEPTANCE.md` — acceptance checklist.

Read `PROJECT_STATE.md` first if you are resuming work.

## License / authoring

Internal project. Developed with an AI coding agent; see the checkpoint docs
for the decision trail behind every design choice.