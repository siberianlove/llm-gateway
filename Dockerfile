# syntax=docker/dockerfile:1

# llm-gateway - minimal multi-arch container image.
#
# Two stages:
#   1. builder: rust:alpine (musl) compiles a fully static release binary.
#      A stub-crate pass warms the dependency cache so source-only changes
#      do not recompile the dependency tree.
#   2. runtime: scratch + the static binary + CA certificates. No shell, no
#      package manager, no libc - the whole image is the gateway.
#
# Built natively per architecture in CI (no QEMU); see
# .github/workflows/docker.yml.

FROM rust:1-alpine AS builder
WORKDIR /src

# Dependency cache warm-up: build once against a stub main.rs so that
# source-only changes recompile only this crate, not the whole tree.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && printf 'fn main() {}\n' > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY . .
# Touch all sources: BuildKit copies with older mtimes than the stub build
# above, and cargo's mtime fingerprinting would otherwise skip the rebuild
# and ship the stub binary.
RUN find src -type f -exec touch {} + \
    && cargo build --release --locked \
    && mkdir -p /empty-tmp

FROM scratch

LABEL org.opencontainers.image.title="llm-gateway" \
      org.opencontainers.image.description="OpenAI-compatible gateway in front of multiple llama.cpp nodes" \
      org.opencontainers.image.source="https://github.com/siberianlove/llm-gateway" \
      org.opencontainers.image.licenses="MIT"

# CA bundle for outbound TLS (backend endpoints, GitHub release checks).
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /src/target/release/llm-gateway /llm-gateway
# Writable /tmp (scratch ships none; the self-update staging dir needs it).
COPY --from=builder --chmod=1777 /empty-tmp /tmp

# Unprivileged numeric user (scratch has no /etc/passwd; the gateway needs
# no root anywhere - config is mounted read-only, state is in memory).
USER 65534:65534

EXPOSE 8080

ENTRYPOINT ["/llm-gateway"]
CMD ["--config", "/etc/llm-gateway/gateway.yaml"]