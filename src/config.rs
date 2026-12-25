//! YAML configuration schema, validation, and resolved runtime config.
//!
//! Raw types are parsed leniently (serde defaults), then `validate()` produces
//! the runtime `GatewayConfig` with all defaults resolved and cross-references
//! checked. All validation errors are collected and reported together.

use std::collections::HashMap;
use std::fmt;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use url::Url;

pub const DEFAULT_BIND: &str = "127.0.0.1:8080";
pub const DEFAULT_MAX_QUEUED: usize = 64;
pub const DEFAULT_QUEUE_WAIT_TIMEOUT_SECS: u64 = 300;
pub const DEFAULT_TOTAL_REQUEST_TIMEOUT_SECS: u64 = 1800;
pub const DEFAULT_MAX_PER_SESSION_PENDING: usize = 8;
pub const DEFAULT_BODY_LIMIT_BYTES: u64 = 32 * 1024 * 1024;
pub const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 30;
pub const DEFAULT_WAIT_FOR_BETTER_MODEL_MS: u64 = 60_000;
pub const DEFAULT_PROBE_INTERVAL_SECS: u64 = 10;
pub const DEFAULT_PROBE_TIMEOUT_SECS: u64 = 5;
pub const DEFAULT_FAILURE_THRESHOLD: u32 = 3;
pub const DEFAULT_RECOVERY_THRESHOLD: u32 = 1;
pub const DEFAULT_MAX_PARALLEL: u32 = 1;
/// Default GitHub repository the self-update check queries (ADR-026).
pub const DEFAULT_UPDATE_REPO: &str = "siberianlove/llm-gateway";
/// Default interval between update checks (6h): a check is a single HTTPS
/// GET to the GitHub Releases API, so the default is generous.
pub const DEFAULT_UPDATE_CHECK_INTERVAL_SECS: u64 = 21600;
/// Floor for `updates.check_interval_secs`: even the most update-hungry
/// setup should not hit the GitHub API faster than once a minute.
pub const MIN_UPDATE_CHECK_INTERVAL_SECS: u64 = 60;

pub type BackendId = String;
pub type ProfileId = String;

/// `max_parallel` capacity setting (ADR-025). A backend's scheduling capacity
/// is either a fixed number of slots or `auto`, resolved from the backend's
/// last `/slots` observation. `auto` is an explicit opt-in: capacity is never
/// inferred silently (the ADR-021 `multimodal` precedent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaxParallel {
    /// A fixed capacity ceiling; validated `>= 1`.
    Fixed(u32),
    /// Resolve capacity from the last observed `/slots` total; falls back to
    /// 1 when no valid observation exists (ADR-022: no data is not a fault).
    Auto,
}

impl MaxParallel {
    /// Resolved capacity for scheduling and display: `Fixed(n) => n`,
    /// `Auto => observed_total.unwrap_or(1)`. `observed_total` is the last
    /// `/slots` array length, or `None` when no valid observation exists.
    pub fn resolve(self, observed_total: Option<usize>) -> usize {
        match self {
            MaxParallel::Fixed(n) => n as usize,
            MaxParallel::Auto => observed_total.unwrap_or(1),
        }
    }
}

impl Serialize for MaxParallel {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            MaxParallel::Fixed(n) => serializer.serialize_u32(*n),
            MaxParallel::Auto => serializer.serialize_str("auto"),
        }
    }
}

impl<'de> Deserialize<'de> for MaxParallel {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Fixed(u32),
            Word(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Fixed(n) => Ok(MaxParallel::Fixed(n)),
            Raw::Word(w) if w == "auto" => Ok(MaxParallel::Auto),
            Raw::Word(w) => Err(serde::de::Error::custom(format!(
                "max_parallel must be a positive integer or 'auto', got '{w}'"
            ))),
        }
    }
}

/// Routing strategy of a profile. Semantics frozen in ADR (see DECISIONS.md
/// and IMPLEMENTATION_PLAN.md phase 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Strategy {
    Quality,
    Balanced,
    Throughput,
}

impl fmt::Display for Strategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Strategy::Quality => "quality",
            Strategy::Balanced => "balanced",
            Strategy::Throughput => "throughput",
        };
        f.write_str(s)
    }
}

// ---------------------------------------------------------------------------
// Raw (serde) types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawServer {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_body_limit")]
    pub request_body_limit_bytes: u64,
    #[serde(default = "default_shutdown_grace")]
    pub shutdown_grace_secs: u64,
}

// Manual Default mirroring the serde field defaults (derive(Default) would
// produce empty/zero values for omitted sections).
impl Default for RawServer {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            request_body_limit_bytes: default_body_limit(),
            shutdown_grace_secs: default_shutdown_grace(),
        }
    }
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RawAdmin {
    #[serde(default)]
    pub token: Option<String>,
    /// Name of an environment variable carrying the admin token (used when
    /// `token` is not set in YAML; skill example: `LLM_GATEWAY_ADMIN_TOKEN`).
    #[serde(default)]
    pub token_env: Option<String>,
    #[serde(default)]
    pub insecure_admin_exposure: bool,
}

/// Resolve a secret that may come from YAML or an environment variable:
/// the YAML value wins; otherwise read the environment variable named by
/// `*_env`. Shared by `admin.token` and per-backend `authorization`
/// (ADR-019). Pure function for testability (no direct env access inside).
fn resolve_secret(
    yaml_value: Option<&str>,
    env_name: Option<&str>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let t = yaml_value.map(str::trim).filter(|t| !t.is_empty());
    if let Some(t) = t {
        return Some(t.to_string());
    }
    let name = env_name.map(str::trim).filter(|n| !n.is_empty())?;
    lookup(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawDefaults {
    #[serde(default = "default_max_queued")]
    pub max_queued: usize,
    #[serde(default = "default_queue_timeout")]
    pub queue_wait_timeout_secs: u64,
    #[serde(default = "default_total_timeout")]
    pub total_request_timeout_secs: u64,
    #[serde(default = "default_per_session_pending")]
    pub max_per_session_pending: usize,
}

impl Default for RawDefaults {
    fn default() -> Self {
        Self {
            max_queued: default_max_queued(),
            queue_wait_timeout_secs: default_queue_timeout(),
            total_request_timeout_secs: default_total_timeout(),
            max_per_session_pending: default_per_session_pending(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawHealth {
    #[serde(default = "default_health_path")]
    pub path: String,
    #[serde(default = "default_probe_interval")]
    pub probe_interval_secs: u64,
    #[serde(default = "default_probe_timeout")]
    pub probe_timeout_secs: u64,
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_recovery_threshold")]
    pub recovery_threshold: u32,
}

impl Default for RawHealth {
    fn default() -> Self {
        Self {
            path: default_health_path(),
            probe_interval_secs: default_probe_interval(),
            probe_timeout_secs: default_probe_timeout(),
            failure_threshold: default_failure_threshold(),
            recovery_threshold: default_recovery_threshold(),
        }
    }
}

/// One address of a backend (ADR-023). Either a plain URL string or a
/// mapping with a per-address `Authorization` override. The position in
/// the `endpoints` list is the priority: index 0 is used first.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum RawEndpoint {
    Plain(String),
    Detailed {
        url: String,
        /// Per-address `Authorization` override (ADR-019/ADR-023): wins
        /// over the backend-level value for this address only.
        #[serde(default)]
        authorization: Option<String>,
        /// Env-var fallback for the per-address override.
        #[serde(default)]
        authorization_env: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawBackend {
    pub id: String,
    /// Single-address form (legacy): equivalent to a one-entry `endpoints`
    /// list. Mutually exclusive with `endpoints` (ADR-023).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Ordered address list (ADR-023): first entry = highest priority. The
    /// gateway always uses the first healthy address and fails over to the
    /// next address on a connection-level failure, before any bytes reach
    /// the client.
    #[serde(default)]
    pub endpoints: Vec<RawEndpoint>,
    #[serde(default)]
    pub model_family: Option<String>,
    /// Value sent upstream as the `model` field. Defaults to model_family.
    #[serde(default)]
    pub backend_model: Option<String>,
    #[serde(default)]
    pub quantization: Option<String>,
    /// User-defined quality rank; smaller = more preferred. Required: the
    /// ranking must be explicit, never inferred (skill requirement 3).
    pub quality_rank: u32,
    #[serde(default = "default_max_parallel")]
    pub max_parallel: MaxParallel,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub health: RawHealth,
    #[serde(default = "default_slots_path")]
    pub slots_path: Option<String>,
    #[serde(default = "default_metrics_path")]
    pub metrics_path: Option<String>,
    /// ADR-020: opt-in `/slots` capacity ceiling. When true, this backend's
    /// `/slots` observation can only *reduce* dispatchable capacity (never
    /// increase it); reservations remain the source of truth. Default off.
    #[serde(default)]
    pub use_slots_for_capacity: bool,
    /// ADR-024: opt-in pre-dispatch occupancy check. When true, the gateway
    /// re-reads this backend's `/slots` immediately before sending a request
    /// to it; a backend busy with work that is not the gateway's own is not
    /// used — the assignment is yielded and the request re-queued avoiding
    /// this backend. Closes the `probe_interval_secs` staleness window at
    /// dispatch time. Fail-open: any check failure dispatches as usual.
    /// Requires `slots_path` and `use_slots_for_capacity` (the fresh
    /// observation is fed back into the capacity policy, which is what
    /// prevents yield/re-queue cycles when every backend is busy).
    /// Default off.
    #[serde(default)]
    pub check_slots_before_dispatch: bool,
    /// When false, the periodic monitor does not poll this backend's
    /// `/slots`: only health and `/metrics` are probed on the interval.
    /// Useful when the backend unloads idle models by TTL (e.g.
    /// llama-swap): an interval `/slots` probe would autoload the model on
    /// every probe and defeat the TTL. Dispatch-time reads
    /// (`check_slots_before_dispatch`) are unaffected — they fire only
    /// when a request is actually routed, so an idle model stays unloaded.
    /// With this off (and no dispatch-time check), slot observations never
    /// appear: the capacity ceiling falls back to `max_parallel` and the
    /// dashboard shows no occupancy (ADR-022: missing never fabricates).
    /// Default on.
    #[serde(default = "default_true")]
    pub probe_slots_interval: bool,
    /// ADR-021: multimodal capability declaration. `None` (unset) = no
    /// restriction — image requests may route here. `Some(false)` marks a
    /// text-only backend: image requests are never routed to it. `Some(true)`
    /// is an explicit declaration (same effect as unset). Capability is
    /// operator-declared, never inferred: no standard llama.cpp endpoint
    /// exposes it (skill requirement 3, applied to modality).
    #[serde(default)]
    pub multimodal: Option<bool>,
    /// Verbatim `Authorization` header value sent to this backend (ADR-019).
    /// A literal is supported for convenience; prefer `authorization_env`
    /// so the secret stays out of the YAML file.
    #[serde(default)]
    pub authorization: Option<String>,
    /// Name of an environment variable holding the `Authorization` header
    /// value, used when `authorization` is unset (same precedence as
    /// `admin.token`: YAML wins, env is the fallback).
    #[serde(default)]
    pub authorization_env: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawProfile {
    pub id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub strategy: Strategy,
    pub targets: Vec<String>,
    /// Quality floor: deployments with quality_rank greater than this are
    /// never selected by this profile. None = no floor.
    #[serde(default)]
    pub max_rank: Option<u32>,
    #[serde(default = "default_wait_better")]
    pub wait_for_better_model_ms: u64,
    /// Bounded queue priority tie-breaker; aging prevents starvation.
    #[serde(default)]
    pub queue_priority: i32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawConfig {
    #[serde(default)]
    pub server: RawServer,
    #[serde(default)]
    pub admin: RawAdmin,
    #[serde(default)]
    pub defaults: RawDefaults,
    /// Optional custom header name carrying the session/chat id (ADR-006).
    #[serde(default)]
    pub session_header: Option<String>,
    #[serde(default)]
    pub backends: Vec<RawBackend>,
    #[serde(default)]
    pub profiles: Vec<RawProfile>,
    /// Optional alias -> profile id mapping (e.g. unsuffixed default model).
    #[serde(default)]
    pub aliases: HashMap<String, String>,
    /// Self-update check config (ADR-026); defaults when absent.
    #[serde(default)]
    pub updates: RawUpdates,
}

/// Raw `updates` section (ADR-026: self-update check config).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawUpdates {
    /// Master switch; `false` disables checks and every update endpoint.
    #[serde(default = "default_updates_enabled")]
    pub enabled: bool,
    /// GitHub repository to query, as `owner/name`.
    #[serde(default = "default_updates_repo")]
    pub repo: String,
    /// Interval between update checks, in seconds.
    #[serde(default = "default_updates_check_interval_secs")]
    pub check_interval_secs: u64,
}

impl Default for RawUpdates {
    fn default() -> Self {
        Self {
            enabled: default_updates_enabled(),
            repo: default_updates_repo(),
            check_interval_secs: default_updates_check_interval_secs(),
        }
    }
}

fn default_updates_enabled() -> bool {
    true
}
fn default_updates_repo() -> String {
    DEFAULT_UPDATE_REPO.to_string()
}
fn default_updates_check_interval_secs() -> u64 {
    DEFAULT_UPDATE_CHECK_INTERVAL_SECS
}

fn default_bind() -> String {
    DEFAULT_BIND.to_string()
}
fn default_body_limit() -> u64 {
    DEFAULT_BODY_LIMIT_BYTES
}
fn default_shutdown_grace() -> u64 {
    DEFAULT_SHUTDOWN_GRACE_SECS
}
fn default_max_queued() -> usize {
    DEFAULT_MAX_QUEUED
}
fn default_queue_timeout() -> u64 {
    DEFAULT_QUEUE_WAIT_TIMEOUT_SECS
}
fn default_total_timeout() -> u64 {
    DEFAULT_TOTAL_REQUEST_TIMEOUT_SECS
}
fn default_per_session_pending() -> usize {
    DEFAULT_MAX_PER_SESSION_PENDING
}
fn default_health_path() -> String {
    "/health".to_string()
}
fn default_probe_interval() -> u64 {
    DEFAULT_PROBE_INTERVAL_SECS
}
fn default_probe_timeout() -> u64 {
    DEFAULT_PROBE_TIMEOUT_SECS
}
fn default_failure_threshold() -> u32 {
    DEFAULT_FAILURE_THRESHOLD
}
fn default_recovery_threshold() -> u32 {
    DEFAULT_RECOVERY_THRESHOLD
}
fn default_max_parallel() -> MaxParallel {
    MaxParallel::Fixed(DEFAULT_MAX_PARALLEL)
}
fn default_true() -> bool {
    true
}
fn default_slots_path() -> Option<String> {
    Some("/slots".to_string())
}
fn default_metrics_path() -> Option<String> {
    Some("/metrics".to_string())
}
fn default_wait_better() -> u64 {
    DEFAULT_WAIT_FOR_BETTER_MODEL_MS
}

// ---------------------------------------------------------------------------
// Validated runtime types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct HealthConfig {
    pub path: String,
    pub probe_interval: Duration,
    pub probe_timeout: Duration,
    pub failure_threshold: u32,
    pub recovery_threshold: u32,
}

/// One validated address of a backend (ADR-023). `authorization` is the
/// *effective* value: the per-address override when configured, otherwise
/// the backend-level value (ADR-019 inheritance). Never logged, never
/// rendered by `/admin/config` (only a boolean flag is exposed there).
#[derive(Debug, Clone)]
pub struct EndpointConfig {
    pub url: Url,
    pub authorization: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BackendConfig {
    pub id: BackendId,
    /// Ordered addresses; index 0 = highest priority (ADR-023). Always
    /// non-empty — validation rejects a backend without addresses.
    pub endpoints: Vec<EndpointConfig>,
    pub model_family: Option<String>,
    pub backend_model: String,
    pub quantization: Option<String>,
    pub quality_rank: u32,
    pub max_parallel: MaxParallel,
    pub enabled: bool,
    pub health: HealthConfig,
    pub slots_path: Option<String>,
    pub metrics_path: Option<String>,
    /// ADR-020: `/slots` capacity-ceiling opt-in (default off). See RawBackend.
    pub use_slots_for_capacity: bool,
    /// ADR-024: pre-dispatch occupancy check opt-in (default off). See RawBackend.
    pub check_slots_before_dispatch: bool,
    /// Interval `/slots` polling opt-out (default on). See RawBackend:
    /// `false` keeps TTL-unloaded models unloaded (the interval probe
    /// would autoload them); dispatch-time reads are unaffected.
    pub probe_slots_interval: bool,
    /// ADR-021: multimodal capability (`None` = unrestricted). See RawBackend.
    pub multimodal: Option<bool>,
}

impl BackendConfig {
    /// Base URL of the address at `idx` (trailing slashes trimmed).
    pub fn base_url_at(&self, idx: usize) -> String {
        let mut s = self.endpoints[idx].url.as_str().to_string();
        while s.ends_with('/') {
            s.pop();
        }
        s
    }

    /// Base URL of the highest-priority address (index 0).
    pub fn base_url(&self) -> String {
        self.base_url_at(0)
    }

    /// Number of configured addresses (>= 1 after validation).
    pub fn endpoint_count(&self) -> usize {
        self.endpoints.len()
    }

    /// Effective `Authorization` value for the address at `idx`
    /// (ADR-019/ADR-023). Never logged.
    pub fn auth_at(&self, idx: usize) -> Option<&str> {
        self.endpoints
            .get(idx)
            .and_then(|e| e.authorization.as_deref())
    }
}

#[derive(Debug, Clone)]
pub struct ProfileConfig {
    pub id: ProfileId,
    pub display_name: String,
    pub strategy: Strategy,
    pub targets: Vec<BackendId>,
    pub max_rank: Option<u32>,
    pub wait_for_better_model_ms: u64,
    pub queue_priority: i32,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: SocketAddr,
    pub request_body_limit_bytes: u64,
    pub shutdown_grace: Duration,
}

#[derive(Debug, Clone)]
pub struct AdminConfig {
    pub token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DefaultsConfig {
    pub max_queued: usize,
    pub queue_wait_timeout: Duration,
    pub total_request_timeout: Duration,
    pub max_per_session_pending: usize,
}

/// Runtime self-update config (ADR-026): a check is a single HTTPS GET to
/// the GitHub Releases API per interval; downloads and installs are only
/// ever explicit operator actions from the dashboard - never automatic.
#[derive(Debug, Clone)]
pub struct UpdatesConfig {
    pub enabled: bool,
    pub repo: String,
    pub check_interval: Duration,
}

impl Default for UpdatesConfig {
    fn default() -> Self {
        Self {
            enabled: default_updates_enabled(),
            repo: default_updates_repo(),
            check_interval: Duration::from_secs(DEFAULT_UPDATE_CHECK_INTERVAL_SECS),
        }
    }
}

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub server: ServerConfig,
    pub admin: AdminConfig,
    pub defaults: DefaultsConfig,
    pub session_header: Option<String>,
    pub backends: Vec<BackendConfig>,
    pub profiles: Vec<ProfileConfig>,
    pub aliases: HashMap<String, ProfileId>,
    /// Self-update check config (ADR-026).
    pub updates: UpdatesConfig,
}

impl GatewayConfig {
    /// Resolve a client-supplied model id (profile id or alias) to a profile.
    pub fn resolve_profile(&self, model: &str) -> Option<&ProfileConfig> {
        if let Some(p) = self.profiles.iter().find(|p| p.id == model) {
            return Some(p);
        }
        let target = self.aliases.get(model)?;
        self.profiles.iter().find(|p| &p.id == target)
    }

    pub fn backend(&self, id: &str) -> Option<&BackendConfig> {
        self.backends.iter().find(|b| b.id == id)
    }

    /// Profile ids that are actually routable: at least one enabled target.
    pub fn routable_profiles(&self) -> Vec<&ProfileConfig> {
        self.profiles
            .iter()
            .filter(|p| {
                p.targets
                    .iter()
                    .any(|t| self.backend(t).map(|b| b.enabled).unwrap_or(false))
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Loading and validation
// ---------------------------------------------------------------------------

impl RawConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read config {}: {}", path.display(), e))?;
        serde_yaml_ng::from_str(&text)
            .map_err(|e| format!("invalid YAML in {}: {}", path.display(), e))
    }

    pub fn validate(self) -> Result<GatewayConfig, Vec<String>> {
        let mut errors: Vec<String> = Vec::new();

        if self.backends.is_empty() {
            errors.push("backends: at least one backend deployment is required".into());
        }

        // --- backends ---
        let mut backend_ids: Vec<&str> = Vec::new();
        let mut backends = Vec::new();
        for (i, rb) in self.backends.iter().enumerate() {
            let ctx = format!("backends[{i}] ({})", rb.id);
            if rb.id.trim().is_empty() {
                errors.push(format!("{ctx}: id must not be empty"));
                continue;
            }
            if backend_ids.contains(&rb.id.as_str()) {
                errors.push(format!("{ctx}: duplicate backend id '{}'", rb.id));
                continue;
            }
            backend_ids.push(&rb.id);

            // ADR-023: resolve the address list. The legacy single
            // `endpoint` and the ordered `endpoints` list are mutually
            // exclusive; a backend must have at least one address.
            if rb.endpoint.is_some() && !rb.endpoints.is_empty() {
                errors.push(format!(
                    "{ctx}: use either 'endpoint' or 'endpoints', not both"
                ));
                continue;
            }
            let raw_endpoints: Vec<(&str, Option<&str>, Option<&str>)> =
                match (rb.endpoint.as_deref(), rb.endpoints.as_slice()) {
                    (Some(url), _) => vec![(url, None, None)],
                    (None, eps) if !eps.is_empty() => eps
                        .iter()
                        .map(|e| match e {
                            RawEndpoint::Plain(s) => (s.as_str(), None, None),
                            RawEndpoint::Detailed {
                                url,
                                authorization,
                                authorization_env,
                            } => (
                                url.as_str(),
                                authorization.as_deref(),
                                authorization_env.as_deref(),
                            ),
                        })
                        .collect(),
                    (None, _) => {
                        errors.push(format!(
                            "{ctx}: at least one address is required ('endpoint' or 'endpoints')"
                        ));
                        continue;
                    }
                };
            match rb.max_parallel {
                MaxParallel::Fixed(n) if n < 1 => {
                    errors.push(format!("{ctx}: max_parallel must be >= 1"));
                }
                MaxParallel::Auto if rb.slots_path.is_none() => {
                    errors.push(format!("{ctx}: max_parallel: auto requires slots_path"));
                }
                _ => {}
            }
            if rb.health.probe_interval_secs < 1 {
                errors.push(format!("{ctx}: health.probe_interval_secs must be >= 1"));
            }
            if rb.health.probe_timeout_secs < 1 {
                errors.push(format!("{ctx}: health.probe_timeout_secs must be >= 1"));
            }
            if rb.health.failure_threshold < 1 {
                errors.push(format!("{ctx}: health.failure_threshold must be >= 1"));
            }
            if rb.health.recovery_threshold < 1 {
                errors.push(format!("{ctx}: health.recovery_threshold must be >= 1"));
            }
            if rb.health.path.trim().is_empty() || !rb.health.path.starts_with('/') {
                errors.push(format!("{ctx}: health.path must be an absolute path"));
            }
            for (name, p) in [
                ("slots_path", rb.slots_path.as_deref()),
                ("metrics_path", rb.metrics_path.as_deref()),
            ] {
                if p.is_some_and(|p| !p.starts_with('/')) {
                    errors.push(format!("{ctx}: {name} must be an absolute path"));
                }
            }

            // ADR-024: the pre-dispatch occupancy check needs both the slot
            // endpoint and the capacity policy that consumes the fed-back
            // observation (without it, yields could cycle when every
            // backend is busy).
            if rb.check_slots_before_dispatch {
                if rb.slots_path.is_none() {
                    errors.push(format!(
                        "{ctx}: check_slots_before_dispatch requires slots_path"
                    ));
                }
                if !rb.use_slots_for_capacity {
                    errors.push(format!(
                        "{ctx}: check_slots_before_dispatch requires use_slots_for_capacity"
                    ));
                }
            }

            let backend_model = rb
                .backend_model
                .clone()
                .or_else(|| rb.model_family.clone())
                .unwrap_or_else(|| rb.id.clone());

            // ADR-019: resolve the backend Authorization value (YAML wins,
            // env fallback) and reject values that cannot form a header.
            let authorization = resolve_secret(
                rb.authorization.as_deref(),
                rb.authorization_env.as_deref(),
                |name| std::env::var(name).ok(),
            );
            if let Some(v) = authorization.as_deref()
                && v.chars().any(|c| c.is_ascii_control())
            {
                errors.push(format!(
                    "{ctx}: authorization must not contain control characters"
                ));
            }

            // ADR-023: validate every address, in priority order. A
            // per-address Authorization override wins for that address;
            // otherwise it inherits the backend-level value (ADR-019).
            let mut endpoints = Vec::with_capacity(raw_endpoints.len());
            let mut endpoints_ok = true;
            for (j, (url_str, auth, auth_env)) in raw_endpoints.iter().enumerate() {
                let url = match parse_endpoint(url_str) {
                    Ok(u) => u,
                    Err(e) => {
                        errors.push(format!("{ctx}: invalid endpoint '{s}': {e}", s = url_str));
                        endpoints_ok = false;
                        continue;
                    }
                };
                let own = resolve_secret(*auth, *auth_env, |name| std::env::var(name).ok());
                if let Some(v) = own.as_deref()
                    && v.chars().any(|c| c.is_ascii_control())
                {
                    errors.push(format!(
                        "{ctx}: endpoints[{j}] authorization must not contain control characters"
                    ));
                }
                endpoints.push(EndpointConfig {
                    url,
                    authorization: own.or_else(|| authorization.clone()),
                });
            }
            if !endpoints_ok {
                continue;
            }

            backends.push(BackendConfig {
                id: rb.id.clone(),
                endpoints,
                model_family: rb.model_family.clone(),
                backend_model,
                quantization: rb.quantization.clone(),
                quality_rank: rb.quality_rank,
                max_parallel: rb.max_parallel,
                enabled: rb.enabled,
                health: HealthConfig {
                    path: rb.health.path.clone(),
                    probe_interval: Duration::from_secs(rb.health.probe_interval_secs.max(1)),
                    probe_timeout: Duration::from_secs(rb.health.probe_timeout_secs.max(1)),
                    failure_threshold: rb.health.failure_threshold.max(1),
                    recovery_threshold: rb.health.recovery_threshold.max(1),
                },
                slots_path: rb.slots_path.clone(),
                metrics_path: rb.metrics_path.clone(),
                use_slots_for_capacity: rb.use_slots_for_capacity,
                check_slots_before_dispatch: rb.check_slots_before_dispatch,
                probe_slots_interval: rb.probe_slots_interval,
                multimodal: rb.multimodal,
            });
        }

        // --- profiles ---
        let mut profile_ids: Vec<&str> = Vec::new();
        let mut profiles = Vec::new();
        for (i, rp) in self.profiles.iter().enumerate() {
            let ctx = format!("profiles[{i}] ({})", rp.id);
            if rp.id.trim().is_empty() {
                errors.push(format!("{ctx}: id must not be empty"));
                continue;
            }
            if profile_ids.contains(&rp.id.as_str()) {
                errors.push(format!("{ctx}: duplicate profile id '{}'", rp.id));
                continue;
            }
            profile_ids.push(&rp.id);

            if rp.targets.is_empty() {
                errors.push(format!("{ctx}: targets must not be empty"));
                continue;
            }
            for t in &rp.targets {
                if !backend_ids.contains(&t.as_str()) {
                    errors.push(format!("{ctx}: target backend '{t}' is not configured"));
                }
            }
            let dup: Vec<&String> = rp
                .targets
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            if dup.len() < rp.targets.len() {
                // BTreeSet dedups; compare sizes to detect duplicates
                let mut seen = std::collections::HashSet::new();
                for t in &rp.targets {
                    if !seen.insert(t.clone()) {
                        errors.push(format!("{ctx}: duplicate target backend '{t}'"));
                    }
                }
            }

            profiles.push(ProfileConfig {
                id: rp.id.clone(),
                display_name: rp.display_name.clone().unwrap_or_else(|| rp.id.clone()),
                strategy: rp.strategy,
                targets: rp.targets.clone(),
                max_rank: rp.max_rank,
                wait_for_better_model_ms: rp.wait_for_better_model_ms,
                queue_priority: rp.queue_priority,
            });
        }

        // --- aliases ---
        for (alias, target) in &self.aliases {
            if alias.trim().is_empty() {
                errors.push("aliases: alias name must not be empty".into());
                continue;
            }
            if profile_ids.contains(&alias.as_str()) {
                errors.push(format!("aliases: '{alias}' collides with a profile id"));
            }
            if !profile_ids.contains(&target.as_str()) {
                errors.push(format!(
                    "aliases: '{alias}' points to unknown profile '{target}'"
                ));
            }
        }

        // --- defaults ---
        if self.defaults.max_queued < 1 {
            errors.push("defaults.max_queued must be >= 1".into());
        }
        if self.defaults.queue_wait_timeout_secs < 1 {
            errors.push("defaults.queue_wait_timeout_secs must be >= 1".into());
        }
        if self.defaults.total_request_timeout_secs < 1 {
            errors.push("defaults.total_request_timeout_secs must be >= 1".into());
        }
        if self.defaults.max_per_session_pending < 1 {
            errors.push("defaults.max_per_session_pending must be >= 1".into());
        }

        // --- session header ---
        if self.session_header.as_deref().is_some_and(|h| {
            h.trim().is_empty() || h.chars().any(|c| c.is_whitespace() || c == ':')
        }) {
            errors.push("session_header: must be a non-empty header name".into());
        }

        // --- server ---
        let bind = match parse_bind(&self.server.bind) {
            Ok(a) => a,
            Err(e) => {
                errors.push(format!("server.bind '{}': {e}", self.server.bind));
                SocketAddr::from(([127, 0, 0, 1], 0))
            }
        };
        if self.server.request_body_limit_bytes < 1024 {
            errors.push("server.request_body_limit_bytes must be >= 1024".into());
        }
        let admin_token = resolve_secret(
            self.admin.token.as_deref(),
            self.admin.token_env.as_deref(),
            |name| std::env::var(name).ok(),
        );
        if !bind.ip().is_loopback() && admin_token.is_none() && !self.admin.insecure_admin_exposure
        {
            errors.push(format!(
                "server.bind '{}' is not loopback: set admin.token or \
                 admin.insecure_admin_exposure: true (ADR-011)",
                self.server.bind
            ));
        }

        // --- updates (ADR-026) ---
        let updates_repo = self.updates.repo.trim().to_string();
        let mut update_parts = updates_repo.split('/');
        match (
            update_parts.next(),
            update_parts.next(),
            update_parts.next(),
        ) {
            (Some(owner), Some(name), None)
                if !owner.is_empty()
                    && !name.is_empty()
                    && !owner.contains(char::is_whitespace)
                    && !name.contains(char::is_whitespace) => {}
            _ => errors.push(format!(
                "updates.repo '{}': must be 'owner/name' of a GitHub repository",
                self.updates.repo
            )),
        }
        if self.updates.check_interval_secs < MIN_UPDATE_CHECK_INTERVAL_SECS {
            errors.push(format!(
                "updates.check_interval_secs must be >= {MIN_UPDATE_CHECK_INTERVAL_SECS}"
            ));
        }

        if errors.is_empty() {
            Ok(GatewayConfig {
                server: ServerConfig {
                    bind,
                    request_body_limit_bytes: self.server.request_body_limit_bytes,
                    shutdown_grace: Duration::from_secs(self.server.shutdown_grace_secs),
                },
                admin: AdminConfig { token: admin_token },
                defaults: DefaultsConfig {
                    max_queued: self.defaults.max_queued,
                    queue_wait_timeout: Duration::from_secs(self.defaults.queue_wait_timeout_secs),
                    total_request_timeout: Duration::from_secs(
                        self.defaults.total_request_timeout_secs,
                    ),
                    max_per_session_pending: self.defaults.max_per_session_pending,
                },
                session_header: self.session_header.filter(|h| !h.trim().is_empty()),
                backends,
                profiles,
                aliases: self.aliases.clone(),
                updates: UpdatesConfig {
                    enabled: self.updates.enabled,
                    repo: updates_repo,
                    check_interval: Duration::from_secs(self.updates.check_interval_secs),
                },
            })
        } else {
            Err(errors)
        }
    }
}

fn parse_endpoint(s: &str) -> Result<Url, String> {
    let url = Url::parse(s).map_err(|e| format!("not a valid URL ({e})"))?;
    match url.scheme() {
        "http" | "https" => {}
        other => return Err(format!("scheme '{other}' not supported, use http or https")),
    }
    if url.host_str().is_none() {
        return Err("missing host".into());
    }
    if !url.path().is_empty() && url.path() != "/" {
        return Err("endpoint must not contain a path".into());
    }
    Ok(url)
}

fn parse_bind(s: &str) -> Result<SocketAddr, String> {
    if let Ok(addr) = s.parse::<SocketAddr>() {
        return Ok(addr);
    }
    let (host, port_str) = s
        .rsplit_once(':')
        .ok_or_else(|| format!("expected 'host:port', got '{s}'"))?;
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("invalid port '{port_str}'"))?;
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    if host.is_empty() {
        return Err(format!("missing host in '{s}'"));
    }
    (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve '{host}': {e}"))?
        .next()
        .ok_or_else(|| format!("cannot resolve '{host}'"))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_yaml() -> &'static str {
        r#"
backends:
  - id: n1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
profiles:
  - id: p1
    strategy: quality
    targets: [n1]
"#
    }

    fn parse(y: &str) -> Result<GatewayConfig, Vec<String>> {
        let raw: RawConfig = serde_yaml_ng::from_str(y).map_err(|e| vec![e.to_string()])?;
        raw.validate()
    }

    #[test]
    fn minimal_valid_config() {
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert_eq!(cfg.backends.len(), 1);
        assert_eq!(cfg.profiles.len(), 1);
        // defaults applied
        assert_eq!(cfg.defaults.max_queued, DEFAULT_MAX_QUEUED);
        assert_eq!(
            cfg.defaults.queue_wait_timeout,
            Duration::from_secs(DEFAULT_QUEUE_WAIT_TIMEOUT_SECS)
        );
        assert_eq!(cfg.server.bind.ip().to_string(), "127.0.0.1");
        assert_eq!(cfg.backends[0].backend_model, "n1"); // falls back to id
        assert_eq!(cfg.backends[0].max_parallel, MaxParallel::Fixed(1));
        assert!(cfg.backends[0].enabled);
    }

    #[test]
    fn updates_section_defaults_when_absent() {
        // A config without an `updates` section still validates (ADR-026).
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert!(cfg.updates.enabled);
        assert_eq!(cfg.updates.repo, DEFAULT_UPDATE_REPO);
        assert_eq!(
            cfg.updates.check_interval,
            Duration::from_secs(DEFAULT_UPDATE_CHECK_INTERVAL_SECS)
        );
    }

    #[test]
    fn updates_section_overrides_and_validation() {
        let y = minimal_yaml().replace(
            "profiles:",
            "updates:\n  enabled: false\n  repo: \"acme/gw\"\n  check_interval_secs: 3600\n\nprofiles:",
        );
        let cfg = parse(&y).expect("updates overrides must validate");
        assert!(!cfg.updates.enabled);
        assert_eq!(cfg.updates.repo, "acme/gw");
        assert_eq!(cfg.updates.check_interval, Duration::from_secs(3600));

        // Bad repo shape and too-small interval are reported together.
        let y = minimal_yaml().replace(
            "profiles:",
            "updates:\n  repo: \"not-a-repo\"\n  check_interval_secs: 5\n\nprofiles:",
        );
        let errs = parse(&y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("updates.repo")));
        assert!(
            errs.iter()
                .any(|e| e.contains("updates.check_interval_secs"))
        );

        // Unknown keys are rejected (consistent with every other section).
        let y = minimal_yaml().replace("profiles:", "updates:\n  bogus: 1\n\nprofiles:");
        assert!(parse(&y).is_err());
    }

    #[test]
    fn use_slots_for_capacity_defaults_off_and_opt_in_parses() {
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert!(
            !cfg.backends[0].use_slots_for_capacity,
            "ADR-020 flag must default off"
        );

        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, use_slots_for_capacity: true}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("flag must parse");
        assert!(cfg.backends[0].use_slots_for_capacity);
    }

    /// ADR-024: the pre-dispatch occupancy check defaults off, parses on
    /// opt-in, and requires `slots_path` + `use_slots_for_capacity`.
    #[test]
    fn check_slots_before_dispatch_defaults_off_and_validates_deps() {
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert!(
            !cfg.backends[0].check_slots_before_dispatch,
            "ADR-024 flag must default off"
        );

        // Opt-in without the capacity ceiling: rejected (the fed-back
        // observation would have no consumer -> yield cycles).
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, check_slots_before_dispatch: true}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).expect_err("missing use_slots_for_capacity must fail");
        assert!(
            errs.iter()
                .any(|e| e.contains("check_slots_before_dispatch"))
        );

        // Full opt-in with both dependencies: accepted.
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0,
     use_slots_for_capacity: true, check_slots_before_dispatch: true}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("flag must parse with deps");
        assert!(cfg.backends[0].check_slots_before_dispatch);
    }

    /// Interval slot probes default on; `probe_slots_interval: false` opts
    /// out (TTL-unloaded backends: the interval `/slots` probe would
    /// autoload the model on every probe and defeat the TTL).
    #[test]
    fn probe_slots_interval_defaults_on_and_opt_out_parses() {
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert!(
            cfg.backends[0].probe_slots_interval,
            "interval slot probes must default on"
        );

        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, probe_slots_interval: false}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("flag must parse");
        assert!(!cfg.backends[0].probe_slots_interval);
    }

    #[test]
    fn multimodal_defaults_unset_and_explicit_values_parse() {
        let cfg = parse(minimal_yaml()).expect("minimal config must validate");
        assert_eq!(
            cfg.backends[0].multimodal, None,
            "unset capability must mean 'no restriction' (ADR-021)"
        );

        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, multimodal: false}
  - {id: n2, endpoint: "http://127.0.0.1:9002", quality_rank: 1, multimodal: true}
profiles:
  - {id: p1, strategy: quality, targets: [n1, n2]}
"#;
        let cfg = parse(y).expect("multimodal must parse");
        assert_eq!(cfg.backends[0].multimodal, Some(false));
        assert_eq!(cfg.backends[1].multimodal, Some(true));
    }

    #[test]
    fn duplicate_backend_id_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
  - {id: n1, endpoint: "http://127.0.0.1:9002", quality_rank: 1}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("duplicate backend id")));
    }

    #[test]
    fn duplicate_profile_id_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
  - {id: p1, strategy: balanced, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("duplicate profile id")));
    }

    #[test]
    fn unknown_profile_target_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1, ghost]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("'ghost'")));
    }

    #[test]
    fn empty_targets_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: []}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("targets must not be empty")));
    }

    #[test]
    fn invalid_endpoint_rejected() {
        for ep in ["not a url", "ftp://1.2.3.4", "http://"] {
            let y = format!(
                r#"
backends:
  - {{id: n1, endpoint: "{ep}", quality_rank: 0}}
profiles:
  - {{id: p1, strategy: quality, targets: [n1]}}
"#
            );
            let errs = parse(&y).unwrap_err();
            assert!(
                errs.iter().any(|e| e.contains("invalid endpoint")),
                "endpoint '{ep}' should be rejected, got: {errs:?}"
            );
        }
    }

    #[test]
    fn zero_capacity_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, max_parallel: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("max_parallel")));
    }

    /// ADR-025: `max_parallel: auto` parses and bypasses the >=1 check;
    /// a fixed value still parses as before.
    #[test]
    fn max_parallel_auto_parses() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, max_parallel: auto}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("auto must parse (slots_path defaults to /slots)");
        assert_eq!(cfg.backends[0].max_parallel, MaxParallel::Auto);

        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, max_parallel: 3}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("fixed must parse");
        assert_eq!(cfg.backends[0].max_parallel, MaxParallel::Fixed(3));
    }

    #[test]
    fn max_parallel_auto_without_slots_path_rejected() {
        // auto with no slot endpoint: capacity would be permanently the
        // fallback of 1, so it is rejected at validation.
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0,
     max_parallel: auto, slots_path: null}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).expect_err("auto without slots_path must fail");
        assert!(errs.iter().any(|e| e.contains("slots_path")));
    }

    #[test]
    fn quality_rank_required_at_parse() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001"}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let res: Result<RawConfig, _> = serde_yaml_ng::from_str(y);
        assert!(res.is_err(), "missing quality_rank must fail parsing");
    }

    #[test]
    fn unknown_fields_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, typo_field: 1}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let res: Result<RawConfig, _> = serde_yaml_ng::from_str(y);
        assert!(res.is_err(), "unknown field must fail parsing");
    }

    #[test]
    fn alias_to_unknown_profile_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
aliases:
  m: nope
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("unknown profile")));
    }

    #[test]
    fn alias_collision_with_profile_id_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
aliases:
  p1: p1
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("collides")));
    }

    #[test]
    fn alias_resolution() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - id: qwen-balanced
    strategy: balanced
    targets: [n1]
aliases:
  qwen: qwen-balanced
"#;
        let cfg = parse(y).unwrap();
        assert!(cfg.resolve_profile("qwen-balanced").is_some());
        assert!(cfg.resolve_profile("qwen").is_some());
        assert!(cfg.resolve_profile("missing").is_none());
    }

    #[test]
    fn non_loopback_bind_requires_token_or_flag() {
        let base = r#"
server:
  bind: "192.168.1.1:8080"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(base).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("not loopback")));

        let with_token = format!("{base}\nadmin:\n  token: secret123\n");
        assert!(parse(&with_token).is_ok());

        let with_flag = format!("{base}\nadmin:\n  insecure_admin_exposure: true\n");
        assert!(parse(&with_flag).is_ok());
    }

    #[test]
    fn loopback_bind_needs_no_token() {
        let y = r#"
server:
  bind: "127.0.0.1:8080"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        assert!(parse(y).is_ok());
    }

    #[test]
    fn zero_queue_limits_rejected() {
        let y = r#"
defaults:
  max_queued: 0
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("max_queued")));
    }

    #[test]
    fn bad_strategy_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: fancy, targets: [n1]}
"#;
        let res: Result<RawConfig, _> = serde_yaml_ng::from_str(y);
        assert!(res.is_err());
    }

    #[test]
    fn no_backends_rejected() {
        let y = r#"
profiles:
  - {id: p1, strategy: quality, targets: []}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("at least one backend")));
    }

    #[test]
    fn bad_session_header_rejected() {
        let y = r#"
session_header: "X Bad"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("session_header")));
    }

    #[test]
    fn duplicate_targets_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1, n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("duplicate target")));
    }

    #[test]
    fn endpoint_with_path_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001/api", quality_rank: 0}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("invalid endpoint")));
    }

    #[test]
    fn example_sample_config_validates() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("examples")
            .join("gateway.yaml");
        if !path.exists() {
            eprintln!("sample config missing, skipping");
            return;
        }
        let raw = RawConfig::load(&path).expect("sample config must parse");
        let cfg = raw.validate().expect("sample config must validate");
        assert_eq!(cfg.backends.len(), 3);
        assert_eq!(cfg.profiles.len(), 3);
        assert!(cfg.resolve_profile("qwen4-35b-a3b").is_some());
    }

    #[test]
    fn resolve_secret_precedence() {
        let env = |name: &str| -> Option<String> {
            match name {
                "LLM_GATEWAY_ADMIN_TOKEN" => Some("from-env".into()),
                "EMPTY_VAR" => Some("  ".into()),
                _ => None,
            }
        };
        // YAML wins over env.
        assert_eq!(
            resolve_secret(Some("from-yaml"), Some("LLM_GATEWAY_ADMIN_TOKEN"), env),
            Some("from-yaml".into())
        );
        // Env fallback when YAML unset/empty.
        assert_eq!(
            resolve_secret(None, Some("LLM_GATEWAY_ADMIN_TOKEN"), env),
            Some("from-env".into())
        );
        assert_eq!(
            resolve_secret(Some("  "), Some("LLM_GATEWAY_ADMIN_TOKEN"), env),
            Some("from-env".into())
        );
        // Missing env var or empty value -> no token.
        assert_eq!(resolve_secret(None, Some("UNSET_VAR"), env), None);
        assert_eq!(resolve_secret(None, Some("EMPTY_VAR"), env), None);
        assert_eq!(resolve_secret(None, None, env), None);
        // Whitespace trimmed.
        assert_eq!(resolve_secret(Some(" tok "), None, env), Some("tok".into()));
    }

    /// ADR-019: a literal `authorization` is accepted and stored verbatim.
    #[test]
    fn backend_authorization_literal_accepted() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, authorization: "Bearer tok"}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("valid config");
        // ADR-023: the effective Authorization value lives on the address.
        assert_eq!(
            cfg.backends[0].endpoints[0].authorization.as_deref(),
            Some("Bearer tok")
        );
    }

    /// ADR-019: values that cannot form an HTTP header are rejected at
    /// validation time (the error never echoes the value).
    #[test]
    fn backend_authorization_control_chars_rejected() {
        let y = r#"
backends:
  - {id: n1, endpoint: "http://127.0.0.1:9001", quality_rank: 0, authorization: "Bearer bad\nvalue"}
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("authorization")));
        assert!(!errs.iter().any(|e| e.contains("bad")));
    }

    /// ADR-023: `endpoints` is an ordered address list; the first entry is
    /// the highest priority. Plain strings and detailed mappings mix.
    #[test]
    fn endpoints_list_parses_with_priority_order() {
        let y = r#"
backends:
  - id: n1
    endpoints:
      - "http://127.0.0.1:9001"
      - url: "http://127.0.0.1:9002"
        authorization: "Bearer tunnel"
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("endpoints list must validate");
        let b = &cfg.backends[0];
        assert_eq!(b.endpoint_count(), 2);
        assert_eq!(b.base_url_at(0), "http://127.0.0.1:9001");
        assert_eq!(b.base_url_at(1), "http://127.0.0.1:9002");
        // Variant C: a per-address override applies to that address only;
        // an address without one has no override of its own (it inherits
        // the backend-level value, resolved below).
        assert_eq!(b.auth_at(0), None);
        assert_eq!(b.auth_at(1), Some("Bearer tunnel"));
    }

    /// ADR-019 + ADR-023: addresses without their own override inherit the
    /// backend-level `Authorization`.
    #[test]
    fn endpoint_auth_inherits_backend_authorization() {
        let y = r#"
backends:
  - id: n1
    endpoints:
      - "http://127.0.0.1:9001"
      - "http://127.0.0.1:9002"
    authorization: "Bearer gw"
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let cfg = parse(y).expect("valid config");
        assert_eq!(cfg.backends[0].auth_at(0), Some("Bearer gw"));
        assert_eq!(cfg.backends[0].auth_at(1), Some("Bearer gw"));
    }

    /// ADR-023: `endpoint` and `endpoints` together is a config error.
    #[test]
    fn endpoint_and_endpoints_together_rejected() {
        let y = r#"
backends:
  - id: n1
    endpoint: "http://127.0.0.1:9001"
    endpoints: ["http://127.0.0.1:9002"]
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("not both")));
    }

    /// ADR-023: a backend needs at least one address.
    #[test]
    fn missing_all_endpoints_rejected() {
        let y = r#"
backends:
  - id: n1
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("at least one address")));
    }

    /// ADR-023: an invalid URL anywhere in the list rejects the backend;
    /// the error keeps the offending address verbatim.
    #[test]
    fn invalid_url_in_endpoints_rejected() {
        let y = r#"
backends:
  - id: n1
    endpoints:
      - "http://127.0.0.1:9001"
      - "ftp://nope"
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("invalid endpoint")));
    }

    /// ADR-019 + ADR-023: a per-address override that cannot form a header
    /// is rejected; the error never echoes the value.
    #[test]
    fn endpoint_authorization_control_chars_rejected() {
        let y = r#"
backends:
  - id: n1
    endpoints:
      - url: "http://127.0.0.1:9001"
        authorization: "Bearer bad\nvalue"
    quality_rank: 0
profiles:
  - {id: p1, strategy: quality, targets: [n1]}
"#;
        let errs = parse(y).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("control characters")));
        assert!(!errs.iter().any(|e| e.contains("bad")));
    }
}
