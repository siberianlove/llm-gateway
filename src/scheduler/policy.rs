//! Profile selection policies — Phase 5.
//!
//! Pure functions over explicit inputs: no actor state, no I/O, and no
//! wall-clock reads beyond the `now` / `queued_since` values passed in, so
//! every decision is deterministically testable with synthetic node states
//! and an injectable clock (SKILL.md Phase 5 exit gate).
//!
//! Documented semantics (SKILL.md "Routing policy semantics"):
//!
//! - **quality**: honour the configured rank order. If a best-rank-tier
//!   backend has a free slot, use it (affinity breaks ties within the tier).
//!   Otherwise the request stays queued for at most
//!   `profile.wait_for_better_model_ms` hoping the best tier frees up; when
//!   the budget expires (or the budget is zero), fall back to the
//!   best-ranked backend that currently has a free slot. Never wait forever.
//! - **balanced**: composite score of normalised quality, free capacity,
//!   probe latency, and an affinity bonus. Only backends with a free slot
//!   compete, so affinity never pins a busy node. Weights:
//!   `W_QUALITY=2.0, W_CAPACITY=2.0, W_LATENCY=1.0, W_AFFINITY=1.0`.
//!   Quality is normalised over the profile's full target rank range;
//!   capacity is free-slots/max_parallel; latency is the mean of probe
//!   samples normalised to [0,1] (1 = fastest; nodes without samples get 1.0
//!   so missing metrics are never penalised). Deterministic tie-break: id.
//!   Affinity wins ties and wins outright only when the better-ranked
//!   alternative is materially worse overall (busy and/or slow) — it is a
//!   hint, not a pin.
//! - **throughput**: among backends above the quality floor with a free
//!   slot, prefer the most free capacity (earliest-available proxy); tie-break
//!   by affinity, then better rank, then id. Full nodes are excluded, so the
//!   best quantization is never overloaded while headroom exists elsewhere.
//!
//! Affinity enters **quality** and **throughput** only as a tie-break and
//! **balanced** as a bounded score term; a full or unhealthy affinity backend
//! is never selected.

use crate::config::{BackendConfig, ProfileConfig, Strategy};
use crate::monitor::NodeState;
use crate::types::BackendId;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Why a selection decision was made (diagnostics; surfaced in logs and the
/// future admin/queue views).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyReason {
    /// quality: a best-rank-tier backend had a free slot.
    BestRankedFree,
    /// quality: wait-for-better budget expired (or was zero); selected the
    /// best-ranked backend with a free slot below the best tier.
    QualityFallback,
    /// balanced: highest composite score (see module weights).
    BalancedScore,
    /// throughput: most free capacity above the quality floor.
    ThroughputFreeCapacity,
    /// The session affinity hint decided the choice (tie-break or score).
    AffinityPreferred,
    /// Nothing eligible had a free slot.
    NoEligibleBackend,
}

/// A concrete selection with an explanation.
#[derive(Debug, Clone)]
pub struct PolicyDecision {
    pub backend_id: BackendId,
    pub reason: PolicyReason,
    /// Normalised utility of the chosen backend (balanced: weighted
    /// composite; quality: quality normal; throughput: free-capacity ratio).
    /// For diagnostics only — higher is better.
    pub score: f64,
}

/// Everything a policy needs, passed explicitly (fake-clock friendly).
pub struct PolicyInput<'a> {
    pub now: Instant,
    pub backends: &'a [BackendConfig],
    pub profile: &'a ProfileConfig,
    /// Monitor snapshot (health + latency samples).
    pub states: &'a HashMap<String, NodeState>,
    /// Gateway-side in-flight reservations — the source of truth for
    /// occupancy. `/slots` and `/metrics` are corroborating observations;
    /// with `use_slots_for_capacity` a backend's `/slots` counts may only
    /// *reduce* dispatchable capacity, never increase it (ADR-020).
    pub reservations: &'a HashMap<BackendId, usize>,
    /// Session affinity hint (last successful backend), if any.
    pub affinity: Option<&'a BackendId>,
    /// When the request entered the queue; `None` for a fresh submission
    /// (treated as "just queued"). Drives the quality wait budget.
    pub queued_since: Option<Instant>,
    /// Backends this request must not be routed to (ADR-009: connection-level
    /// failures are retried on a *different* backend).
    pub avoid: &'a [BackendId],
    /// ADR-021: the request carries image content. Backends explicitly marked
    /// `multimodal: false` are not eligible; unset capability = no restriction.
    pub requires_vision: bool,
}

#[derive(Debug)]
pub enum PolicyOutcome {
    Selected(PolicyDecision),
    /// quality strategy: the best rank tier is full but the wait-for-better
    /// budget has not expired — keep the request queued (ADR-008).
    WaitBetterModel {
        budget_left: Duration,
    },
    /// Nothing eligible has a free slot. Callers distinguish
    /// "eligible but full" from "nothing eligible" via [`has_eligible`].
    NothingDispatchable,
}

/// Eligible = in profile targets, enabled, health-dispatchable, within the
/// quality floor. Ignores current capacity.
pub fn eligible<'a>(inp: &PolicyInput<'a>) -> Vec<&'a BackendConfig> {
    inp.backends
        .iter()
        .filter(|b| inp.profile.targets.contains(&b.id) && b.enabled)
        .filter(|b| !inp.avoid.contains(&b.id))
        .filter(|b| {
            inp.states
                .get(&b.id)
                .map(|s| s.dispatchable())
                .unwrap_or(false)
        })
        .filter(|b| {
            inp.profile
                .max_rank
                .is_none_or(|floor| b.quality_rank <= floor)
        })
        // ADR-021: image requests skip backends explicitly marked text-only.
        // Unset (`None`) or `Some(true)` = no restriction ("missing never
        // penalises").
        .filter(|b| !(inp.requires_vision && b.multimodal == Some(false)))
        .collect()
}

/// True when at least one backend is eligible (regardless of capacity).
pub fn has_eligible(inp: &PolicyInput) -> bool {
    !eligible(inp).is_empty()
}

/// Last observed `/slots` total (array length) for a backend, or `None` when
/// no valid observation exists (ADR-022: empty/malformed = no data). This is
/// the capacity base for `max_parallel: auto` (ADR-025), independent of the
/// ADR-020 `use_slots_for_capacity` busy ceiling.
fn observed_total(inp: &PolicyInput, b: &BackendConfig) -> Option<usize> {
    inp.states.get(&b.id).and_then(|s| s.observed_total())
}

/// Resolved capacity base (ADR-025): the configured `max_parallel`, or for
/// `auto` the last observed `/slots` total (fallback 1 when no observation).
fn resolve_capacity(inp: &PolicyInput, b: &BackendConfig) -> usize {
    b.max_parallel.resolve(observed_total(inp, b))
}

fn free_slots(inp: &PolicyInput, b: &BackendConfig) -> usize {
    let used = inp.reservations.get(&b.id).copied().unwrap_or(0);
    let quota = resolve_capacity(inp, b).saturating_sub(used);
    // ADR-020: when opted in, a valid `/slots` observation acts only as a
    // conservative ceiling — it can reduce free capacity, never increase it.
    // Missing/malformed/empty observations (or the flag off) leave `quota`
    // intact, so "missing never penalises" still holds (ADR-022: an empty
    // array counts as missing).
    match observed_free(inp, b) {
        Some(observed) => quota.min(observed),
        None => quota,
    }
}

/// Backend-reported free slots from `/slots` (ADR-020), or `None` when the
/// flag is off or no valid observation exists. Busy slots are those with
/// `is_processing == true`; the count is a snapshot, so it may lag reality.
fn observed_free(inp: &PolicyInput, b: &BackendConfig) -> Option<usize> {
    if !b.use_slots_for_capacity {
        return None;
    }
    let state = inp.states.get(&b.id)?;
    let counts = state.slots.as_ref()?.counts?;
    Some(counts.total.saturating_sub(counts.busy))
}

fn has_free(inp: &PolicyInput, b: &BackendConfig) -> bool {
    free_slots(inp, b) > 0
}

/// Rank range [min, max] over all profile targets (the normalisation scope
/// for quality scores), so scores stay stable as candidates come and go.
fn rank_scope(inp: &PolicyInput) -> (u32, u32) {
    let ranks: Vec<u32> = inp
        .backends
        .iter()
        .filter(|b| inp.profile.targets.contains(&b.id))
        .map(|b| b.quality_rank)
        .collect();
    if ranks.is_empty() {
        return (0, 0);
    }
    (
        ranks.iter().copied().min().unwrap(),
        ranks.iter().copied().max().unwrap(),
    )
}

fn quality_norm(inp: &PolicyInput, b: &BackendConfig) -> f64 {
    let (min, max) = rank_scope(inp);
    if max == min {
        return 1.0;
    }
    1.0 - (b.quality_rank - min) as f64 / (max - min) as f64
}

/// Mean probe latency in millis, or `None` when the node has no samples.
fn mean_latency_ms(s: &NodeState) -> Option<f64> {
    if !s.latency_samples.is_empty() {
        let sum: u128 = s.latency_samples.iter().map(|d| d.as_millis()).sum();
        return Some(sum as f64 / s.latency_samples.len() as f64);
    }
    s.probe_latency.map(|d| d.as_secs_f64() * 1000.0)
}

/// Latency normalisation across candidates: 1.0 = fastest. Nodes without
/// samples score 1.0 (missing metrics never penalise — ADR/skill rule).
fn latency_norm_for(b: &BackendConfig, lat: &HashMap<BackendId, Option<f64>>) -> f64 {
    let known: Vec<f64> = lat.values().flatten().copied().collect();
    if known.is_empty() {
        return 1.0;
    }
    let min = known.iter().copied().fold(f64::INFINITY, f64::min);
    let max = known.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if (max - min).abs() < f64::EPSILON {
        return 1.0;
    }
    match lat.get(&b.id).and_then(|v| *v) {
        Some(l) => 1.0 - (l - min) / (max - min),
        None => 1.0, // no samples: neutral-best, never penalised
    }
}

// Balanced weights (documented above; kept as constants for tests/diagnostics).
pub const W_QUALITY: f64 = 2.0;
pub const W_CAPACITY: f64 = 2.0;
pub const W_LATENCY: f64 = 1.0;
pub const W_AFFINITY: f64 = 1.0;

fn decide_quality(inp: &PolicyInput) -> PolicyOutcome {
    let mut by_rank = eligible(inp);
    if by_rank.is_empty() {
        return PolicyOutcome::NothingDispatchable;
    }
    by_rank.sort_by(|a, b| a.quality_rank.cmp(&b.quality_rank).then(a.id.cmp(&b.id)));
    let best_rank = by_rank[0].quality_rank;
    let tier: Vec<&&BackendConfig> = by_rank
        .iter()
        .filter(|b| b.quality_rank == best_rank)
        .collect();
    let free_tier: Vec<&&BackendConfig> =
        tier.iter().filter(|b| has_free(inp, b)).copied().collect();

    if !free_tier.is_empty() {
        // Affinity tie-break within the best tier.
        let pick = free_tier
            .iter()
            .find(|b| inp.affinity.is_some_and(|a| a == b.id.as_str()))
            .copied()
            .unwrap_or(free_tier[0]);
        let reason = if inp.affinity.is_some_and(|a| a == pick.id.as_str()) {
            PolicyReason::AffinityPreferred
        } else {
            PolicyReason::BestRankedFree
        };
        return PolicyOutcome::Selected(PolicyDecision {
            backend_id: pick.id.clone(),
            reason,
            score: quality_norm(inp, pick),
        });
    }

    // Best tier is full: wait for it within the budget, then fall back.
    let budget = Duration::from_millis(inp.profile.wait_for_better_model_ms);
    let waited = inp
        .queued_since
        .map(|t| inp.now.saturating_duration_since(t))
        .unwrap_or(Duration::ZERO);
    if !budget.is_zero() && waited < budget {
        return PolicyOutcome::WaitBetterModel {
            budget_left: budget - waited,
        };
    }

    // Fallback: best-ranked backend below the best tier with a free slot.
    let fallback = by_rank
        .iter()
        .filter(|b| b.quality_rank > best_rank)
        .find(|b| has_free(inp, b));
    match fallback {
        Some(b) => PolicyOutcome::Selected(PolicyDecision {
            backend_id: b.id.clone(),
            reason: PolicyReason::QualityFallback,
            score: quality_norm(inp, b),
        }),
        None => PolicyOutcome::NothingDispatchable,
    }
}

fn decide_balanced(inp: &PolicyInput) -> PolicyOutcome {
    let cands: Vec<&BackendConfig> = eligible(inp)
        .into_iter()
        .filter(|b| has_free(inp, b))
        .collect();
    if cands.is_empty() {
        return PolicyOutcome::NothingDispatchable;
    }
    let lat: HashMap<BackendId, Option<f64>> = cands
        .iter()
        .map(|b| {
            (
                b.id.clone(),
                inp.states.get(&b.id).and_then(mean_latency_ms),
            )
        })
        .collect();

    let mut best: Option<(f64, &BackendConfig)> = None;
    for b in &cands {
        let cap = free_slots(inp, b) as f64 / resolve_capacity(inp, b).max(1) as f64;
        let score = W_QUALITY * quality_norm(inp, b)
            + W_CAPACITY * cap
            + W_LATENCY * latency_norm_for(b, &lat)
            + W_AFFINITY * f64::from(inp.affinity.is_some_and(|a| a == b.id.as_str()));
        let better = match best {
            None => true,
            Some((bs, bb)) => score > bs || (score == bs && b.id < bb.id),
        };
        if better {
            best = Some((score, b));
        }
    }
    let (score, b) = best.expect("cands non-empty");
    let reason = if inp.affinity.is_some_and(|a| a == b.id.as_str()) {
        PolicyReason::AffinityPreferred
    } else {
        PolicyReason::BalancedScore
    };
    PolicyOutcome::Selected(PolicyDecision {
        backend_id: b.id.clone(),
        reason,
        score,
    })
}

fn decide_throughput(inp: &PolicyInput) -> PolicyOutcome {
    let cands: Vec<&BackendConfig> = eligible(inp)
        .into_iter()
        .filter(|b| has_free(inp, b))
        .collect();
    if cands.is_empty() {
        return PolicyOutcome::NothingDispatchable;
    }
    let mut best: Option<(f64, &BackendConfig)> = None;
    for b in &cands {
        let ratio = free_slots(inp, b) as f64 / resolve_capacity(inp, b).max(1) as f64;
        // Order: capacity ratio desc, affinity tie-break, rank asc, id asc.
        let better = match best {
            None => true,
            Some((br, bb)) => {
                if (ratio - br).abs() > f64::EPSILON {
                    ratio > br
                } else {
                    let a_aff = inp.affinity.is_some_and(|a| a == b.id.as_str());
                    let b_aff = inp.affinity.is_some_and(|a| a == bb.id.as_str());
                    (a_aff && !b_aff)
                        || (a_aff == b_aff
                            && (b.quality_rank < bb.quality_rank
                                || (b.quality_rank == bb.quality_rank && b.id < bb.id)))
                }
            }
        };
        if better {
            best = Some((ratio, b));
        }
    }
    let (score, b) = best.expect("cands non-empty");
    let reason = if inp.affinity.is_some_and(|a| a == b.id.as_str()) {
        PolicyReason::AffinityPreferred
    } else {
        PolicyReason::ThroughputFreeCapacity
    };
    PolicyOutcome::Selected(PolicyDecision {
        backend_id: b.id.clone(),
        reason,
        score,
    })
}

/// Decide where to send a request according to its profile's strategy.
pub fn decide(inp: &PolicyInput) -> PolicyOutcome {
    match inp.profile.strategy {
        Strategy::Quality => decide_quality(inp),
        Strategy::Balanced => decide_balanced(inp),
        Strategy::Throughput => decide_throughput(inp),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{EndpointConfig, HealthConfig, MaxParallel, Strategy};
    use crate::monitor::{NodeHealth, SlotCounts, SlotsObservation};
    use std::collections::{BTreeMap, VecDeque};

    fn backend(id: &str, rank: u32, max_parallel: u32) -> BackendConfig {
        BackendConfig {
            id: id.to_string(),
            endpoints: vec![EndpointConfig {
                url: "http://127.0.0.1:9".parse().unwrap(),
                authorization: None,
            }],
            model_family: Some("m".into()),
            backend_model: "m-gguf".into(),
            quantization: None,
            quality_rank: rank,
            max_parallel: MaxParallel::Fixed(max_parallel),
            enabled: true,
            health: HealthConfig {
                path: "/health".into(),
                probe_interval: Duration::from_secs(30),
                probe_timeout: Duration::from_secs(1),
                failure_threshold: 2,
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

    /// A backend with `max_parallel: auto` (ADR-025): capacity is resolved
    /// from the last `/slots` observation, not a configured constant.
    fn backend_auto(id: &str, rank: u32) -> BackendConfig {
        let mut b = backend(id, rank, 1);
        b.max_parallel = MaxParallel::Auto;
        b
    }

    fn healthy_state(id: &str) -> NodeState {
        NodeState {
            backend_id: id.to_string(),
            health: NodeHealth::Healthy,
            // ADR-023: policy only reads aggregate health; the address list
            // stays empty and address 0 is the active one.
            endpoints: Vec::new(),
            active_endpoint: Some(0),
            last_checked_at: None,
            consecutive_failures: 0,
            consecutive_successes: 1,
            last_error: None,
            probe_latency: None,
            latency_samples: VecDeque::new(),
            slots: None,
            last_valid_total: None,
            metrics: BTreeMap::new(),
            suspended: false,
        }
    }

    fn states_with(entries: &[(&str, NodeHealth)]) -> HashMap<String, NodeState> {
        entries
            .iter()
            .map(|(id, h)| {
                let mut s = healthy_state(id);
                s.health = *h;
                (id.to_string(), s)
            })
            .collect()
    }

    fn res(pairs: &[(&str, usize)]) -> HashMap<BackendId, usize> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    fn profile(targets: &[&str], strategy: Strategy) -> ProfileConfig {
        ProfileConfig {
            id: "p".into(),
            display_name: "p".into(),
            strategy,
            targets: targets.iter().map(|s| s.to_string()).collect(),
            max_rank: None,
            wait_for_better_model_ms: 0,
            queue_priority: 0,
        }
    }

    fn input<'a>(
        now: Instant,
        backends: &'a [BackendConfig],
        prof: &'a ProfileConfig,
        states: &'a HashMap<String, NodeState>,
        reservations: &'a HashMap<BackendId, usize>,
        affinity: Option<&'a BackendId>,
        queued_since: Option<Instant>,
    ) -> PolicyInput<'a> {
        PolicyInput {
            now,
            backends,
            profile: prof,
            states,
            reservations,
            affinity,
            queued_since,
            avoid: &[],
            requires_vision: false,
        }
    }

    /// Same as [`input`] but for a request carrying image content (ADR-021).
    fn input_vision<'a>(
        now: Instant,
        backends: &'a [BackendConfig],
        prof: &'a ProfileConfig,
        states: &'a HashMap<String, NodeState>,
        reservations: &'a HashMap<BackendId, usize>,
        affinity: Option<&'a BackendId>,
        queued_since: Option<Instant>,
    ) -> PolicyInput<'a> {
        let mut inp = input(
            now,
            backends,
            prof,
            states,
            reservations,
            affinity,
            queued_since,
        );
        inp.requires_vision = true;
        inp
    }

    const T0: Duration = Duration::from_secs(1_000_000);
    fn at(offset_ms: u64) -> Instant {
        Instant::now() + T0 + Duration::from_millis(offset_ms)
    }

    // ---- ADR-020: /slots capacity ceiling (use_slots_for_capacity) ----

    /// Healthy state carrying a valid `/slots` observation.
    fn states_with_slots(id: &str, total: usize, busy: usize) -> HashMap<String, NodeState> {
        let mut st = states_with(&[(id, NodeHealth::Healthy)]);
        let s = st.get_mut(id).unwrap();
        s.slots = Some(SlotsObservation {
            text: String::new(),
            counts: Some(SlotCounts { total, busy }),
            observed_at: Instant::now(),
        });
        s.last_valid_total = Some(total);
        st
    }

    #[test]
    fn slots_ceiling_can_reduce_capacity() {
        // max_parallel=2, but the downstream /slots says its only slot is
        // busy: the ceiling must block dispatch.
        let mut b = backend("b1", 0, 2);
        b.use_slots_for_capacity = true;
        let bs = vec![b];
        let st = states_with_slots("b1", 1, 1);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::NothingDispatchable => {}
            other => panic!("expected ceiling to block dispatch, got {other:?}"),
        }
    }

    #[test]
    fn slots_ceiling_never_increases_capacity() {
        // Quota is exhausted (1 of 1 reserved); a generous observation
        // (4 free slots) must NOT open capacity beyond the quota.
        let mut b = backend("b1", 0, 1);
        b.use_slots_for_capacity = true;
        let bs = vec![b];
        let st = states_with_slots("b1", 4, 0);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::NothingDispatchable => {}
            other => panic!("ceiling must never increase capacity, got {other:?}"),
        }
    }

    #[test]
    fn slots_observation_ignored_when_flag_off() {
        // Same saturated observation, flag off -> reservation-only quota.
        let bs = vec![backend("b1", 0, 1)]; // use_slots_for_capacity: false
        let st = states_with_slots("b1", 1, 1);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("flag off must ignore /slots, got {other:?}"),
        }
    }

    #[test]
    fn slots_ceiling_falls_back_without_observation() {
        // Flag on but no /slots observation -> quota intact ("missing
        // never penalises").
        let mut b = backend("b1", 0, 2);
        b.use_slots_for_capacity = true;
        let bs = vec![b];
        let st = states_with(&[("b1", NodeHealth::Healthy)]); // slots: None
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("missing observation must not penalise, got {other:?}"),
        }
    }

    #[test]
    fn empty_slots_array_falls_back_to_quota() {
        // ADR-022: an observation whose body was an empty array (Strata's
        // lazy mode: engine not loaded, `/slots` = []) carries counts:
        // None — the quota stays intact so the first request can still
        // trigger the lazy load instead of deadlocking at zero capacity.
        let mut b = backend("b1", 0, 2);
        b.use_slots_for_capacity = true;
        let bs = vec![b];
        let mut st = states_with(&[("b1", NodeHealth::Healthy)]);
        st.get_mut("b1").unwrap().slots = Some(SlotsObservation {
            text: "[]".into(),
            counts: None,
            observed_at: Instant::now(),
        });
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("empty /slots must not zero capacity, got {other:?}"),
        }
    }

    // ---- ADR-025: max_parallel: auto ----

    #[test]
    fn auto_resolves_to_observed_total() {
        // max_parallel: auto, last /slots says total=4. One reservation held:
        // base 4 -> 3 free -> dispatchable. (Fallback 1 would block.)
        let bs = vec![backend_auto("b1", 0)];
        let st = states_with_slots("b1", 4, 0);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("auto base must be the observed total, got {other:?}"),
        }
    }

    #[test]
    fn auto_falls_back_to_one_without_observation() {
        // max_parallel: auto but no /slots observation -> capacity 1 (no
        // data). One reservation held -> 0 free -> not dispatchable.
        let bs = vec![backend_auto("b1", 0)];
        let st = states_with(&[("b1", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::NothingDispatchable => {}
            other => panic!("auto fallback must be 1, got {other:?}"),
        }
    }

    #[test]
    fn auto_stacks_with_use_slots_for_capacity_ceiling() {
        // auto base = 4 (observed total); the busy ceiling (total - busy = 0)
        // must reduce capacity below the base.
        let mut b = backend_auto("b1", 0);
        b.use_slots_for_capacity = true;
        let bs = vec![b];
        let st = states_with_slots("b1", 4, 4);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::NothingDispatchable => {}
            other => panic!("ceiling must stack over auto base, got {other:?}"),
        }
    }

    // ---- ADR-021: multimodal eligibility ----

    /// Backend with an explicit multimodal capability declaration.
    fn backend_mm(
        id: &str,
        rank: u32,
        max_parallel: u32,
        multimodal: Option<bool>,
    ) -> BackendConfig {
        let mut b = backend(id, rank, max_parallel);
        b.multimodal = multimodal;
        b
    }

    #[test]
    fn vision_request_skips_text_only_backend() {
        // b1 is the better rank but text-only; the image request must fall
        // through to the capable b2 instead of being dropped. b2 becomes
        // the best *eligible* rank, so quality selects it directly.
        let bs = vec![backend_mm("b1", 0, 1, Some(false)), backend("b2", 1, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Quality);
        match decide(&input_vision(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2");
            }
            other => panic!("vision request must use the capable backend, got {other:?}"),
        }
    }

    #[test]
    fn unspecified_multimodal_is_not_restricted() {
        // User caveat: an unset capability never restricts routing — an
        // image request still goes to a backend with no `multimodal` key.
        let bs = vec![backend("b1", 0, 1)]; // multimodal: None
        let st = states_with(&[("b1", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Quality);
        match decide(&input_vision(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("unset capability must not restrict, got {other:?}"),
        }
    }

    #[test]
    fn explicit_true_multimodal_backend_receives_vision_requests() {
        let bs = vec![backend_mm("b1", 0, 1, Some(true))];
        let st = states_with(&[("b1", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Quality);
        match decide(&input_vision(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("Some(true) must behave like unset, got {other:?}"),
        }
    }

    #[test]
    fn text_requests_reach_text_only_backend() {
        // The restriction is one-directional: `multimodal: false` only
        // excludes image requests.
        let bs = vec![backend_mm("b1", 0, 1, Some(false))];
        let st = states_with(&[("b1", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1"], Strategy::Quality);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("text-only backend must serve text requests, got {other:?}"),
        }
    }

    #[test]
    fn vision_request_without_capable_backend_is_not_dispatchable() {
        // All targets text-only: nothing eligible (has_eligible agrees, so
        // the queue reports NoEligibleBackend rather than NoCapacity).
        let bs = vec![
            backend_mm("b1", 0, 1, Some(false)),
            backend_mm("b2", 1, 1, Some(false)),
        ];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Quality);
        let inp = input_vision(at(0), &bs, &p, &st, &r, None, None);
        assert!(matches!(decide(&inp), PolicyOutcome::NothingDispatchable));
        assert!(!has_eligible(&inp));
    }

    #[test]
    fn vision_request_spills_off_text_only_affinity_node() {
        // Affinity points at the text-only b1; the image request must go to
        // the capable b2 (affinity is a hint, never a pin).
        let bs = vec![backend_mm("b1", 0, 1, Some(false)), backend("b2", 1, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Balanced);
        let aff = "b1".to_string();
        match decide(&input_vision(at(0), &bs, &p, &st, &r, Some(&aff), None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b2"),
            other => panic!("affinity must not pin a text-only backend, got {other:?}"),
        }
    }

    // ---- quality ----

    #[test]
    fn quality_picks_best_rank_when_free() {
        let bs = vec![backend("b1", 2, 1), backend("b2", 1, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Quality);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2");
                assert_eq!(d.reason, PolicyReason::BestRankedFree);
            }
            other => panic!("expected selection, got {other:?}"),
        }
    }

    #[test]
    fn quality_waits_for_best_within_budget() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]); // best tier full
        let mut p = profile(&["b1", "b2"], Strategy::Quality);
        p.wait_for_better_model_ms = 60_000;
        match decide(&input(at(1_000), &bs, &p, &st, &r, None, Some(at(0)))) {
            PolicyOutcome::WaitBetterModel { budget_left } => {
                assert!(budget_left > Duration::from_secs(58));
            }
            other => panic!("expected WaitBetterModel, got {other:?}"),
        }
    }

    #[test]
    fn quality_falls_back_after_budget_expires() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]);
        let mut p = profile(&["b1", "b2"], Strategy::Quality);
        p.wait_for_better_model_ms = 60_000;
        // queued 61s ago -> budget exhausted
        match decide(&input(at(61_000), &bs, &p, &st, &r, None, Some(at(0)))) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2");
                assert_eq!(d.reason, PolicyReason::QualityFallback);
            }
            other => panic!("expected fallback selection, got {other:?}"),
        }
    }

    #[test]
    fn quality_zero_budget_falls_back_immediately() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1", "b2"], Strategy::Quality); // budget 0
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b2"),
            other => panic!("expected immediate fallback, got {other:?}"),
        }
    }

    #[test]
    fn quality_floor_excludes_worse_rank() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 3, 1)];
        let st = states_with(&[("b1", NodeHealth::Unavailable), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let mut p = profile(&["b1", "b2"], Strategy::Quality);
        p.max_rank = Some(2); // floor: rank <= 2
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::NothingDispatchable => {}
            other => panic!("b2 must be excluded by the floor, got {other:?}"),
        }
    }

    #[test]
    fn quality_all_full_is_nothing_dispatchable() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1), ("b2", 1)]);
        let p = profile(&["b1", "b2"], Strategy::Quality);
        assert!(matches!(
            decide(&input(at(0), &bs, &p, &st, &r, None, None)),
            PolicyOutcome::NothingDispatchable
        ));
        assert!(has_eligible(&input(at(0), &bs, &p, &st, &r, None, None)));
    }

    #[test]
    fn quality_affinity_tiebreaks_within_same_rank() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 1, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Quality);
        // Without affinity: id tie-break picks b1.
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("{other:?}"),
        }
        // With affinity for b2: b2 wins the tier.
        let aff = "b2".to_string();
        match decide(&input(at(0), &bs, &p, &st, &r, Some(&aff), None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2");
                assert_eq!(d.reason, PolicyReason::AffinityPreferred);
            }
            other => panic!("{other:?}"),
        }
    }

    // ---- balanced ----

    #[test]
    fn balanced_prefers_fast_free_node_at_equal_rank() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 1, 1)];
        let mut st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        st.get_mut("b1").unwrap().probe_latency = Some(Duration::from_millis(500));
        st.get_mut("b2").unwrap().probe_latency = Some(Duration::from_millis(50));
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2", "faster node wins at equal rank");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn balanced_affinity_wins_when_better_rank_node_is_busy_and_slow() {
        // b1: better rank but 50% occupied and slow; b2: affinity, idle, fast.
        let bs = vec![backend("b1", 1, 2), backend("b2", 3, 1)];
        let mut st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        st.get_mut("b1").unwrap().probe_latency = Some(Duration::from_millis(400));
        st.get_mut("b2").unwrap().probe_latency = Some(Duration::from_millis(20));
        let r = res(&[("b1", 1)]); // b1 half occupied
        let p = profile(&["b1", "b2"], Strategy::Balanced);
        let aff = "b2".to_string();
        match decide(&input(at(0), &bs, &p, &st, &r, Some(&aff), None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2");
                assert_eq!(d.reason, PolicyReason::AffinityPreferred);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn balanced_quality_still_wins_over_affinity_when_much_better() {
        // Both idle and fast; b1 two ranks better. Affinity bonus (1.0) must
        // not outweigh the quality gap (2.0).
        let bs = vec![backend("b1", 1, 1), backend("b3", 3, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b3", NodeHealth::Healthy)]);
        let r = res(&[]);
        let p = profile(&["b1", "b3"], Strategy::Balanced);
        let aff = "b3".to_string();
        match decide(&input(at(0), &bs, &p, &st, &r, Some(&aff), None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b1", "big quality gap beats affinity");
                assert_eq!(d.reason, PolicyReason::BalancedScore);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn balanced_never_selects_busy_node_even_with_affinity() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]); // affinity backend full
        let p = profile(&["b1", "b2"], Strategy::Balanced);
        let aff = "b1".to_string();
        match decide(&input(at(0), &bs, &p, &st, &r, Some(&aff), None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b2"),
            other => panic!("{other:?}"),
        }
    }

    // ---- throughput ----

    #[test]
    fn throughput_prefers_most_free_capacity_over_rank() {
        // b1: better rank but half occupied (ratio 0.5); b2: idle (ratio 1.0).
        let bs = vec![backend("b1", 1, 2), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1", "b2"], Strategy::Throughput);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => {
                assert_eq!(d.backend_id, "b2", "earliest-available capacity wins");
                assert_eq!(d.reason, PolicyReason::ThroughputFreeCapacity);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn throughput_capacity_tie_prefers_better_rank() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]); // both ratio 1.0
        let p = profile(&["b1", "b2"], Strategy::Throughput);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn throughput_full_best_node_is_excluded() {
        let bs = vec![backend("b1", 1, 1), backend("b2", 2, 1)];
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[("b1", 1)]);
        let p = profile(&["b1", "b2"], Strategy::Throughput);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b2"),
            other => panic!("{other:?}"),
        }
    }

    // ---- cross-cutting ----

    #[test]
    fn floor_applies_to_all_strategies() {
        for strategy in [Strategy::Quality, Strategy::Balanced, Strategy::Throughput] {
            let bs = vec![backend("b1", 5, 1)]; // only backend, rank 5
            let st = states_with(&[("b1", NodeHealth::Healthy)]);
            let r = res(&[]);
            let mut p = profile(&["b1"], strategy);
            p.max_rank = Some(2);
            assert!(
                matches!(
                    decide(&input(at(0), &bs, &p, &st, &r, None, None)),
                    PolicyOutcome::NothingDispatchable
                ),
                "floor must exclude rank-5 backend for {strategy:?}"
            );
        }
    }

    #[test]
    fn unhealthy_and_disabled_backends_are_never_eligible() {
        let bs = vec![backend("b1", 1, 1), {
            let mut b = backend("b2", 1, 1);
            b.enabled = false;
            b
        }];
        let st = states_with(&[("b1", NodeHealth::Unavailable), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        for strategy in [Strategy::Quality, Strategy::Balanced, Strategy::Throughput] {
            let p = profile(&["b1", "b2"], strategy);
            assert!(matches!(
                decide(&input(at(0), &bs, &p, &st, &r, None, None)),
                PolicyOutcome::NothingDispatchable
            ));
            assert!(!has_eligible(&input(at(0), &bs, &p, &st, &r, None, None)));
        }
    }

    #[test]
    fn decisions_are_deterministic() {
        let bs = vec![backend("b2", 1, 1), backend("b1", 1, 1)]; // note: b2 first
        let st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let r = res(&[]);
        for strategy in [Strategy::Quality, Strategy::Balanced, Strategy::Throughput] {
            let p = profile(&["b1", "b2"], strategy);
            let first = decide(&input(at(0), &bs, &p, &st, &r, None, None));
            let second = decide(&input(at(0), &bs, &p, &st, &r, None, None));
            match (first, second) {
                (PolicyOutcome::Selected(a), PolicyOutcome::Selected(b)) => {
                    assert_eq!(a.backend_id, b.backend_id, "deterministic for {strategy:?}");
                    assert_eq!(a.backend_id, "b1", "id tie-break despite input order");
                }
                _ => panic!("expected selections for {strategy:?}"),
            }
        }
    }

    #[test]
    fn missing_latency_samples_are_not_penalised() {
        // b1 has samples (slow), b2 has none. Neither has an advantage from
        // latency; equal ranks -> id tie-break picks b1. Missing metrics must
        // never mark a node worse.
        let bs = vec![backend("b1", 1, 1), backend("b2", 1, 1)];
        let mut st = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        st.get_mut("b1").unwrap().probe_latency = Some(Duration::from_millis(900));
        let r = res(&[]);
        let p = profile(&["b1", "b2"], Strategy::Balanced);
        match decide(&input(at(0), &bs, &p, &st, &r, None, None)) {
            PolicyOutcome::Selected(d) => assert_eq!(d.backend_id, "b1"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn avoid_excludes_failed_backends() {
        // ADR-009: a request that failed on b1 (connection level) must be
        // retried on a different backend.
        let bs = vec![backend("b1", 1, 1), backend("b2", 1, 1)];
        let prof = profile(&["b1", "b2"], Strategy::Quality);
        let states = states_with(&[("b1", NodeHealth::Healthy), ("b2", NodeHealth::Healthy)]);
        let reservations = HashMap::new();
        let mut inp = input(
            Instant::now(),
            &bs,
            &prof,
            &states,
            &reservations,
            None,
            None,
        );
        // Without avoid: tie-break by id picks b1.
        let selected = |o: PolicyOutcome| match o {
            PolicyOutcome::Selected(d) => d,
            other => panic!("expected a selection, got {other:?}"),
        };
        let d = selected(decide(&inp));
        assert_eq!(d.backend_id, "b1");
        // With b1 avoided: b2 wins.
        let avoid_one = vec!["b1".to_string()];
        inp.avoid = &avoid_one;
        let d = selected(decide(&inp));
        assert_eq!(d.backend_id, "b2");
        // Avoiding everything: nothing dispatchable.
        let avoid_all = vec!["b1".to_string(), "b2".to_string()];
        inp.avoid = &avoid_all;
        assert!(matches!(decide(&inp), PolicyOutcome::NothingDispatchable));
    }
}
