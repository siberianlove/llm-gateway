# Acceptance criteria

Mark each criterion PASS only with evidence (test name, command, manual check). Use BLOCKED with a reason when external hardware/client access is unavailable.

| ID | Requirement | Status | Evidence / notes |
|---|---|---|---|
| A-01 | Clients use one OpenAI-compatible base URL | PASS | api::chat integration tests hit a single `{base}/v1/chat/completions`; real-server smoke (WORK_LOG S5) |
| A-02 | `/v1/models` lists virtual routing profiles | PASS | api::chat::models_lists_profiles_and_aliases; smoke: 3 profiles + alias |
| A-03 | Default unsuffixed alias maps to configured profile | PASS | api::chat::models_lists_profiles_and_aliases (alias id present); config::alias_resolution |
| A-04 | Quantization preference is explicitly configured | PASS | config::quality_rank_required_at_parse; `backends[].quality_rank` + `quantization` in schema/README |
| A-05 | Quality profile prefers higher-ranked available deployment | PASS | policy::quality_picks_best_rank_when_free; scheduler selects best free rank |
| A-06 | Balanced profile considers quality, wait, utilization, affinity | PASS | policy::balanced_prefers_fast_free_node_at_equal_rank, balanced_affinity_wins_when_better_rank_node_is_busy_and_slow, balanced_quality_still_wins_over_affinity_when_much_better |
| A-07 | Throughput profile uses available capacity without ignoring quality floor | PASS | policy::throughput_prefers_most_free_capacity_over_rank, throughput_full_best_node_is_excluded, floor_applies_to_all_strategies |
| A-08 | Chat affinity is soft; busy previous node spills to another suitable free node | PASS | scheduler::affinity_does_not_pin_busy_backend, quality_waits_for_best_within_budget, quality_falls_back_after_budget_expires; policy::balanced_never_selects_busy_node_even_with_affinity |
| A-09 | Same identified chat is serialized by default | PASS | scheduler::same_session_serialized; session_pending_cap_enforced |
| A-10 | Requests without session ID remain routable without invented affinity | PASS | scheduler::single_slot_race_no_double_reservation (all keyless); affinity::tests::extraction_empty_everywhere_is_none |
| A-11 | All nodes unavailable: accepted requests wait in bounded queue | PASS | scheduler::recovery_dispatches_queued_requests (held while node Unknown), queue_full_rejects_with_retry_after (bounded); queue::tests::bounded_rejects_overflow |
| A-12 | Node recovery dispatches eligible queued requests | PASS | scheduler::recovery_dispatches_queued_requests |
| A-13 | Queue-full response is controlled and OpenAI-shaped | PASS | api::chat::chat_queue_full_returns_429_with_retry_after; scheduler::queue_full_rejects_with_retry_after |
| A-14 | Queue timeout and client cancellation remove pending requests | PASS | scheduler::queued_request_deadline_times_out, queue_wait_timeout_is_independent_of_total_deadline, cancel_queued_request_removes_it, shutdown_cancels_queued_backlog; api::chat stream_client_disconnect_cancels_upstream |
| A-15 | Streaming SSE is forwarded without full buffering | PASS | api::chat::chat_stream_passthrough_preserves_frames_and_done; backend::stream_passthrough_preserves_bytes |
| A-16 | Client disconnect cancels upstream and frees capacity | PASS | api::chat::stream_client_disconnect_cancels_upstream; backend::chat_cancel_during_request; smoke: queued request cancelled on curl disconnect |
| A-17 | No retry occurs after stream output is committed | PASS | api::chat::tests::no_retry_after_stream_bytes_committed (mid-stream upstream failure after committed bytes: stream terminates, upstream contacted exactly once); real-node smoke (WORK_LOG S10): live stream passthrough with `[DONE]` |
| A-18 | Dashboard shows global active and queued totals | PASS | api::ui::dashboard_served_at_ui_and_root; live render (WORK_LOG S7): cards Active/Queued |
| A-19 | Dashboard shows per-node/model active versus capacity | PASS | api::ui live render: node cards with active/capacity; scheduler::snapshot_reports_monitor_health |
| A-20 | Dashboard shows offline nodes and queued requests while all nodes are down | PASS | live render (WORK_LOG S7): "All nodes unavailable." banner + node grid while backends down |
| A-21 | Dashboard updates automatically or by documented polling | PASS | 2s polling with AbortController (src/api/ui/index.html); documented in README |
| A-22 | No Redis or database is required | PASS | Structural: no Redis/DB deps in Cargo.toml; single-process in-memory design (ADR-001) |
| A-23 | Runtime queue/affinity loss on restart is documented | PASS | README "Limitations" (in-memory state) + ADR-001/004 |
| A-24 | Logs do not expose prompt bodies, API keys, or raw session IDs | PASS | Phase 9 redaction audit (every info!/warn!/error!/debug! site; ADR-018); sessions only via affinity::redacted_label keyed digest; affinity::tests::keyed_labels_are_stable_and_redacted; admin_config_dump_never_renders_token |
| A-25 | README provides config validation, startup, and client connection steps | PASS | README.md: build/run/`--check-config`, endpoint table, auth model, config reference, client usage |
| A-26 | Chained gateways: upstream can cap dispatch at the downstream's real capacity via llama.cpp-compatible `/slots` (opt-in `use_slots_for_capacity`, ADR-020) | PASS | policy::tests::slots_ceiling_* (×4); api::admin::tests::slots_endpoint_reports_llama_cpp_shape, slots_endpoint_shows_reservations_as_busy; live A→B stand run_demo_slots.py (WORK_LOG Session 12) |
| A-27 | Image requests avoid text-only backends; unset `multimodal` imposes no restriction; no capable backend → 400 at submit (ADR-021) | PASS | config::multimodal_defaults_unset_and_explicit_values_parse; policy::vision_request_* (×5 incl. affinity spill); api::chat::requires_vision_scan_detects_image_parts, vision_request_without_capable_backend_returns_400, vision_request_reaches_unrestricted_backend (WORK_LOG Session 13) |
| A-28 | Empty `/slots` arrays never zero a backend's capacity; lazy backends still receive their first request (ADR-022) | PASS | monitor::parse_slot_counts_tolerant (`[]` → None); policy::empty_slots_array_falls_back_to_quota (WORK_LOG Session 16) |
| A-29 | A backend with multiple addresses uses them in strict priority order and fails over to the next address on connection failure before any byte reaches the client; backend unavailable only when every address is down (ADR-023) | PASS | config::endpoints_list_parses_with_priority_order + 5 more; monitor::per_address_health_and_active_endpoint; scheduler::snapshot_reports_active_base_url; api::chat::chat_fails_over_to_next_endpoint_on_connect_failure, chat_dispatches_to_monitor_active_endpoint (WORK_LOG Session 17) |