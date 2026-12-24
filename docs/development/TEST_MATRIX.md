# Test matrix

| Area | Scenario | Test type | Status | Test name / evidence |
|---|---|---|---|---|
| Config | duplicate node/profile IDs rejected | unit | PASS | config::tests::duplicate_backend_id_rejected, duplicate_profile_id_rejected |
| Config | invalid URL, zero capacity, unknown profile target rejected | unit | PASS | invalid_endpoint_rejected, zero_capacity_rejected, unknown_profile_target_rejected |
| Config | alias resolution + collision + unknown target | unit | PASS | alias_resolution, alias_to_unknown_profile_rejected, alias_collision_with_profile_id_rejected |
| Config | non-loopback bind requires token or insecure flag | unit | PASS | non_loopback_bind_requires_token_or_flag, loopback_bind_needs_no_token |
| Config | defaults applied when sections omitted | unit | PASS | minimal_valid_config |
| Config | quality_rank required, strategy enum, deny_unknown_fields | unit | PASS | quality_rank_required_at_parse, bad_strategy_rejected, unknown_fields_rejected |
| Config | queue/session limits >= 1, session header charset | unit | PASS | zero_queue_limits_rejected, bad_session_header_rejected |
| Config | sample examples/gateway.yaml validates | unit | PASS | example_sample_config_validates |
| CLI | --version / --check-config / server smoke / SIGTERM drain | manual | PASS | see WORK_LOG 2026-12-17 session 1 |
| Models API | profiles and alias listed; unroutable IDs omitted | integration | NOT TESTED | |
| Routing | best-ranked free backend selected for quality | unit | PASS | policy tests: quality_picks_best_rank_when_free, quality_zero_budget_falls_back_immediately; scheduler: single_slot_race_no_double_reservation |
| Routing | busy preferred backend spills to available acceptable backend | unit | PASS | policy tests: quality_waits_for_best_within_budget, quality_falls_back_after_budget_expires; scheduler: affinity_prefers_last_successful_backend |
| Routing | affinity only breaks ties / never pins a busy backend | unit | PASS | scheduler tests: affinity_prefers_last_successful_backend, quality_affinity_breaks_ties_within_best_rank, affinity_does_not_pin_busy_backend; policy tests: balanced_never_selects_busy_node_even_with_affinity; affinity::tests: affinity_ttl_expiry, affinity_bounded_eviction, affinity_remove_session |
| Routing | quality floor enforced | unit | PASS | policy tests: quality_floor_excludes_worse_rank, floor_applies_to_all_strategies |
| Routing | profile fallback wait budget expires | unit with fake clock | PASS | policy tests: quality_waits_for_best_within_budget, quality_falls_back_after_budget_expires (injected Instants) |
| Routing | balanced: composite score (quality/capacity/latency/affinity), deterministic | unit | PASS | policy tests: balanced_prefers_fast_free_node_at_equal_rank, balanced_affinity_wins_when_better_rank_node_is_busy_and_slow, balanced_quality_still_wins_over_affinity_when_much_better, balanced_never_selects_busy_node_even_with_affinity, missing_latency_samples_are_not_penalised |
| Routing | throughput: most free capacity above floor, no overload of full best node | unit | PASS | policy tests: throughput_prefers_most_free_capacity_over_rank, throughput_capacity_tie_prefers_better_rank, throughput_full_best_node_is_excluded |
| Routing | decisions deterministic (id tie-break, input-order independent) | unit | PASS | policy tests: decisions_are_deterministic, unhealthy_and_disabled_backends_are_never_eligible |
| API | GET /v1/models lists profiles + aliases (routable ids only) | integration | PASS | api::chat::models_lists_profiles_and_aliases; smoke: 3 profiles + alias |
| API | non-stream chat passthrough (body + usage preserved) | integration | PASS | api::chat::chat_non_stream_success_passthrough |
| API | SSE passthrough preserves frames and `[DONE]` | integration | PASS | api::chat::chat_stream_passthrough_preserves_frames_and_done |
| API | validation errors: bad JSON 400, unknown model 404, missing/empty messages 400 | integration | PASS | api::chat::chat_validation_errors |
| API | upstream error status preserved with OpenAI envelope | integration | PASS | api::chat::chat_upstream_error_status_preserved |
| API | queue full -> 429 + Retry-After | integration | PASS | api::chat::chat_queue_full_returns_429_with_retry_after |
| API | oversized body -> 413 + OpenAI envelope (request_too_large) | integration | PASS | api::chat::chat_oversized_body_returns_413_with_envelope (DefaultBodyLimit + body_limit_envelope, ADR-018) |
| API | one retry on connect failure, on a different backend (ADR-009) | integration | PASS | api::chat::retry_on_connect_failure_uses_different_backend; policy::avoid_excludes_failed_backends |
| API | client disconnect cancels queued request and upstream stream | integration | PASS | api::chat::stream_client_disconnect_cancels_upstream; smoke: queued request cancelled on curl disconnect |
| API | error envelope shapes + status/Retry-After mapping | unit | PASS | api::errors::statuses_and_retry_after; error::tests |
| Admin | bearer auth: 401 no/wrong token, 200 correct (case-insensitive scheme) | integration | PASS | api::admin::admin_requires_bearer_when_token_set |
| Admin | no-token admin allowed on loopback only | integration | PASS | api::admin::admin_loopback_without_token_is_allowed |
| Admin | config dump never renders admin token (allowlist) | integration | PASS | api::admin::admin_config_dump_never_renders_token; smoke: 0 token occurrences |
| Admin | status snapshot matches scheduler under load (1 active + 1 queued) | integration | PASS | api::admin::admin_status_matches_scheduler_under_load |
| Metrics | Prometheus format + per-backend series | integration | PASS | api::admin::metrics_prometheus_format |
| Config | admin token precedence: YAML > token_env env var; empty ignored | unit | PASS | config::resolve_admin_token_precedence |
| UI | dashboard served at /ui and / (text/html, embedded) | integration | PASS | api::ui::dashboard_served_at_ui_and_root |
| UI | shell public without token; /admin/* stays protected | integration | PASS | api::ui::dashboard_shell_is_public_even_with_token |
| UI | live render: cards/node-grid/banner/empty-states/tabs | manual (browser) | PASS | Session 7 live verification (debug binary, loopback) |
| Sessions | same session has at most one active request | concurrency | PASS | scheduler::tests::same_session_serialized; queue::tests::select_skips_session_blocked_entries |
| Sessions | no-session requests do not collide | unit | PASS | scheduler::tests::single_slot_race_no_double_reservation (all keyless); affinity::tests::extraction_empty_everywhere_is_none, normalization_rules, keyed_labels_are_stable_and_redacted |
| Sessions | session-key precedence + normalization + redaction | unit | PASS | affinity::tests::extraction_precedence_configured_header_wins, extraction_falls_back_to_metadata, extraction_empty_everywhere_is_none |
| Shutdown | drain cancels backlog, rejects after shutdown, token stops actor | concurrency | PASS | scheduler::tests::shutdown_cancels_queued_backlog |
| Snapshot | dashboard snapshot reports monitor health + counts | unit | PASS | scheduler::tests::snapshot_reports_monitor_health |
| Queue | all nodes offline retains request while within limits | integration | PASS | scheduler::tests::recovery_dispatches_queued_requests (held while node Unknown), queue_full_rejects_with_retry_after (bounded), queue::tests::bounded_rejects_overflow |
| Queue | backend recovery dispatches queue | integration | PASS | scheduler::tests::recovery_dispatches_queued_requests |
| Queue | queue-full returns controlled error | integration | PASS | scheduler::tests::queue_full_rejects_with_retry_after (RejectReason::QueueFull{retry_after_secs:5}) |
| Queue | timeout/cancel removes request | concurrency | PASS | scheduler::tests::queued_request_deadline_times_out, cancel_queued_request_removes_it, shutdown_cancels_queued_backlog; queue::tests::expired_entries_are_removed_and_returned, remove_by_id |
| Queue | queue-wait timeout is independent of total deadline (timeout matrix) | unit | PASS | scheduler::tests::queue_wait_timeout_is_independent_of_total_deadline (short queue_wait + long total -> TimedOut from wait budget only, ADR-008/018) |
| Queue | aging prevents starvation | unit with fake clock | PASS | queue::tests::aging_overcomes_priority_gap, select_respects_fifo_and_priority, select_tie_breaks_fifo |
| Capacity | simultaneous schedulers cannot reserve one slot twice | concurrency | PASS | scheduler::tests::single_slot_race_no_double_reservation (4 racing submits, 1 slot) |
| Capacity | every terminal path releases slot once | unit/integration | PASS | scheduler::tests::exactly_once_release_on_duplicate_complete (duplicate + error completes are no-ops) |
| Monitor | health 200/503/timeout and recovery | integration | PASS | monitor tests: healthy_node_marked_healthy, unavailable_after_failure_threshold, recovery_after_unavailable, connect_refused_marks_unavailable, probe_timeout_is_bounded, monitor_loop_marks_and_recovers_with_backoff |
| Monitor | optional slots/metrics unavailable is not node offline | integration | PASS | missing_optional_endpoints_do_not_mark_offline, slots_and_metrics_captured_when_present, prometheus_parser_ignores_comments_and_labels |
| Proxy | Backend auth: configured Authorization sent to upstream | integration | PASS | backend::tests::chat_sends_configured_authorization (200 with header, 401 without), monitor::tests::probe_sends_configured_authorization, api::chat::tests::chat_forwards_backend_authorization (end-to-end) |
| Config | Backend authorization resolution + validation (ADR-019) | unit | PASS | config::tests::resolve_secret_precedence, backend_authorization_literal_accepted, backend_authorization_control_chars_rejected |
| Security | Backend authorization never rendered by /admin/config | unit | PASS | api::admin::tests::admin_config_dump_never_renders_backend_authorization (value absent; boolean flag only) |
| Proxy | non-stream success and error mapping | integration | PASS | backend tests: chat_success_returns_json_and_rewrites_model, chat_upstream_error_maps_status, chat_connect_refused_is_unreachable |
| Proxy | SSE frames, `[DONE]`, passthrough | integration | PASS (partial) | stream_passthrough_preserves_bytes; split-frame/backpressure edge cases deferred to Phase 6 integration suite |
| Proxy | client disconnect cancels upstream | integration | PASS (client-level) | chat_cancel_during_request (CancellationToken aborts in-flight upstream call); end-to-end HTTP disconnect in Phase 6 |
| Proxy | no retry after first downstream stream bytes | integration | PASS | api::chat::tests::no_retry_after_stream_bytes_committed (hit counter == 1 after mid-stream failure post-commit) |
| Dashboard | counts equal scheduler snapshot | integration/UI | NOT TESTED | |
| Security | prompt/auth/session data redacted from logs/UI | tests/review | PASS | Phase 9 audit of every info!/warn!/error!/debug! site (no prompt bodies, no tokens; sessions only via affinity::redacted_label keyed digest); ActivityEntry/config-dump carry metadata only; affinity::tests::keyed_labels_are_stable_and_redacted; ADR-018 |
| Shutdown | stop accepting, drain, cancel, discard queued | integration | NOT TESTED | |
| Config | `use_slots_for_capacity` defaults off; opt-in parses (ADR-020) | unit | PASS | config::tests::use_slots_for_capacity_defaults_off_and_opt_in_parses |
| Monitor | `/slots` parsing tolerant of llama.cpp shapes and garbage; empty array = no observation (ADR-020/022) | unit | PASS | monitor::tests::parse_slot_counts_tolerant (array of objects; `[1,2,3]`/`{}`/`""`/`[]` → None = no cap), slots_and_metrics_captured_when_present (counts captured) |
| Capacity | `/slots` ceiling can reduce capacity, never increase (ADR-020) | unit | PASS | policy::tests::slots_ceiling_can_reduce_capacity, slots_ceiling_never_increases_capacity, slots_observation_ignored_when_flag_off, slots_ceiling_falls_back_without_observation |
| Capacity | empty `/slots` array never zeroes capacity — lazy backend still gets its first request (ADR-022) | unit | PASS | monitor::tests::parse_slot_counts_tolerant (`[]` → None); policy::tests::empty_slots_array_falls_back_to_quota |
| Proxy | `GET /slots` serves llama.cpp shape; reservations shown busy; admin auth (ADR-020) | integration | PASS | api::admin::tests::slots_endpoint_reports_llama_cpp_shape, slots_endpoint_shows_reservations_as_busy, admin_requires_bearer_when_token_set (/slots 401/200) |
| Chain | upstream queues instead of over-committing into downstream hidden queue (ADR-020) | live demo | PASS | chain_demo/run_demo_slots.py on A→B stand (WORK_LOG Session 12): A queued reason=no_capacity while B externally saturated; B queue flat; dispatch on recovery |
| Config | `multimodal` unset = no restriction; `true`/`false` parse (ADR-021) | unit | PASS | config::tests::multimodal_defaults_unset_and_explicit_values_parse |
| Routing | image requests skip `multimodal: false` backends; unset/`true` unrestricted; one-directional (text still reaches text-only) (ADR-021) | unit | PASS | policy::tests::vision_request_skips_text_only_backend, unspecified_multimodal_is_not_restricted, explicit_true_multimodal_backend_receives_vision_requests, text_requests_reach_text_only_backend, vision_request_without_capable_backend_is_not_dispatchable, vision_request_spills_off_text_only_affinity_node |
| API | vision scan of content parts (image_url / non-text; images never fetched) | unit | PASS | api::chat::tests::requires_vision_scan_detects_image_parts |
| API | image request with no capable backend → 400 `vision_not_supported` at submit (ADR-021) | integration | PASS | api::chat::tests::vision_request_without_capable_backend_returns_400; api::errors::statuses_and_retry_after (400 mapping) |
| API | image request routes to backend with unset capability (user caveat) | integration | PASS | api::chat::tests::vision_request_reaches_unrestricted_backend |
| Config | ordered `endpoints` list: priority order, mixed plain/detailed forms, per-address auth override + backend-level inheritance (ADR-023) | unit | PASS | config::tests::endpoints_list_parses_with_priority_order, endpoint_auth_inherits_backend_authorization |
| Config | `endpoint`+`endpoints` together, missing address, invalid URL in list, per-address control chars rejected (ADR-023) | unit | PASS | config::tests::endpoint_and_endpoints_together_rejected, missing_all_endpoints_rejected, invalid_url_in_endpoints_rejected, endpoint_authorization_control_chars_rejected |
| Routing | per-address health: a dead high-priority address does not take the backend down; active = first healthy (ADR-023) | unit | PASS | monitor::tests::per_address_health_and_active_endpoint |
| Routing | snapshot exposes the active address (`active_base_url`) (ADR-023) | unit | PASS | scheduler::tests::snapshot_reports_active_base_url |
| Proxy | connection failure fails over to the next address before commit; dispatch starts from the monitor's active address (ADR-023) | integration | PASS | api::chat::tests::chat_fails_over_to_next_endpoint_on_connect_failure, chat_dispatches_to_monitor_active_endpoint |
| Config | `check_slots_before_dispatch` defaults off; requires `slots_path` + `use_slots_for_capacity` (ADR-024) | unit | PASS | config::tests::check_slots_before_dispatch_defaults_off_and_validates_deps |
| Monitor | fresh `/slots` read parses like the periodic observation; `[]`/404/no-path fail open; `update_slots` feeds the policy view (ADR-024) | unit | PASS | monitor::tests::fetch_slot_counts_fresh_read_and_fail_open, update_slots_feeds_observation |
| Scheduler | `Yield` releases the reservation exactly once, writes no activity entry, freed capacity serves the next submission; duplicate/unknown yields are no-ops (ADR-024) | unit | PASS | scheduler::tests::yield_releases_without_activity |
| Dispatch | busy backend is not dispatched to: assignment yielded, request re-queued avoiding it; free slot passes; check fails open on missing `/slots` (ADR-024) | integration | PASS | api::chat::tests::jit_check_defers_busy_backend_to_alternate, jit_check_proceeds_when_slot_free, jit_check_fail_open_when_slots_missing |
| Dispatch | all backends busy → deferrals settle in the queue; fed-back observations bound JIT reads (no yield/resubmit hot loop) (ADR-024) | integration | PASS | api::chat::tests::jit_check_all_busy_settles_in_queue |
| Scheduler | snapshot lists in-flight requests (id/backend/profile/redacted session/stream); queued request becomes the listed one after completion (Session 20) | unit | PASS | scheduler::tests::snapshot_lists_active_requests |
| Admin | `/admin/status` exposes `active_requests` for the running request under load; raw session ids never leak (Session 20) | integration | PASS | api::admin::tests::admin_status_matches_scheduler_under_load |
| UI | dashboard serves the Active view (in-flight visibility) (Session 20) | integration | PASS | api::ui::tests::dashboard_served_at_ui_and_root |
| Backend | `metrics_from_response` reads `usage.{prompt,completion}_tokens` + llama.cpp `timings.{prompt,predicted}_per_second`; partial/missing data stays empty (Session 22) | unit | PASS | backend::tests::metrics_from_response_extracts_usage_and_timings |
| Backend | `UsageProbe` captures the terminal usage frame even when split across chunks; content frames ignored; forwarded bytes untouched (Session 22) | unit | PASS | backend::tests::usage_probe_captures_split_usage_frame |
| Scheduler | `complete_with_metrics` records metrics + finish time in the activity entry; plain `complete` records none; snapshot exposes `finished_ago_ms` (Session 22) | unit | PASS | scheduler::tests::complete_records_metrics_and_finish_age |
| Dispatch | non-stream: usage/timings captured into the activity ring and served by `/admin/status`; client body unchanged (Session 22) | integration | PASS | api::chat::tests::chat_non_stream_records_metrics_in_activity |
| Dispatch | stream: terminal usage frame captured by the probe; all frames pass through byte-for-byte incl. `[DONE]` (Session 22) | integration | PASS | api::chat::tests::chat_stream_records_metrics_from_usage_frame |
| UI | dashboard shell carries the Activity metrics columns and human-readable uptime (Session 22) | integration | PASS | api::ui::tests::dashboard_served_at_ui_and_root |
| Scheduler | snapshot carries backend `/slots` occupancy (`slots_busy`/`slots_total`); without a valid observation the fields stay `None` (ADR-020/022, Session 23) | unit | PASS | scheduler::tests::snapshot_reports_slot_occupancy |
| UI | Nodes table + Overview cards render slot occupancy with a BUSY badge (Session 23) | integration | PASS | api::ui::tests::dashboard_served_at_ui_and_root (slots_busy + column header); live browser check WORK_LOG Session 23 |
| Config | `probe_slots_interval` defaults on; per-backend `false` parses (Session 24) | unit | PASS | config::tests::probe_slots_interval_defaults_on_and_opt_out_parses |
| Monitor | `probe_slots_interval: false` skips the interval `/slots` poll; `/health` + `/metrics` unaffected (Session 24) | integration | PASS | monitor::tests::interval_slots_probe_disabled_skips_slots; live demo: mock `/slots` hit counter unchanged (WORK_LOG Session 24) |
| Scheduler | `slots_busy_external` = observed busy minus gateway reservations; 0 while the gateway holds the slot, back after completion (Session 24) | unit | PASS | scheduler::tests::snapshot_reports_slot_occupancy |
| UI | Node card bar is two-color (blue = own work, yellow = external `slots_busy_external`); Nodes table has three columns ACTIVE / FREE / CAP; no slot observation -> capacity fallback bar (Session 24, redesign Session 25) | integration | PASS | api::ui::tests::dashboard_served_at_ui_and_root (slots_busy_external + Active/Free/Cap columns); live browser check WORK_LOG Sessions 24-25 |
| Scheduler | stale external-occupancy segment suppressed: an observation older than the backend's last release renders as no data, a fresh one restores it (Session 27 fix A) | unit | PASS | scheduler::tests::snapshot_reports_slot_occupancy (after completion -> None; fresh observation -> Some(1)) |
| Monitor | post-completion `/slots` re-probe (`refresh_slots_once`): updates the observation; TTL backends and missing `slots_path` are skipped; errors fail open (Session 27 fix B) | unit | PASS | monitor::tests::refresh_slots_once_updates_observation_and_respects_gate |
| Config | `max_parallel` accepts `auto` in addition to a positive integer; `auto` requires `slots_path` (ADR-025) | unit | PASS | config::tests::max_parallel_auto_parses, max_parallel_auto_without_slots_path_rejected |
| Capacity | `auto` resolves to the last observed `/slots` total; fallback 1 without any observation; stacks with the ADR-020 busy-ceiling (ADR-025) | unit | PASS | policy::tests::auto_resolves_to_observed_total, auto_falls_back_to_one_without_observation, auto_stacks_with_use_slots_for_capacity_ceiling |
| Monitor | a learned `/slots` total survives an empty `[]` observation (ADR-022/025 sticky) | unit | PASS | monitor::tests::observed_total_survives_empty_observation |
| Scheduler | snapshot resolves `auto` capacity (fallback 1 before the first observation; observed total after) and exports the `max_parallel_auto` flag; the metrics endpoint reads the same resolved value (ADR-025) | unit | PASS | scheduler::tests::snapshot_resolves_auto_capacity |
| UI | `auto` capacity backends are marked with an "auto" badge (Overview card + Nodes table Cap column); `/admin/config` serializes `auto` (ADR-025) | integration | PASS | api::ui::tests::dashboard_served_at_ui_and_root (max_parallel_auto assertion) |
