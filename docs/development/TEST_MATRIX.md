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
| Routing | best-ranked free backend selected for quality | unit | NOT TESTED | |
| Routing | busy preferred backend spills to available acceptable backend | unit | NOT TESTED | |
| Routing | affinity only breaks ties / never pins a busy backend | unit | NOT TESTED | |
| Routing | quality floor enforced | unit | NOT TESTED | |
| Routing | profile fallback wait budget expires | unit with fake clock | NOT TESTED | |
| Sessions | same session has at most one active request | concurrency | NOT TESTED | |
| Sessions | no-session requests do not collide | unit | NOT TESTED | |
| Queue | all nodes offline retains request while within limits | integration | NOT TESTED | |
| Queue | backend recovery dispatches queue | integration | NOT TESTED | |
| Queue | queue-full returns controlled error | integration | NOT TESTED | |
| Queue | timeout/cancel removes request | concurrency | NOT TESTED | |
| Queue | aging prevents starvation | unit with fake clock | NOT TESTED | |
| Capacity | simultaneous schedulers cannot reserve one slot twice | concurrency | NOT TESTED | |
| Capacity | every terminal path releases slot once | unit/integration | NOT TESTED | |
| Monitor | health 200/503/timeout and recovery | integration | PASS | monitor tests: healthy_node_marked_healthy, unavailable_after_failure_threshold, recovery_after_unavailable, connect_refused_marks_unavailable, probe_timeout_is_bounded, monitor_loop_marks_and_recovers_with_backoff |
| Monitor | optional slots/metrics unavailable is not node offline | integration | PASS | missing_optional_endpoints_do_not_mark_offline, slots_and_metrics_captured_when_present, prometheus_parser_ignores_comments_and_labels |
| Proxy | non-stream success and error mapping | integration | PASS | backend tests: chat_success_returns_json_and_rewrites_model, chat_upstream_error_maps_status, chat_connect_refused_is_unreachable |
| Proxy | SSE frames, `[DONE]`, passthrough | integration | PASS (partial) | stream_passthrough_preserves_bytes; split-frame/backpressure edge cases deferred to Phase 6 integration suite |
| Proxy | client disconnect cancels upstream | integration | PASS (client-level) | chat_cancel_during_request (CancellationToken aborts in-flight upstream call); end-to-end HTTP disconnect in Phase 6 |
| Proxy | no retry after first downstream stream bytes | integration | NOT TESTED | |
| Dashboard | counts equal scheduler snapshot | integration/UI | NOT TESTED | |
| Security | prompt/auth/session data redacted from logs/UI | tests/review | NOT TESTED | |
| Shutdown | stop accepting, drain, cancel, discard queued | integration | NOT TESTED | |
