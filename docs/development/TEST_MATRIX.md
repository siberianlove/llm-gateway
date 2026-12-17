# Test matrix

| Area | Scenario | Test type | Status | Test name / evidence |
|---|---|---|---|---|
| Config | duplicate node/profile IDs rejected | unit | NOT TESTED | |
| Config | invalid URL, zero capacity, unknown profile target rejected | unit | NOT TESTED | |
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
| Monitor | health 200/503/timeout/malformed and recovery | integration | NOT TESTED | |
| Monitor | optional slots/metrics unavailable is not node offline | integration | NOT TESTED | |
| Proxy | non-stream success and error mapping | integration | NOT TESTED | |
| Proxy | SSE frames, split reads, `[DONE]`, usage chunks | integration | NOT TESTED | |
| Proxy | client disconnect cancels upstream | integration | NOT TESTED | |
| Proxy | no retry after first downstream stream bytes | integration | NOT TESTED | |
| Dashboard | counts equal scheduler snapshot | integration/UI | NOT TESTED | |
| Security | prompt/auth/session data redacted from logs/UI | tests/review | NOT TESTED | |
| Shutdown | stop accepting, drain, cancel, discard queued | integration | NOT TESTED | |
