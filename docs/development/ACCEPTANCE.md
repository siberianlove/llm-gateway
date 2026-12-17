# Acceptance criteria

Mark each criterion PASS only with evidence (test name, command, manual check). Use BLOCKED with a reason when external hardware/client access is unavailable.

| ID | Requirement | Status | Evidence / notes |
|---|---|---|---|
| A-01 | Clients use one OpenAI-compatible base URL | NOT TESTED | |
| A-02 | `/v1/models` lists virtual routing profiles | NOT TESTED | |
| A-03 | Default unsuffixed alias maps to configured profile | NOT TESTED | |
| A-04 | Quantization preference is explicitly configured | NOT TESTED | |
| A-05 | Quality profile prefers higher-ranked available deployment | NOT TESTED | |
| A-06 | Balanced profile considers quality, wait, utilization, affinity | NOT TESTED | |
| A-07 | Throughput profile uses available capacity without ignoring quality floor | NOT TESTED | |
| A-08 | Chat affinity is soft; busy previous node spills to another suitable free node | NOT TESTED | |
| A-09 | Same identified chat is serialized by default | NOT TESTED | |
| A-10 | Requests without session ID remain routable without invented affinity | NOT TESTED | |
| A-11 | All nodes unavailable: accepted requests wait in bounded queue | NOT TESTED | |
| A-12 | Node recovery dispatches eligible queued requests | NOT TESTED | |
| A-13 | Queue-full response is controlled and OpenAI-shaped | NOT TESTED | |
| A-14 | Queue timeout and client cancellation remove pending requests | NOT TESTED | |
| A-15 | Streaming SSE is forwarded without full buffering | NOT TESTED | |
| A-16 | Client disconnect cancels upstream and frees capacity | NOT TESTED | |
| A-17 | No retry occurs after stream output is committed | NOT TESTED | |
| A-18 | Dashboard shows global active and queued totals | NOT TESTED | |
| A-19 | Dashboard shows per-node/model active versus capacity | NOT TESTED | |
| A-20 | Dashboard shows offline nodes and queued requests while all nodes are down | NOT TESTED | |
| A-21 | Dashboard updates automatically or by documented polling | NOT TESTED | |
| A-22 | No Redis or database is required | NOT TESTED | |
| A-23 | Runtime queue/affinity loss on restart is documented | NOT TESTED | |
| A-24 | Logs do not expose prompt bodies, API keys, or raw session IDs | NOT TESTED | |
| A-25 | README provides config validation, startup, and client connection steps | NOT TESTED | |
