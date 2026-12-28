# Results: agentvisor compared with plain LangGraph

| Scenario | Duplicate writes: Plain LangGraph | Duplicate writes: agentvisor | Downtime: Plain LangGraph | Downtime: agentvisor | Steps run again: Plain LangGraph | Steps run again: agentvisor | Finished | Runs |
|---|---|---|---|---|---|---|---|---|
| No disruption | 0 | 0 | 0 s | 0 s | 0 | 0 | 2 of 2 | 1 + 1 |
| Drain | 1 | 0 | 12.7 s | 5.8 s | 1 | 0 | 2 of 2 | 1 + 1 |
| Scale-down | 1 | 0 | 13 s | 6 s | 1 | 0 | 2 of 2 | 1 + 1 |
| Spot reclaim, 120 s | 1 | 0 | 12.8 s | 5.9 s | 1 | 0 | 2 of 2 | 1 + 1 |
| Spot reclaim, too short | 1 | 0 | 12.6 s | 6.5 s | 1 | 1 | 2 of 2 | 1 + 1 |
| Pod force-deleted | 1 | 0 | 12.6 s | 2.6 s | 1 | 1 | 2 of 2 | 1 + 1 |
| Three moves in one task | 3 | 0 | 77.6 s | 16.5 s | 3 | 0 | 2 of 2 | 1 + 1 |
| Node stopped | 1 | 0 | 349.5 s | 51.9 s | 1 | 1 | 2 of 2 | 1 + 1 |
| Split brain | 271 | 0 | 0 s | 0 s | 812 | 1 | 2 of 2 | 1 + 1 |

Finished steps lost, both modes: 0. Database writes from an old agentvisor agent that were rejected: 1.

Without a disruption, agentvisor took 17.2 s and plain LangGraph 13.4 s for 1200 steps: 3.2 ms more per step. The mock LLM answers instantly in this scenario, so this is close to the worst case.

![Duplicate writes](duplicate_writes.png)

![Downtime](downtime.png)

## How it was measured

- Plain LangGraph is the same agent with LangGraph's own Postgres checkpoints, run as a Kubernetes Job with default settings. It stops when Kubernetes asks it to, and sends no idempotency key.
- In every scenario with a disruption except the split brain, it comes during a write, which is the worst moment. At a random moment, duplicates would be rarer.
- Downtime is the sum of all gaps longer than 1 second between new writes at the destination. The destination delays its reply to the interrupted write, by 3 seconds or by 20 in "Spot reclaim, too short". An agent that waits for that reply before it moves has the wait counted as downtime.
- In the split brain the old agent keeps working, so there is no downtime. The damage shows up as duplicate writes instead.
- The numbers come from one local kind cluster and mock services.
