# Phase 2 roadmap: moving an AI agent between two independent clusters

Name: **agentvisor**.
Project: Disruption-tolerant AI agents on Kubernetes. This file covers Phase 2 only and assumes Phase 1 is finished (see `docs/Phase-1-roadmap.md`).

## How to use this file with Claude Code

- Put this file in the repo as `docs/Phase-2-roadmap.md`, next to the Phase 1 roadmap.
- Work one milestone at a time, in order. A milestone is done only when its acceptance checks pass.
- All Phase 1 scenarios must keep passing after every milestone. They run on the 4-node Phase 1 cluster, with `east` and `west` stopped to save memory. Phase 2 extends Phase 1; it does not replace it.
- The decisions in section 2 are fixed. If a milestone shows one of them does not work, stop and write down why before changing it.
- No time estimates in this plan on purpose.

## 1. Goal of Phase 2

A running agent task moves from cluster **east** to cluster **west** and continues from the same step. The two clusters share nothing: separate control planes, separate PostgreSQL databases, separate agentvisor operators. This works in two cases:

1. **Planned move.** Someone asks for it, or a whole cluster is being emptied. No finished step is lost and no finished tool call runs again.
2. **Sudden loss of a whole cluster.** The other cluster takes over safely. How many steps are lost is measured, and two copies of a task can never both act, even when the "dead" cluster is in fact only cut off from the network.

Out of scope for Phase 2: switching model providers (Phase 3), switching frameworks (Phase 4), live chat sessions, more than two workload clusters.

## 2. Fixed decisions

| Topic | Decision |
|---|---|
| Clusters | Two kind clusters, `east` and `west`, each with 1 control-plane node and 1 worker and the full Phase 1 software, on the same Docker-compatible runtime |
| State copy | agentvisor's own sync service, per task: background copy while the task runs, then a final delta after the pause |
| Change tracking | Outbox table filled by database triggers, in the same transaction as every state write (see 3.3) |
| Task identity | The first cluster creates the task ID, and it never changes when the task moves (see 3.2) |
| Ownership across clusters | A small external witness: single-node etcd in its own container, outside both clusters |
| Placement | Operator to operator through a peer API. No Karmada (Karmada appears only in related work) |
| Cross-cluster credentials | mTLS between the two sync services; no kubeconfig of one cluster stored in the other |
| Agent frameworks | LangGraph first; Google ADK helper library as the last milestone |
| LLM | Mock LLM for all tests, Gemini only for the final demo (same as Phase 1) |

## 3. Architecture

### 3.1 What is new compared to Phase 1

1. **Outbox** in the database. Triggers append a row to an outbox table for every checkpoint, tool-journal and LLM-journal write, in the same transaction.
2. **agentvisor-sync**, a new Deployment in each cluster. It reads the outbox, streams it to the peer cluster's sync service, and applies incoming rows to its own database.
3. **Peer API** between the two sync services (HTTPS with JSON over mTLS; the outbox rows are already JSON, so gRPC would add a code generator and no benefit). It carries state, task definitions, "start task" requests and acknowledgements. The operators never call the other cluster's Kubernetes API.
4. **Witness** (etcd). It holds the owner of each replicated task and one lease per cluster.
5. **Cluster lease fencing.** A cluster that can no longer renew its lease stops its own replicated tasks before the other cluster is allowed to take over.
6. **New resources:**
   - `ClusterPeer`, which describes the other cluster (the certificates and the database address are mounted into `agentvisor-sync`, not named here);
   - `AgentMigration`, one planned move of one task.

   `AgentTask` gets a `replication` block.
7. **Database access.** The operator still needs no database credentials. `agentvisor-sync` already has them, so it also holds the cluster lease (see 3.4). Agents therefore keep running while the operator restarts. All replicated tasks of a cluster use that one database, and `agentvisor-sync` refuses a task that names another.

### 3.2 Resources

```yaml
apiVersion: agents.agentvisor.dev/v1alpha1
kind: ClusterPeer
metadata:
  name: west                       # created in east; the mirror object exists in west
spec:
  syncEndpoint: https://<west-sync-address>:7443
  witness:
    endpoint: https://<witness-address>:2379
    leaseTTLSeconds: 15
    leaseMarginSeconds: 3
status:
  reachable: true
  leaseHeld: true
  lastAck: 2026-12-28T10:00:00Z
  replicationLagRows: 3
---
apiVersion: agents.agentvisor.dev/v1alpha1
kind: AgentTask
metadata:
  name: pipeline-0001
spec:
  # ... everything from Phase 1 ...
  replication:
    peer: west
    toolIntent: sync               # sync | async, see 3.6
status:
  # ... Phase 1 fields ...
  taskId: pipeline-0001-6f1c...    # set once by the first cluster, copied to the peer
  ownerCluster: east
  grantedEpoch: 1                  # the epoch the witness has recorded for this cluster
  replicatedSeq: 412               # last outbox row the peer has applied
---
apiVersion: agents.agentvisor.dev/v1alpha1
kind: AgentMigration
metadata:
  name: pipeline-0001-to-west
spec:
  taskRef: pipeline-0001
  targetPeer: west
status:
  phase: Done                      # see 3.5
  pauseSeconds: "0.7"
  finalSyncSeconds: "0.1"
  handoverSeconds: "3.6"           # pause request -> the agent in west has loaded its progress
  finalSyncRows: 12                # changes still missing in west when the agent had paused
```

**Task ID.** Phase 1 builds the task ID from the AgentTask's name and its Kubernetes UID, and the UID is different in every cluster. The saved state and the idempotency keys both depend on the task ID, so west must use the one from east. The first cluster writes it to `status.taskId`, and it travels with the task definition.

**Task definition.** The image, input and other settings of a replicated task are copied to the peer as soon as replication starts, and again when they change. After a sudden loss of east, west could not start the task without them.

Secrets the agent needs (for example the Gemini key) are never copied. A migration first checks that a Secret with the same name exists in the target cluster and stops with a clear reason if it does not. For this check `agentvisor-sync` may read Secrets and ConfigMaps in its own namespace. The agent image must also be loaded into both clusters. This is not checked; if it is missing, the task waits in west and can be moved back.

### 3.3 Outbox and state copy

- Table `outbox(task_id, seq BIGINT, epoch, kind, deleted, payload JSON, created_at)` with the key `(task_id, seq)`. `kind` is one of: task_definition, checkpoint, checkpoint_write, blob, tool_journal, llm_journal, workspace_file.
- Triggers on the state tables write the outbox row, next to the Phase 1 fencing triggers. The outbox can then never miss a change or contain one that did not happen, and LangGraph's own code stays unchanged.
- **`seq` is counted per task, under a lock on the task's row that is held until the commit.** A `BIGSERIAL` is not enough: its numbers can commit out of order, so the sync service could send row 12, never see row 11, and lose it.
- **Source side:** `agentvisor-sync` reads new outbox rows per replicated task in `seq` order and sends them in batches.
- **Target side:** rows are applied idempotently (upserts keyed like the original tables). The target stores `applied_seq` per task and acknowledges it. Rows are applied strictly in `seq` order, with the source's epoch, and do not create new outbox rows on the target.
- **After a move**, the new owner continues counting from `applied_seq + 1`.
- **Full copy.** Some cases cannot start from the outbox: replication is switched on for a running task, or a cluster comes back after a failover with steps the new owner never received. The target then deletes its rows for that task and receives a full copy before the stream continues. Without this, LangGraph could later resume from the leftover steps.
- **Clean-up.** Outbox rows are deleted once the peer has acknowledged them.
- **Replication lag** = the source's highest `seq` minus the target's `applied_seq`, per task. It is exposed as a metric and in `ClusterPeer.status`.
- **Workspace files** (if the agent writes any): they are snapshotted at step boundaries and sent as `workspace_file` rows. The demo pipeline agent writes one small intermediate file per batch, so this path gets tested.
- **Tables in the other cluster:** the Python SDK defines all tables. `agentvisor-sync` runs it as an init container, so a cluster that never ran an agent can still receive a copy.
- **Verification tool:** `sync diff <task>`, run inside the `agentvisor-sync` pod, compares a checksum of the task's rows in both databases. Used in tests after every move.

### 3.4 Ownership across clusters (witness)

- **Witness keys:**
  - `/agentvisor/tasks/<task_id>/owner` = `{cluster, epoch}`;
  - `/agentvisor/clusters/<name>/lease`, bound to an etcd lease with `leaseTTLSeconds`.
- **The epoch becomes global for replicated tasks:** one counter per task across both clusters, kept in the witness. The local `task_owner` row from Phase 1 mirrors it. Tasks without `replication` behave exactly as in Phase 1 and never touch the witness.
- **Ownership changes** only through an etcd compare-and-swap transaction: owner `(east, N)` becomes `(west, N+1)` only if the key still says `(east, N)`.
- **Cluster lease:**
  - Each `agentvisor-sync` renews its cluster lease five times per TTL. After each successful renewal it writes `valid_until = renewal time + TTL - safety margin` into the one-row table `cluster_lease` in its own database. The renewal time is read from that database's clock before the request is sent, so the clocks of the nodes do not matter.
  - In the same transaction as every fenced write, a trigger checks `clock_timestamp() < valid_until`. Postgres's `now()` is the time the transaction started, so a slow transaction could pass the check after the lease has ended. If `agentvisor-sync` is dead, or the cluster is cut off from the witness, `valid_until` stops moving forward. Local replicated tasks then stop writing and stop calling tools on their own, before the TTL runs out. The agent waits and tries again: it continues when the lease is back, and stops if another cluster took the task.
  - After a lease has run out, `agentvisor-sync` first takes a new lease, then gives up every task that the witness no longer assigns to it, and only then allows writes again.
  - The other cluster takes over only after the lease has expired in the witness **and** an extra safety margin has passed.

  Both clusters run on the same machine, so clock skew cannot be tested for real. This is stated as a limitation, and the margin is a configurable value.
- **A restarting `agentvisor-sync`** cannot renew the lease either. If a restart takes longer than the TTL, replicated tasks wait until the lease is renewed. Measured in M3: with a TTL of 15 s and a margin of 3 s, a restart left at least 7 s of the lease.
- **Before every new pod** of a replicated task, the operator waits until `agentvisor-sync` has recorded the new epoch in the witness (`status.grantedEpoch`).
- **Open point for M4 and M6:** the owner key stays in the witness when a replicated AgentTask finishes or is deleted. A takeover must not start such a task again.
- **Fencing token at the external service:** every tool call that supports it sends the epoch as a fencing token (header `X-Fencing-Token`). The demo `dest-api` rejects any token lower than the highest it has seen. This is the classic pattern from Kleppmann, chapter 8. It covers the last edge case: a process that froze for longer than the lease and then wakes up.

### 3.5 Planned move: AgentMigration state machine

```
Pending -> Precopy -> Pausing -> FinalSync -> Handover -> Done
any     -> Failed       (with a reason; the task keeps running in east if the move fails before Handover)
```

1. **Pending.** Checks: peer reachable, witness reachable, Secrets present in west, name free in west, task is replicated.
2. **Precopy.** Waits until replication lag is below a threshold, so the final delta is small.
3. **Pausing.** `agentvisor-sync` writes the migration's name into `status.migration` of the AgentTask. The operator pauses the agent as in Phase 1 and then starts no new pod.
4. **FinalSync.** The source raises its local epoch to N+1, so even an agent that did not really stop can no longer write. Then it sends the remaining outbox rows; west acknowledges `applied_seq` equal to the source's last `seq`. `sync diff` must show no difference.
5. **Handover:**
   1. Compare-and-swap in the witness from `(east, N)` to `(west, N+2)`. N+1 was used up by the lock in step 4.
   2. The source marks its local `task_owner` as moved away (owner west), so any stale east pod is fenced locally as well.
   3. The source sends "start task" to west, and west's operator creates the AgentTask from the copied definition, with the same task ID and epoch N+2. If this message is lost, west finds the task by checking the witness every 5 seconds for copies that now belong to it. A copy is used up by this, so a task that was deleted later is not started again.
   4. The new pod claims ownership (Phase 1 claim) and resumes.
   5. The source keeps the old AgentTask as a read-only tombstone with phase `MovedAway`.
6. **Done.** Timings and transfer sizes are written to the status.

If anything fails before step 5.1, the move is cancelled and the task resumes in east. Deleting the AgentMigration or reaching its `timeoutSeconds` also cancels it. After 5.1, west owns the task and the move can only go forward. If the witness does not answer in 5.1, the result is unknown: read the owner key again before deciding, and keep the agent paused until then.

### 3.6 Sudden cluster loss and the tool-intent setting

- West notices east's lease has expired in the witness, waits the safety margin, then compare-and-swaps the owner to `(west, N+1)` for every task east owned. It then creates each AgentTask from the copied definition and resumes it from the state already replicated.
- **Steps lost** = steps east finished but had not yet replicated. This is measured per run.
- **Duplicate side effects** depend on `replication.toolIntent`:
  - `async`: the tool's `intended` row is copied in the background. If east dies right after starting a tool call, west may not know it started and could run it again. That is fast, but duplicates are possible.
  - `sync`: before running a tool, the helper library waits until the peer has acknowledged the `intended` row. After a failover, west always knows the call started. It then follows the Phase 1 rules: retry with the idempotency key, or stop with `NeedsAttention`. Rows arrive in order, so west also has every LLM reply that led to the call and will not ask for a different one. This is slower per tool call, and no tool call runs twice unless it is marked as safe to repeat.

  Measuring this trade-off (consistency against latency) is one of the main results of Phase 2.
- **Witness unreachable:** cluster leases cannot be renewed, so replicated tasks stop on both sides. This keeps the system safe, but it stops work, and it is reported as a measured limitation. A production setup would use a 3-node witness.

### 3.7 Emptying a whole cluster

`kubectl agentvisor evacuate east --to west --concurrency 3` (a small kubectl plugin, or an annotation on the ClusterPeer). It creates one AgentMigration per replicated task with a concurrency limit and reports progress. Non-replicated tasks are listed and left alone.

## 4. Lab setup

- **Clusters:** `kind create cluster --name east` and `--name west`, each with 1 control-plane node and 1 worker, on the same container network (kind's default network), so the clusters can reach each other and the witness.
- **Why one worker:** Phase 2 moves tasks between clusters, so one worker each is enough. Moves between nodes are already covered by Phase 1, which needs two nodes for agents and keeps its own 4-node cluster. The single worker runs Postgres, the operator and the agents, so tasks in `east` and `west` leave `nodeSelector` empty.
- **Memory:** the container runtime has 16 GB. M0 measures what both clusters use together. Monitoring runs in one place and scrapes both clusters if two copies are too heavy.
- **Witness:** a single etcd container on the same network, with TLS.
- **Mock APIs:** `source-api` and `dest-api` run in their own containers outside both clusters, like real external services. Inside east they would disappear together with east.
- **Certificates:** one project CA. Each cluster's cert-manager issues its peer certificates from it. Witness client certificates come from the same CA.
- **Network cuts for tests:** disconnect all of east's node containers from the network (`<runtime> network disconnect`), or drop the traffic with iptables inside the node containers. Reconnect afterwards.
- **Makefile:**
  - `make clusters` (east + west + witness + mock APIs);
  - `make deploy-all`;
  - `make cut-east` / `make heal-east`;
  - `make stop-east` / `make start-east`;
  - `make e2e SCENARIO=... RUNS=...`.

## 5. Repository changes

```
agentvisor/
  operator/
    api/v1alpha1/               # + ClusterPeer, AgentMigration, AgentTask.replication
    internal/controller/        # + migration and failover controllers
    internal/witness/           # etcd client, CAS, cluster lease
    internal/state/             # reads and writes the outbox and the copies
    internal/replication/       # peer API, outbox shipper, ClusterPeer controller
    cmd/sync/                   # agentvisor-sync, in the same image as the operator
  sdk/python/agentvisor_sdk/    # + outbox writes, lease check, sync tool intent
  sdk/python/agentvisor_adk/    # new in M9: helper library for Google ADK
  agents/pipeline/              # unchanged logic; writes one workspace file per batch
  agents/pipeline-adk/          # new in M9: the same pipeline written with ADK
  mocks/dest-api/               # + X-Fencing-Token check
  deploy/
    kind/east.yaml, kind/west.yaml
    witness/                    # etcd container, TLS
    external/                   # source-api and dest-api outside the clusters
    pki/                        # project CA and issuers
  cmd/kubectl-agentvisor/       # small kubectl plugin: migrate, evacuate
  test/e2e/                     # + Phase 2 scenarios
```

## 6. Milestones

### M0. Two clusters and a witness
- Create both clusters with the full Phase 1 stack, the witness container, the mock APIs outside the clusters, and the project CA.
- Measure the memory both clusters use together.
- From a test pod in east, reach west's sync address and the witness over mTLS, and the other way round.

**Done when:** the pipeline agent finishes a run in each cluster, a killed pod is replaced in each, both clusters fit in memory, and cross-cluster mTLS connections work both ways.

### M1. Outbox in the helper library
- Add the outbox table and the triggers that fill it, numbered per task.
- Move the task ID to `status.taskId`.
- Add the workspace file snapshot at step boundaries.

**Done when:** a unit test shows every checkpoint, journal and workspace write produces exactly one outbox row, and a failed transaction produces none. Parallel writes to one task never leave a gap that a reader can see. Phase 1 scenarios still pass.

### M2. agentvisor-sync: continuous copy
- Build the sync service, the ClusterPeer resource, the outbox shipper and the idempotent applier, plus `applied_seq` tracking.
- Lag metrics; `sync diff`.

**Done when:** while a task runs in east, west holds a copy that is never more than the reported lag behind. After the task finishes, `sync diff` shows no difference. Applying the same batch twice changes nothing. A target with leftover rows ends up identical after a full copy.

### M3. Witness ownership and cluster lease fencing
- Global epoch and owner keys, compare-and-swap.
- Cluster lease renewal, `cluster_lease` in each database, and the lease check in the helper library's fenced writes.

**Done when:**
- when two clients race on the same compare-and-swap, only one wins;
- with east's `agentvisor-sync` stopped, east's replicated tasks stop writing before the lease TTL ends;
- Phase 1 tasks without `replication` are unaffected.

### M4. Planned move
- AgentMigration resource and state machine, the "start task" peer call, west creating the AgentTask, and the east tombstone.
- `kubectl agentvisor migrate <task> --to west`.

**Done when:**
- a task moved mid-run finishes in west with zero duplicate writes, no lost finished step, and `sync diff` clean at the handover;
- ten moves back and forth within one task also pass;
- a move cancelled before the handover leaves the task running in east.

### M5. Emptying a cluster
- Evacuate with a concurrency limit and progress reporting.

**Done when:** with several tasks running in east, evacuation moves all replicated tasks to west, and they all finish with zero duplicates.

### M6. Sudden cluster loss
- Failover controller: detect lease expiry, wait the safety margin, take ownership, create the AgentTask from the copied definition, resume.
- `toolIntent: sync` and `async`.

**Done when:**
- stopping all of east's node containers mid-run makes west finish every replicated task;
- with `sync`, there are zero duplicate writes over repeated runs;
- with `async`, the duplicates and steps lost are measured and reported, not hidden;
- after east returns, a task moves back to it and continues from west's progress, not from east's leftover steps.

### M7. Network cut, not a dead cluster
- Cut east off from west and the witness while east's agent pods keep running.
- Fencing token check in `dest-api`.

**Done when:** east's tasks stop themselves before west takes over. After `make heal-east`, east does not resume anything it no longer owns, and `dest-api` shows zero double writes. Stale fencing tokens are rejected and counted.

### M8. Observability and experiments
- **Metrics:**
  - `agentvisor_replication_lag_rows`, `agentvisor_replication_bytes_total`;
  - `agentvisor_migration_duration_seconds{stage}`;
  - `agentvisor_failover_detect_seconds`, `agentvisor_failover_steps_lost`;
  - `agentvisor_lease_renew_failures_total`, `agentvisor_fencing_token_rejected_total`;
  - `agentvisor_tool_intent_sync_wait_seconds`.
- A Grafana dashboard covering both clusters.
- A **stop-and-copy baseline:** pause, copy the task's rows in one go with no background copy, then resume in west. It shows what the background copy saves.
- **Scenarios** for `make e2e`:
  1. planned move;
  2. many moves back and forth;
  3. evacuating several tasks;
  4. cluster stopped, `toolIntent: async`;
  5. cluster stopped, `toolIntent: sync`;
  6. network cut;
  7. witness down;
  8. normal run with replication on, to measure the overhead;
  9. stop-and-copy baseline against background copy.
- One CSV row per run, then the summary table and plots.

**Done when:** every scenario runs repeatedly and produces CSVs.

### M9. Google ADK helper library
This milestone stands apart from the others and can be done after M10.

- `agentvisor_adk`: the same guarantees for an ADK agent. That means fenced writes and outbox rows for ADK's session events in PostgreSQL, the tool and LLM journals, the lease check, and the pause and resume endpoints. Resume uses ADK's resumable invocations (ADK Python 1.16 or later; check the current API before building).
- The same pipeline agent rewritten with ADK.

**Done when:** the ADK pipeline passes Phase 1 scenarios 1, 5 and 6, and Phase 2 scenarios 1 and 5, with zero duplicate writes.

### M10. Gemini demo and documentation
- One planned move and one cluster failover with Gemini as the model.
- **Docs:** how to reproduce both clusters from zero, the ownership protocol, the guarantees with their limits, and the results. The limits to state are: the witness as a single point that stops work, no real clock skew on one machine, and duplicates possible with `async` intents.

**Done when:** a fresh clone reproduces the M8 results from the README alone.

## 7. Definition of done for Phase 2

- A planned move between two clusters that share nothing loses no finished step and repeats no finished tool call, for LangGraph and for ADK.
- A sudden cluster loss with `toolIntent: sync` causes zero duplicate side effects; the steps lost are measured.
- A network cut never leads to two active copies of a task.
- The cost of `sync` against `async` intents and the gain of background copy over stop-and-copy are measured and plotted.
- All Phase 1 scenarios still pass.

## 8. Risks to check early

1. Wrapping writes so the outbox row lands in the same transaction as LangGraph's own checkpoint tables. Triggers should make this automatic, as they do for Phase 1 fencing; check it at the start of M1.
2. Applying LangGraph checkpoint rows in another database must give exactly the same state (blob formats, ordering of checkpoint IDs). `sync diff` and a resume test in M2 prove it.
3. etcd lease timing on a busy laptop: if renewals are late under load, leases expire by mistake. Measure renewal delays in M3 before choosing the TTL.
4. Two clusters may not fit in 16 GB. Measured in M0; the first thing to share is monitoring.
5. ADK's session storage and resume API may differ from what this plan assumes. Read its current documentation at the start of M9 and adjust only that milestone.
