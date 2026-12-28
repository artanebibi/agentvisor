# Phase 1 roadmap: moving an AI agent between nodes

Name: **agentvisor**.
Project: Disruption-tolerant AI agents on Kubernetes. This file covers Phase 1 only.

## How to use this file with Claude Code

- Put this file in the repo as `docs/phase1-roadmap.md` and point Claude Code at it.
- Work one milestone at a time, in order. A milestone is done only when its acceptance checks pass.
- The decisions in section 2 are fixed. If a milestone shows one of them does not work, stop and write down why before changing it.
- No time estimates in this plan on purpose.

## 1. Goal of Phase 1

A long-running LangGraph agent survives every normal way Kubernetes removes a pod on one cluster. That covers node drain, scale-down, spot reclaim, a pod killed by hand and a whole node dying. It continues on another node from the step where it stopped, without losing finished steps and without repeating a finished tool call.

Out of scope for Phase 1: other clusters, other model providers, other frameworks, live chat sessions.

## 2. Fixed decisions

| Topic | Decision |
|---|---|
| Operator | Go, Kubebuilder |
| Pod model | One pod per AgentTask, created and owned by the operator (like a Job) |
| Agent framework | LangGraph (Python) |
| LLM | Deterministic mock LLM for all tests; Gemini only for the final demo run |
| State store | PostgreSQL via the CloudNativePG operator |
| Pause signal | Operator calls an HTTP endpoint exposed by the helper library inside the agent pod |
| Tool calls | Python decorator around each tool, in the agent's own process |
| Demo agent | A data processing pipeline: fetch records, transform them, write them to a destination |
| Local cluster | kind with 1 control-plane node and 3 workers, on the Docker-compatible runtime already installed (Docker Desktop alternative) |
| Repository | One new monorepo |
| Observability | Prometheus, Grafana and OpenTelemetry, inside Phase 1 |

## 3. Architecture

### 3.1 Components

1. **Operator** (Go). Reconciles `AgentTask` objects, creates the agent pod, drives the handover state machine, and hosts the eviction admission webhook.
2. **Helper library `agentvisor-sdk`** (Python). Imported by the agent. It provides:
   - a fenced LangGraph checkpointer;
   - an ownership claim done at start-up;
   - a tool-call journal through a decorator;
   - an LLM-call journal (see 3.5);
   - an HTTP control server with `/pause`, `/status` and `/healthz`;
   - a `run_or_resume()` entry point.
3. **Pipeline agent** (Python, LangGraph). The demo workload.
4. **Mock services**:
   - `source-api` serves N records in pages;
   - `dest-api` accepts writes and counts every write it receives, including duplicates. It optionally honours an `Idempotency-Key` header, so both kinds of tool can be tested.
5. **Mock LLM**. Deterministic; the same prompt always gives the same reply. It can add artificial latency so steps take a while.
6. **PostgreSQL** (CloudNativePG cluster). Holds LangGraph checkpoints, the ownership table, the tool journal and the LLM journal.

### 3.2 AgentTask custom resource

Group/version: `agents.agentvisor.dev/v1alpha1`, kind `AgentTask`.

```yaml
apiVersion: agents.agentvisor.dev/v1alpha1
kind: AgentTask
metadata:
  name: pipeline-0001
spec:
  image: agentvisor/pipeline-agent:dev
  input:                      # free-form, passed to the agent as JSON
    source: http://source-api/records
    dest: http://dest-api/write
    batches: 40
  databaseSecretRef:          # secret holding the database address
    name: postgres-app
    key: uri
  envFrom: []                 # secrets or config maps the agent needs, such as an LLM API key
  nodeSelector: {}            # which nodes the agent may run on
  controlPort: 8090
  pauseDeadlineSeconds: 60    # max time to reach a clean step after /pause
  resources: {}               # passed through to the pod
status:
  phase: Running              # see 3.3
  epoch: 3                    # ownership number, grows by 1 on every move
  podName: pipeline-0001-e3
  nodeName: kind-worker2
  lastCheckpointStep: 17
  moves: 2
  conditions: []
```

### 3.3 State machine (operator side)

```
Pending -> Running -> Succeeded
Running -> Pausing -> Paused -> Resuming -> Running        (planned move)
Running -> Lost -> Resuming -> Running                     (unplanned failure)
any     -> NeedsAttention                                  (uncertain tool call, see 3.6)
any     -> Failed                                          (agent error, too many moves)
```

The pod name carries the epoch (`<task>-e<epoch>`). Old and new pods can then never be confused.

### 3.4 Ownership and fencing

- Table `task_owner(task_id PK, epoch BIGINT, owner_pod TEXT, claimed_at TIMESTAMPTZ)`.
- The operator decides the new epoch, writes it to `status.epoch`, and starts the new pod with env vars `AGENTVISOR_TASK_ID` and `AGENTVISOR_EPOCH`. The operator never needs database credentials.
- At start-up the helper library claims ownership in one statement:
  `UPDATE task_owner SET epoch = $new, owner_pod = $pod WHERE task_id = $id AND epoch < $new`. If no row is updated, the pod exits without doing anything. For the first epoch it inserts the row.
- Every checkpoint write, tool-journal write and LLM-journal write checks the epoch in the same transaction as the write. A row with a different epoch means the write is rejected and the pod stops itself. This rule is the core guarantee of the project and must be enforced by the database, not by checks in application code alone.
- The stale-write rejections are counted (metric `agentvisor_stale_writes_rejected_total`).

### 3.5 LLM-call journal

When a step is re-run after a move, a real LLM could answer differently and ask for different tool calls than the first time. To keep a re-run step identical, the helper library records each LLM response keyed by `(task_id, step, call_index)` and replays the recorded response on a re-run instead of calling the model again. The mock LLM is deterministic anyway, but this matters for the Gemini demo, and it is the foundation for Phase 3.

### 3.6 Tool-call journal

Each decorated tool call gets a key: `(task_id, step, tool_name, args_hash, occurrence)`. `occurrence` counts identical calls within the same step.

Row: key, epoch, status (`intended`, `completed`, `failed`), result JSON, timestamps.

Rules:
1. Before running the tool, insert the row as `intended` (fenced).
2. After it returns, update it to `completed` with the result (fenced).
3. On a re-run, look the key up first:
   - **completed:** return the stored result and do not call the tool.
   - **not found:** call the tool normally.
   - **intended, no result** (the uncertain case): if the tool is declared `idempotent=True`, or `uses_idempotency_key=True` (the key is sent to the external service), retry it. Otherwise set the AgentTask to `NeedsAttention` and stop. Never guess.

Decorator shape:

```python
@agentvisor_tool(idempotent=False, uses_idempotency_key=True)
def write_records(batch: list[dict], idempotency_key: str) -> dict: ...
```

### 3.7 Pause and resume

- **Pause.** `POST /pause {"deadline_seconds": 60}`. The agent runs the graph with `stream()`; between steps it checks the pause flag and stops cleanly once the current step's checkpoint is written (LangGraph `durability="sync"`, so the checkpoint is on disk before the next step starts). If the deadline would be missed, it abandons the current step; the step re-runs later and the journals make that safe. It reports `paused` with the last checkpoint step.
- **Resume.** The new pod claims ownership, then calls the graph with input `None` and `thread_id = task_id`. LangGraph then continues from the last checkpoint.
- **Status.** `GET /status` returns state, step and epoch.

### 3.8 How disruptions are caught

| Disruption | How it reaches the operator | Path |
|---|---|---|
| `kubectl drain`, cluster-autoscaler or Karpenter scale-down, spot termination handler | Eviction API call on the agent pod | Planned |
| Spot reclaim with a short warning | Node taint from the termination handler, then drain | Planned, with deadline |
| Changing `spec.image` of the AgentTask | Operator notices the spec change | Planned, started by the operator |
| `kubectl delete pod --force`, OOM kill, agent crash | Pod disappears or fails | Unplanned |
| Node dies (`<runtime> stop kind-worker2`) | Node becomes NotReady | Unplanned |

**Planned path.** A validating admission webhook on `pods/eviction` for pods labelled `agents.agentvisor.dev/task`:
1. On the first eviction attempt, it denies with HTTP 429 and starts the pause. `kubectl drain` and the autoscalers retry on 429.
2. Once the task is `Paused`, it allows the eviction.
3. The operator creates the new pod with epoch + 1. The cordoned node is skipped by the scheduler.

The operator does not know how much warning the cloud gives before it takes a spot machine back. Set `pauseDeadlineSeconds` below that warning, with some room for the drain itself (for example 60 to 90 on AWS, which gives 120 seconds).

**Unplanned path.** The operator marks the task `Lost`, raises the epoch and creates the new pod at once. On node NotReady it does not wait the default five minutes for Kubernetes to evict pods: replacing quickly is safe because of fencing, even if the old pod is in fact still running. Showing this is one of the experiments.

## 4. Repository layout

```
agentvisor/
  operator/                 # Kubebuilder project: api/, internal/controller/, internal/webhook/
  sdk/python/agentvisor_sdk/   # helper library + mock LLM + unit tests
  agents/pipeline/          # demo LangGraph agent and its Dockerfile
  mocks/source-api/
  mocks/dest-api/
  deploy/
    kind/cluster.yaml       # 1 control plane + 3 workers
    cnpg/                   # Postgres cluster manifest
    observability/          # kube-prometheus-stack values, OTel collector, Grafana dashboard
    operator/               # CRD, RBAC, webhook certificates (cert-manager)
  test/e2e/                 # scenario runner and results
  docs/
  Makefile                  # make cluster, make images, make deploy, make e2e SCENARIO=...
```

## 5. Milestones

### M0. Local environment
- kind config with 1 control-plane and 3 workers; `make cluster` creates it and `make clean` removes it.
- Install cert-manager, CloudNativePG with one Postgres cluster, and kube-prometheus-stack.
- `make images` builds the images and loads them into kind (`kind load docker-image`).
- Check that kind works with the installed Docker-compatible runtime, and that stopping a worker node container makes the node NotReady.

**Done when:** all 4 nodes are Ready, Postgres accepts connections from a test pod, Grafana opens, and stopping and starting a worker container works.

### M1. Demo pipeline agent and the problem, shown without agentvisor
- Build `source-api` and `dest-api` (with the `/stats` counters).
- Build the mock LLM.
- Build the pipeline agent with plain LangGraph and the standard Postgres checkpointer. Each batch takes a few steps: fetch, transform (LLM call), write. Run it as a plain pod.
- Kill the pod mid-run and restart it with the same thread ID.

**Done when:** a script shows the baseline problem in numbers: duplicate writes at the destination and the re-run step. Keep this as the baseline for M8.

### M2. Helper library (`agentvisor-sdk`)
- Fenced checkpointer: a subclass or wrapper of the LangGraph Postgres checkpointer that runs the epoch check in the same transaction as each write.
- Ownership claim, tool journal and decorator, LLM journal, control server, `run_or_resume()`.
- The pipeline agent switches to the library.

**Done when:** unit tests pass for:
- a write with an old epoch is rejected and leaves the table unchanged;
- a completed tool call is not called again on a re-run;
- an `intended` non-idempotent call stops the run and reports it;
- a re-run step gets the recorded LLM reply.

Run against a real Postgres (testcontainers or the kind one).

### M3. Operator: AgentTask happy path
- CRD, controller, RBAC; the operator creates `<task>-e1`, sets the status, and marks `Succeeded` when the pod exits with code 0.
- Status fields filled from the pod and from `/status`.

**Done when:** `kubectl apply` of an AgentTask runs the pipeline to the end, and `kubectl get agenttasks` shows phase, epoch, node and step.

### M4. Planned move (drain)
- Eviction webhook with the 429-then-allow behaviour, plus the Pausing, Paused and Resuming states in the controller.
- First, check in a small test that `kubectl drain` really retries when a webhook denies with 429. If it does not, fall back to a per-task PodDisruptionBudget that the operator removes after the pause, and record that decision in `docs/`.

**Done when:** `kubectl drain` on the agent's node during a run moves the task to another node. The run finishes, with no lost completed step and zero duplicate writes at the destination.

### M5. Unplanned failures and fencing
- Lost state, fast replacement on pod loss and on node NotReady.
- Split-brain test: start a second pod for the same task with the old epoch while the new one runs. Every write from it must be rejected.

**Done when:** a force-deleted pod, a stopped worker node, and the split-brain test each end with the task finished, zero duplicate writes, and all stale writes rejected and counted.

### M6. Spot reclaim with a deadline
- Simulate a spot termination: taint the node, then drain with a fixed deadline. Use the 2-minute warning AWS gives, and also a much shorter one.
- Pause respects `pauseDeadlineSeconds`; it abandons the step if it cannot finish in time.

**Done when:** with a short deadline and long steps, the step is abandoned and re-run after the move, with zero duplicate writes.

### M7. Observability
- **Metrics:**
  - operator: `agentvisor_handover_duration_seconds` (pause request to first step on the new pod), `agentvisor_pause_latency_seconds`, `agentvisor_moves_total{reason}`, `agentvisor_tasks{phase}`;
  - library: `agentvisor_steps_total`, `agentvisor_steps_rerun_total`, `agentvisor_tool_replayed_total`, `agentvisor_stale_writes_rejected_total`;
  - destination: `writes_total`, `duplicate_writes_total`.
- **OpenTelemetry:** one span per step and per tool call, and one trace per AgentTask across all its pods.
- One Grafana dashboard.

**Done when:** a drain during a run is visible on the dashboard as one move, with its downtime.

### M8. Experiment harness and baseline
- A `baseline` mode: the same agent with plain LangGraph checkpointing, simply restarted after a disruption, with no pause, fencing or journals (the M1 setup, automated).
- Scenario runner: `make e2e SCENARIO=<name> RUNS=<n>`. It writes one CSV row per run: scenario, mode, completed, steps lost, steps re-run, duplicate writes, stale writes rejected, downtime, number of moves.
- **Scenarios:**
  1. drain;
  2. scale-down via eviction;
  3. spot reclaim with a 120 s deadline;
  4. spot reclaim with a short deadline;
  5. force-deleted pod;
  6. stopped node;
  7. split-brain;
  8. several moves within one task;
  9. normal run without disruption (overhead).
- A small script that turns the CSVs into the summary table and plots for the report.

**Done when:** every scenario runs in both modes, and the CSVs exist.

### M9. Gemini demo and documentation
- Swap the mock LLM for Gemini with one config value, and run scenario 1 and scenario 6 once each.
- **Docs:** README (how to reproduce from zero), architecture, the guarantees and their limits (including the uncertain tool-call case), and the results.

**Done when:** a new machine can reproduce the M8 results from the README alone.

## 6. Definition of done for Phase 1

- All nine scenarios pass in agentvisor mode: task finished, zero duplicate writes, no completed step lost.
- The same scenarios in baseline mode show the problems agentvisor fixes.
- Fencing is proven by the split-brain scenario.
- Results are in CSV, plus a summary table and plots.
- Everything is reproducible with `make` from a fresh clone.

## 7. Risks to check early

1. Whether `kubectl drain` retries on a webhook 429 (checked at the start of M4; fallback is a PodDisruptionBudget).
2. Whether the LangGraph Postgres checkpointer can be wrapped so the epoch check sits in the same transaction (checked at the start of M2; fallback is our own small checkpointer class).
3. Whether kind node containers can be stopped and started cleanly on the installed Docker-compatible runtime (checked in M0).
4. Abandoning a step mid-way (M6) must not leave a half-written checkpoint. LangGraph writes the checkpoint only at the end of a step, so an abandoned step simply re-runs, but test it.
