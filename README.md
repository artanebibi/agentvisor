# agentvisor

agentvisor keeps long-running [LangGraph](https://github.com/langchain-ai/langgraph) agents working on Kubernetes when their pod or node goes away. The agent continues in a new pod from its last saved step, and tool calls that already finished are not made again.

LangGraph can already resume from a checkpoint. What it cannot know is whether the step that was cut off had already sent its request, or whether the old pod is still running somewhere. In our tests that caused duplicate writes in every scenario with a disruption.

## How it works

You describe the agent as an `AgentTask`. A Kubernetes operator runs it in a pod, and a Python SDK inside the pod records its progress in Postgres.

```mermaid
flowchart TB
    user([kubectl apply]) --> task[AgentTask]
    drain([kubectl drain]) -->|eviction| hook

    subgraph operator[agentvisor operator]
        hook[eviction webhook]
        controller[controller]
    end

    hook -->|requests a move| task
    task --> controller

    subgraph pod[agent pod]
        graph1[your LangGraph agent]
        sdk[agentvisor SDK]
        graph1 --- sdk
    end

    controller -->|creates pod, asks it to pause| pod
    sdk -->|checkpoints, tool and LLM journals| db[(Postgres)]
    graph1 --> llm[LLM]
    graph1 --> tools[external APIs]
```

| Part | Job |
|---|---|
| **Operator** (Go) | Creates one pod per task, moves it, and replaces it after a crash or a node failure. Gives up after 5 restarts without progress. |
| **Eviction webhook** | Answers an eviction with "try again" (HTTP 429) until the agent has paused. `kubectl drain` retries by itself. |
| **SDK** (Python) | Saves checkpoints, records tool calls and LLM replies, and pauses the agent between steps. |
| **Postgres** | Stores the progress, and rejects writes from a pod that no longer owns the task. |

### A planned move

```mermaid
sequenceDiagram
    participant D as kubectl drain
    participant O as operator
    participant A as old pod (epoch 1)
    participant P as Postgres
    participant B as new pod (epoch 2)

    D->>O: evict the agent pod
    O-->>D: 429, try again
    O->>A: POST /pause
    A->>P: finish the step, save the checkpoint
    A-->>O: paused
    O->>A: delete
    O->>B: create, preferably on another node
    B->>P: claim the task with epoch 2
    P-->>B: last checkpoint
    Note over B: runs the next step
    D->>O: evict again
    O-->>D: allowed
```

If the step takes longer than `pauseDeadlineSeconds`, it is abandoned and runs again in the new pod.

### Crashes and dead nodes

Nobody can ask a dead pod to pause, so the operator starts a replacement straight away. The old pod may still be running on a node that only lost its network. Each new pod therefore gets a higher number, the epoch, and a Postgres trigger rejects every checkpoint or journal write that carries an older one.

The interrupted step runs again. Finished tool calls and LLM replies come from the journal. If a tool call had started but its result was never saved, the SDK does one of two things:

- it repeats the call, if the tool is marked as safe to repeat;
- otherwise it stops, and the task becomes `NeedsAttention` for a person to check.

## Using it in an agent

```python
import sys

from agentvisor_sdk import JournaledChatModel, agentvisor_tool, run_or_resume


@agentvisor_tool(uses_idempotency_key=True)
def write_records(records: list[dict], idempotency_key: str) -> dict:
    ...


llm = JournaledChatModel(inner=your_chat_model)


def build_graph(checkpointer):
    ...
    return graph.compile(checkpointer=checkpointer)


sys.exit(run_or_resume(build_graph, {"batch": 0}))
```

Use `uses_idempotency_key=True` when the API accepts an idempotency key, `idempotent=True` when repeating the call does no harm, and neither when a repeat would be a problem. The SDK is not on PyPI yet; it lives in [sdk/python](sdk/python). [agents/pipeline](agents/pipeline) is a complete agent, and [pipeline.yaml](operator/config/samples/pipeline.yaml) is its `AgentTask`.

## Results

Each scenario ran once with agentvisor and once with plain LangGraph as a Kubernetes Job, on a local kind cluster with mock services.

| Scenario | Duplicate writes: plain | agentvisor | Downtime: plain | agentvisor |
|---|---|---|---|---|
| Drain | 1 | 0 | 12.7 s | 5.8 s |
| Pod force-deleted | 1 | 0 | 12.6 s | 2.6 s |
| Node stopped | 1 | 0 | 349.5 s | 51.9 s |
| Old and new pod running together | 271 | 0 | 0 s | 0 s |

Except in the last row, the disruption was timed to hit during a write, which is the worst moment. No finished step was lost in either mode. agentvisor added about 3 ms per step. The drain and stopped-node scenarios also ran once with Gemini, with no duplicates.

All nine scenarios and the method are in [summary.md](test/e2e/results/summary.md).

## Limits

- agentvisor controls writes to its own tables, not to other systems. A request that an old pod has already sent can still arrive, so the receiving API needs to honour the idempotency key.
- Only synchronous tools are supported, and parallel LLM calls inside one step may be replayed in the wrong order.
- An eviction fails while the operator is down. Run `kubectl drain` again once it is back.
- The agent's `/pause` endpoint has no authentication.
- There are Prometheus metrics and a Grafana dashboard, but no tracing yet.

## Phases

| Phase | Scope | Status |
|---|---|---|
| **1** | LangGraph agents survive drains, scale-down, spot reclaims, killed pods and dead nodes within one cluster | **Done** |
| **2** | Agents move between two independent clusters, and survive the loss of a whole cluster | Planned |
| **3** | Switching model providers | Planned |
| **4** | Switching agent frameworks | Planned |

The details are in the roadmaps for [Phase 1](docs/Phase-1-roadmap.md) and [Phase 2](docs/Phase-2-roadmap.md).

## Run it yourself

You need Docker, [uv](https://docs.astral.sh/uv/), GNU Make, curl and Bash. On Windows, install Git for Windows in its default folder.

```bash
make tools       # kubectl, kind and helm, into .tools/bin
make cluster     # 4-node kind cluster
make images
make deploy      # Postgres, cert-manager, Prometheus and Grafana
make operator
make mocks
```

Then try a drain, or repeat the full comparison:

```bash
make drain
make e2e         # all nine scenarios in both modes, about 35 minutes
make summary
```

`make e2e` adds its rows to the results already in the repository. `make grafana` opens the dashboard on http://localhost:3000, `make test` runs the unit tests, `make stop` and `make start` pause and resume the cluster, and `make clean` deletes it.

To use Gemini instead of the mock LLM, run `make gemini-key` and then `make gemini`.
