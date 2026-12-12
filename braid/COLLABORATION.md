# Collaboration contracts and roadmap

Braid separates the question **what should we explore next?** from **how should one
attempt run?** A reusable flow needs both useful defaults and explicit boundaries for
changing either answer. Its proposed contribution is a small, inspectable collaboration
contract around a changing search frontier, not a new cast of model roles or a new database.

This document distinguishes implemented behavior in this branch from proposed extensions.
The current executor operates on Git artifacts; broader domain support is a direction, not
a claim that every existing HMZ flow is immediately compatible.

## 3C and the three search levels

Communication, coordination and collaboration describe complementary mechanisms. The
three search levels describe how information changes the search. They are not a one-to-one
mapping or three mandatory runtime phases.

| Search level | Information changes | Relevant mechanisms |
| --- | --- | --- |
| Parallel sampling | Independent attempts increase the chance of finding a good result. | Basic resource coordination; final result collection. |
| Complementary exploration | Tasks cover different hypotheses and adjust effort using findings. | Communication makes overlap visible; coordination changes allocation. |
| Collaborative search | Findings from different tasks change a shared decision or motivate a joint experiment. | Communication and coordination support evidence reuse and recomposition. |

This interpretation applies the lens from Shannon Shen's
[collaboration-layer article](https://www.agentsand.app/blog/collaboration-layer)
to parallel search; it is not a claim that the article proposes Braid. More messages,
more agents or a larger context window do not by themselves establish the third level.
An observable collaboration event links source discoveries to a subsequent experiment
and its evaluated outcome.

## What existing systems already share

The same article describes **Agents& Hub** threads joined through links, generic MCP
messaging, searchable interactions, and **Agents& ID** identities with memory files.
It separates persistent context holders from individual tasks. The public
[Hub plugins](https://github.com/agentsand-app/hub/blob/main/services/plugins/README.md)
provide read/post/ack and attachment operations, retain delivery cursors, and distinguish
queued delivery from model consumption. The article does not specify its database backend.

The earlier [Sepo design](https://www.szj.io/posts/sepo.html) uses GitHub issues, PRs and
discussions as shared threads, dedicated branches for memory and rubrics, and GitHub
Actions for orchestration. This is a different implementation stage, not a description
of all current Hub internals. Both illustrate durable, referenceable context outside an
individual conversation.

HMZ supplies composition, sessions, environments and resumable state. Sharing semantics
belong to the particular flow. In
[Parallel Flame Chase Git PR](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/README.md),
SQLite/WAL coordinates PRs and evaluation receipts; append-only JSONL carries lane
reports; resumable cursors track delivery; Git and artifact files hold results. New turns
receive unread reports. The public Lite configuration disables its optional global
knowledge and experiment-memory features. A database-backed coordination layer is
therefore already present, not a new Braid capability.
See the pinned [storage](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/_parallel_flame_chase_git_pr/storage.py),
[delivery](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/_parallel_flame_chase_git_pr/repository.py)
and [runtime](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/_parallel_flame_chase_git_pr/runtime.py) implementations.

[Recursive Lean Prover](https://github.com/humanfia/recursive-lean-prover-flow/blob/v0.2.0/README.md)
already supports dynamic decomposition, asynchronous work, shared intermediate results
and checked integration. Braid does not claim these abilities are unique. Its optimization
setting permits a nonwinning or negative discovery to inform a new experiment; combining
sources still requires a fresh evaluation. Lean is not required for that contract.

## Five responsibilities

| Responsibility | Contract | Authority boundary |
| --- | --- | --- |
| Task | Objective, checkpoint, provenance, lifecycle and attempt budget. | The controller admits and schedules tasks. Expansion can coexist with its parent. |
| Discovery | A reported finding, pinned artifact and optional receipt. | Retained independently of whether its candidate improves the score. |
| Policy | A snapshot in, structured proposals and rationale out. | Advises; cannot bypass admission, provenance or capacity checks. |
| Executor | A bounded attempt in its assigned environment, returning a `TurnReport`. | Produces artifacts and findings; does not certify its own score. |
| Evaluation | Checks the frozen candidate against the task's metric contract. | A model's approval cannot replace an evaluator receipt. |

The controller is deterministic lifecycle machinery; the policy may be Python or an
LLM-backed subflow. A strong model can supply policy judgments without becoming the
authority for leases, recovery or measured promotion. Review and integration remain
separate: review judges a proposal; integration constructs and evaluates a candidate.

```mermaid
flowchart TD
    subgraph Current[Implemented contracts]
        C[Controller and task frontier] --> E[Compatible executor flow]
        E --> V[Freeze and optional evaluation]
        V --> D[Persisted discovery]
        D --> P[Worker or custom policy]
        P -->|Validated proposals| C
        D --> J[Derived search.json catalog]
        J -->|Next-turn context| E
    end
    D -.-> S[Proposed scoped discovery service]
    S -.->|Query and incremental delivery| E
    S -.->|Relevant evidence| P
```

Solid paths are implemented; dashed paths are roadmap items. Publication occurs after
the optional evaluator, before fallible decision-policy work. This is not live streaming
of findings during an unfinished worker turn.

### Decisions and executors in this branch

- With `policy_flow=None`, worker proposals remain the default.
- A compatible `policy_flow` receives `PolicyInput` and returns `Decision`. It can use
  ordinary Python rules without calling a model, or call its bound coordinator.
- The built-in model policy offers global and hybrid modes. Hybrid retains worker-led
  local exploration and lets a coordinator propose cross-task synthesis. Both use the
  same controller admission rules; optional synthesis review remains separate.
- A compatible `executor_flow` receives the assigned `worker` and `workdir` bindings and
  returns `TurnReport`. More specialized role/environment requirements need an explicit
  adapter. A bounded Flame-Chase-style loop can be such an executor; an arbitrary
  unbounded flow cannot simply be substituted without defining its budget and result.

The runtime persists a discovery before making its decision call. Pending decisions,
precharged retry attempts and idempotent application make interruption recovery explicit.
Policy calls are currently processed serially by the scheduler; background policy
execution is not implemented. HMZ already supports
[subflow composition](https://humanfia.ai/humanize/builder/calling-flows); the adapter defines the
additional contract Braid requires rather than replacing that facility.

## Shared information: protocol first, storage second

Today, `FlowContext.state` is authoritative and `search.json` is a derived catalog.
Prompts include recent discoveries and pinned sources. There is no scoped discovery
query API, shared SQL service, subscription mechanism or vector index in this branch.

The proposed information protocol is:

| Operation | Required meaning |
| --- | --- |
| `publish` | Idempotently record a discovery with its author, task and attempt. |
| `get` | Read an exact discovery ID and revision. |
| `query` | Retrieve relevant findings with explicit scope/version filters. |
| `poll` | Read incremental notifications after a durable cursor. |
| `ack` | Confirm consumption, separately from transport delivery. |

These are **TODO interfaces**, not existing SDK calls. A useful discovery carries its
claim, scope, version, source task/attempt, artifact references, evidence, status and
optional `supersedes` relation. Kernel-specific scope might include hardware, workload,
dtype and shape; the generic contract should not hardcode them. Evidence status must
distinguish tentative, checked, contradicted and superseded claims. A failed experiment
can still supply useful evidence. A checked local claim is not a global score guarantee.

Messages request attention; discoveries preserve reusable evidence; task records control
execution. Keeping these distinct avoids treating every chat message as established
knowledge. Large traces and code belong in artifact storage/Git, with references in the
catalog. Workers should use validated operations, not mutate controller SQL tables.

For a first local backend, SQLite is sufficient for a searchable discovery index. Keep
`ctx.state` as the single lifecycle authority and derive the index from retained records
and a durable outbox. A crash between state persistence and indexing must be repairable
by replay; event IDs make replay idempotent. Do not introduce two authoritative task
states through independent writes to HMZ state and SQL. Moving authority into a service
later would require an explicit migration and recovery protocol.

For multiple machines, expose the same protocol through a service with an appropriate
database backend. Do not treat a shared SQLite file over a network filesystem as a
distributed database; SQLite documents the [same-host requirement for WAL](https://www.sqlite.org/wal.html).
Retrieval should default to the task's sources, relevant recent
findings and scoped queries, rather than broadcasting the entire history to every worker.

## Staged work and acceptance criteria

1. **Policy and executor contracts — implemented in this branch.** Preserve worker-only
   behavior; accept Python/model policies and compatible executor flows. Check malformed
   results, bounded retries, stale sources, duplicate decisions, cancellation and resume.
   A child must not promote its own candidate or escape its assigned capabilities.
2. **Scoped discoveries — TODO.** Implement the protocol above with a rebuildable local
   index. Test cursor replay, duplicate publication, supersession, version filtering and
   crash recovery. Measure whether retrieved evidence is actually cited and used.
3. **Scheduling and adapters — TODO.** Separate slow policy work from worker dispatch;
   record snapshot versions and revalidate proposals before admission. Add explicit
   resource-aware executors as needed. Dependency semantics, including AND/OR proof
   obligations, require their own contract and are not implied by provenance edges.
4. **Case studies and ablations — TODO.** Compare independent sampling, report sharing,
   complementary allocation and synthesis under equal model/GPU/wall-time budgets.
   Keep executor, evaluator and workload fixed when testing a collaboration mechanism.

For high-throughput kernel exploration, a candidate study could test whether discoveries
about packing/layout and grouped compute motivate a new joint experiment. This is a
hypothesis, not an existing result. Record valid-candidate rate, duplicate experiments,
cross-task discovery reuse, time/GPU-hours to a target, synthesis success rate and the
best validated end-to-end throughput under fixed latency/correctness constraints.
Isolated kernel speedups are diagnostic, not the final success criterion.

The decisive comparison is the incremental value of information reuse and recomposition
after accounting for their costs. This branch does not establish arbitrary-flow
compatibility, hundred-agent scaling, or a 1.2× end-to-end improvement.
