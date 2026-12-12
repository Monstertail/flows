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
        J --> Q[Scoped search and bounded context]
        Q -->|Pinned, relevant and unread cards| E
        Q -->|Evidence excerpts| P
    end
    J -.-> S[Future remote or indexed store]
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

`FlowContext.state` remains authoritative and `search.json` is a derived catalog. The
branch now pins each task's previous report and sources, combines relevant historical
findings with unread delivery, and provides read-only scoped search/get/paginated read.
The worker packet and built-in model/reviewer evidence snapshot have explicit byte caps.
See [the sharing contract](SHARING.md) for exact behavior and CLI examples.

| Operation | Current implementation and boundary |
| --- | --- |
| Publish | The controller records a completed turn, exact candidate and optional receipt. No mid-turn worker publication API. |
| Get/read | The helper resolves an exact discovery ID and returns full or paginated source text. IDs and candidate commits remain stable. |
| Query | Deterministic lexical retrieval with exact scope/task/commit filters; missing scope is explicitly unknown. |
| Poll | At attempt dispatch, select a bounded set of unread cards. No live subscription service. |
| Acknowledge | Successful result publication confirms only the exact offered IDs. It does not certify understanding or experimental use. |

These are flow-level contracts over existing HMZ facilities, not new SDK commands.
Optional report fields capture scope, tags, artifact references, attributed sources and
claimed contradiction/supersession. The controller resolves known IDs separately from
the original report. Scope and claims remain worker-reported; a candidate's valid
receipt does not certify every claim. A new relation never deletes an old discovery.

This adapts PFC's delivery semantics without importing its fixed-lane private runtime.
Stable IDs allow noncontiguous relevance selection without acknowledging skipped reports.
Offered IDs, packet hashes and acknowledgement state persist with the same task state.
Failure/recovery keeps pending reports available. Search/get/read do not modify state.

Messages request attention; discoveries preserve evidence; task records control execution.
Large traces and code stay in retained artifacts/Git. Workers use read-only operations
and structured result fields rather than mutating shared controller records. The helper
follows the Hub pattern of locating a snippet and then reading its source context.

The initial backend is the existing run-local catalog; no separate index or database is
needed for this contract. If scale measurements justify an index, make it rebuildable
from retained records while preserving one lifecycle authority. Cross-run memory, remote
services, semantic ranking, automatic truth resolution and read-access auditing remain
extensions. A shared SQLite WAL file over a network filesystem is not a distributed
database; see SQLite's [same-host requirement](https://www.sqlite.org/wal.html).

## Staged work and acceptance criteria

### Reuse before adding infrastructure

Reuse public HMZ facilities directly. Where an existing flow already has the required
behavior, first identify a narrow reusable contract and preserve its existing tests.
An implementation under another independently shipped flow's private modules is not
automatically a stable SDK primitive.

| Existing facility | Braid's reuse boundary |
| --- | --- |
| `load`, declared roles, agent sessions and structured outputs | Policies and executors remain normal HMZ subflows. |
| `FlowContext.state`, budgets, permissions and environment derivation | Reuse persistence and execution services; Braid specifies task and decision transitions. |
| HMZ environment pools and GPU resource declarations | Use explicit pool bindings for future benchmark adapters, rather than invent another cluster allocator. |
| PFC JSONL delivery, bounded batches and durable cursors | Adapt unread/ack semantics over existing Braid IDs/state; no extra authoritative log. Extract a shared utility only with a supported standalone packaging contract. |
| PFC receipt verification and protected Git publication | Consider extracting a bounded evaluation/publication adapter; the smaller standalone Braid adapter does not claim the same guarantees. |
| PFC facts, knowledge search and experiment records | The private implementation was inspected; public Lite disables optional knowledge/experiment modes. Current retrieval scans the existing run-local catalog to avoid duplicate storage and private packaging dependencies. Revisit extraction if an index becomes necessary. |

PFC's report cursor advances when the receiving lane successfully records its next report.
That is a delivery/recovery property, not evidence that a model understood or adopted
every delivered finding. Distinguish delivery, explicit citation, experimental use and
measured value when evaluating a new collaboration mechanism.

The additional Braid semantics are evidence-linked proposal admission, independent
parent/child lifecycles, separate durable decisions, and replaceable policy/executor
contracts. `Expand` and `Synthesize` are flow-level operations over these records; they
do not need new global HMZ SDK commands merely to deserve names.

An extracted report adapter should retain redelivery-before-ack, cursor recovery,
partial/malformed record handling and bounded batch behavior. An extracted receipt
adapter should retain exact candidate identity, evaluator-contract checks, log integrity
and idempotent publication. Tests for Braid-specific semantics should additionally cover
nonwinning sources, parent/child coexistence, final-batch review and policy failure after
result persistence. Reuse and novelty both need explicit behavior tests.

### A model can decide; the runtime commits

Policy judgments and high-level orchestration can both use an LLM. They need not be two
separate models. The deterministic controller remains responsible for validating and
committing transitions, reserving resources, charging attempts and rejecting stale results.
In this version, `Decision` proposes new experiments; it does not grant arbitrary task
cancellation, reprioritization or resource-limit changes.

An operating-system analogy is more precise than assigning one agent the role of a CPU:
the policy chooses scheduling/search strategy, the controller implements lifecycle
mechanisms, and executors run as independent processes. Shared discoveries are explicit
versioned objects, not an automatically coherent shared context. This analogy explains
responsibilities; it is not a claim that LLM workers are deterministic execution units.

### Dynamic exploration must earn its cost

Separate local adaptation, asynchronous scheduling, effort allocation and task-boundary
revision. A worker can adapt strongly inside a fixed assignment. A ready queue can keep
workers occupied without a model replanning anything. Creating more task records does
not by itself enlarge the useful search space.

Outer revision is plausible when evidence contradicts a shared assumption, exposes a
cross-task dependency, leaves a useful question without an owner, or reveals an obsolete
assignment. Keep it optional when tasks are separable and the initial scope remains useful.
Event-triggered proposals with a bounded cost are a reasonable starting point; consulting
an expensive coordinator after every step needs its own justification.

The earlier [Round 2 kernel case study](https://jinweiyao.me/blog/parallel-kernel-agents/)
already had adaptive workers and an architect integrating cross-component findings.
Preserve that strength in the baseline. Do not prohibit fixed-plan
workers from testing joint ideas just to manufacture an advantage for dynamic tasks.

| Comparison arm | Local adaptation and shared evidence | Adaptive effort | Revised task boundaries |
| --- | --- | --- | --- |
| Strong fixed plan with integration | Yes | No | No |
| Fixed tasks with adaptive allocation | Yes | Yes | No |
| Revisable tasks | Yes | Yes | Yes |
| Broad fixed tasks with integration | Yes | Yes | No |

The second versus first arm tests allocation; the third versus second tests boundary
revision; the third versus fourth tests whether broad initial scopes already suffice.
These are proposed experiment arms, not implemented allocation modes in this branch.
Current Braid can add follow-up and synthesis tasks, but has no general priority,
cancellation or existing-task rewrite API.

A controlled preliminary test can use enumerable objectives with either separable terms
or hidden pairwise interactions. Every arm must be allowed to evaluate joint candidates
and receive the same evidence. Compare under a common evaluation budget and spending cap,
and report wall time separately. A toy result tests a mechanism, not GPU performance.
If adaptive allocation or broad fixed tasks match explicit restructuring, prefer the
simpler mechanism. More messages, larger task graphs and stronger supervisor models are
not substitutes for this comparison.

### Implementation sequence

1. **Policy and executor contracts — implemented in this branch.** Preserve worker-only
   behavior; accept Python/model policies and compatible executor flows. Check malformed
   results, bounded retries, stale sources, duplicate decisions, cancellation and resume.
   A child must not promote its own candidate or escape its assigned capabilities.
2. **Scoped discoveries — initial implementation in this branch.** Pin continuity,
   select relevant/unread cards, expose scoped search/get/read, and persist exact offered
   IDs and acknowledgement records. Tests cover recovery, noncontiguous selection,
   contradictions, applicability, byte bounds and real helper use. Read-access auditing,
   semantic retrieval and large-scale indexing remain TODO; claimed use is not causality.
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
