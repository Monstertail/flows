# Collaboration contracts and roadmap

Braid separates the question **what should we explore next?** from **how should one
attempt run?** A reusable flow needs useful defaults and explicit ways to change either answer. Braid
organizes tasks into parallel groups, preserves source discoveries, and lets a policy direct
both continued work and new experiments. The current executor works on Git artifacts;
compatible HMZ executor subflows use the same attempt contract.

## 3C and the three search levels

Communication, coordination and collaboration describe complementary mechanisms. The
three search levels describe how information changes the search. They are not a one-to-one
mapping or three mandatory runtime phases.

| Search level | Information changes | Relevant mechanisms |
| --- | --- | --- |
| Parallel sampling | Independent attempts increase the chance of finding a good result. | Basic resource coordination; final result collection. |
| Complementary exploration | Tasks cover different hypotheses and adjust effort using findings. | Communication makes overlap visible; coordination changes allocation. |
| Collaborative search | Findings from different tasks change a shared decision or motivate a joint experiment. | Communication and coordination support evidence reuse and recomposition. |

| 3C | Question the template answers | Mechanism |
| --- | --- | --- |
| Communication | Who sees which discoveries, and how can they recover what they missed? | Publishing, retrieval, source IDs, group views and cross-group imports. |
| Coordination | What runs next, who runs it, and how much effort can it receive? | Joint scheduling of continuations and proposals; group/global limits; priority, pause and resume. |
| Collaboration | How does another worker's finding change the work? | Reuse in an existing task, or a sourced joint experiment with a specific question to test. |

This interpretation applies the lens from Shannon Shen's
[collaboration-layer article](https://www.agentsand.app/blog/collaboration-layer)
to parallel search; it is not a claim that the article proposes Braid. More messages,
more agents or a larger context window do not by themselves establish the third level.
An observable collaboration event links source discoveries to a subsequent experiment
and its evaluated outcome.

## What existing systems already share

Using the terms in Letta's [Studying Swarm Architectures](https://www.letta.com/blog/studying-swarm-architectures/),
Braid uses Message Board coordination within groups and direct messages for
specific dependencies. Its task graph evolves as workers propose experiments
and cite discoveries. Letta's Dynamic Workflows allow a model to write executable
control flow at runtime. In Braid, the HMZ flow defines the available operations
and the Python controller checks each proposed change to the task graph.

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

## Responsibilities

| Responsibility | Contract | Authority boundary |
| --- | --- | --- |
| Task | Objective, group, checkpoint, provenance, lifecycle and attempt budget. | The controller admits and schedules tasks. Expansion can coexist with its parent. |
| Group | Local discoveries, imported report IDs, concurrency cap and attempt budget. | Workers share within the group; global policy selects cross-group transfers. |
| Discovery | A reported finding, pinned artifact and optional receipt. | Retained independently of whether its candidate improves the score. |
| Policy | A global snapshot in; proposals, imports, task controls and rationale out. | The controller validates and applies the decision. |
| Executor | A bounded attempt in its assigned environment, returning a `TurnReport`. | Produces artifacts and findings; does not certify its own score. |
| Evaluation | Checks the frozen candidate against the task's metric contract. | A model's approval cannot replace an evaluator receipt. |

The controller is deterministic lifecycle machinery; the policy may be Python or an
LLM-backed subflow. A strong model can supply policy judgments without becoming the
authority for leases, recovery or measured promotion. Review and integration remain
separate: review judges a proposal; integration constructs and evaluates a candidate.

![Parallel groups and controller-mediated collaboration](assets/architecture.svg)

### Groups, task histories and provenance

`group_count` defines a flat set of collaboration scopes. Initial tasks are assigned
round-robin; each group may run one or several workers under `max_workers_per_group`.
`max_turns_per_group` counts attempts across all of a group's tasks, including interrupted
attempts. Every dispatch also respects the global and per-task limits.

Group membership is separate from the source graph. An expanded task may keep running
alongside its parent. A joint task may cite several histories, including imported reports,
without waiting for their source tasks to finish or win. A group needs no additional leader
agent: the same controller owns the frontier and applies the policy's decisions.

The sharing path is concrete:

1. Workers publish reports with stable IDs into their group view.
2. Global policy examines the full frontier and catalog.
3. `Decision.shares` imports selected IDs into a destination group.
4. Existing tasks can use them, or a new proposal can cite them in the same decision.

Shares are applied before proposal admission. A transfer preserves the original report,
candidate and evaluator references; it does not expose the source group's whole history.
The [sharing contract](SHARING.md) gives the JSON and query examples.

### Decisions and executors in this branch

- With `policy_flow=None`, workers propose exploration or synthesis within their own group.
  Cross-group imports and assignments require a configured global policy.
- A compatible `policy_flow` receives global `PolicyInput` and returns `Decision`. Python
  rules and model-backed policies can use the same `shares`, `prioritize`, `pause`, `resume`
  and `proposals` fields.
- The built-in model policy offers global and hybrid modes. Hybrid retains a share of
  local exploration and lets the coordinator propose synthesis. Both modes support
  cross-group imports and task controls; optional synthesis review remains separate.
- A compatible `executor_flow` receives the assigned `worker` and `workdir` bindings and
  returns `TurnReport`. More specialized role/environment requirements need an explicit
  adapter. A bounded Flame-Chase-style loop can be such an executor; an arbitrary
  unbounded flow cannot simply be substituted without defining its budget and result.

The runtime persists a discovery before making its decision call. Pending decisions,
precharged retry attempts and idempotent application make interruption recovery explicit.
By default the scheduler applies a decision before dispatching a new batch. With
`async_coordinator=true`, one background policy/review pipeline uses a detached
snapshot while the scheduler continues to publish receipts and dispatch ready work.
On return, the controller checks task controls against their original snapshots
and admits proposals against current capacity and source visibility. Pending
decisions keep the run alive. The optional `selective` trigger lets ordinary
worker proposals take the group-local path while global coordination is busy.
The [hierarchical trigger](README.md#hierarchical-coordination) also admits local
synthesis at publication, including local proposals in a mixed report. The policy
gets only the escalated proposals and the remaining budget. A worker can flag a
high cost or a major conflict. The controller also detects cross-group inputs
and assignments, and links between contradictory synthesis sources. Global
policy calls use HMZ [subflow composition](https://humanfia.ai/humanize/builder/calling-flows).

### Choosing who should see an update

One run-wide record supports several read patterns. A human can drill down in the
HTML dashboard, a coordinator can compare component and group summaries, and a
worker can inspect a scoped group board or pull a [compact global digest](SHARING.md#global-dashboard-on-demand).
Components are display labels. Sharing
one label grants no access to another group's reports. Workers can send short
unicast hints directly without invoking the coordinator. To reuse a cross-group
result as evidence, the controller still imports the exact report ID.

When a worker knows which group maintains an interface but lacks a contact, it can
[ask that group](SHARING.md#cross-group-requests). An existing task claims the edit.
The requesters and owner can then talk directly, and the owner links the outcome
to a published discovery. This uses the worker lease, HMZ state and the normal
evaluator. The coordinator can concentrate on decisions that change the search.
A claim allocates responsibility for one request. Other tasks may still modify
overlapping code in their own worktrees.

For example, 100 workers each broadcasting one update to all others would imply
9,900 recipient deliveries. Twenty groups of five would imply 400 local deliveries
under the same broadcast assumption. A dashboard has no inherent broadcast cost.
The cost depends on how often workers read it and how much enters their prompts.
Measure bytes read, duplicate experiments and time to the first validated target
when comparing a single group, scoped views and directed messages.

## Shared information: protocol first, storage second

`FlowContext.state` remains authoritative. Global `search.json` and per-group
`search-group-N.json` files are derived catalogs. Within the group's visible reports,
selection pins each task's previous report and sources, combines relevant history with
unread findings, and provides read-only search/get/paginated read.
The worker packet and built-in model/reviewer evidence snapshot have explicit byte caps.
See [the sharing contract](SHARING.md) for exact behavior and CLI examples.

| Operation | Current implementation and boundary |
| --- | --- |
| Publish | The controller records a completed turn, exact candidate and optional receipt. No mid-turn worker publication API. |
| Get/read | The helper resolves an exact discovery ID and returns full or paginated source text. IDs and candidate commits remain stable. |
| Query | Deterministic lexical retrieval inside the assigned group view, with scope/task/commit filters. |
| Share | Global policy imports exact IDs into an existing group; the controller persists the import set. |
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
parent/child lifecycles, group views and imports, durable scheduling decisions, and
replaceable policy/executor contracts. `Expand` and `Synthesize` are flow-level operations over these records; they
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
`Decision` can import discoveries, admit experiments, prioritize ready tasks, pause further
attempts and resume paused work. A pause lets a running attempt finish; resume still checks
remaining budgets. Policies cannot change the configured limits. If all remaining tasks
are paused and none are running, the flow returns with saved state; it does not automatically
run another planning turn.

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
These are experiment designs rather than preset policy modes. The current `Decision`
contract supplies priority, pause/resume and new-task admission, so a custom policy can
compare allocation alone with allocation plus revised task boundaries. Existing task
objectives remain unchanged; a new objective is represented by a new task.

A controlled preliminary test can use enumerable objectives with either separable terms
or hidden pairwise interactions. Every arm must be allowed to evaluate joint candidates
and receive the same evidence. Compare under a common evaluation budget and spending cap,
and report wall time separately. A toy result tests a mechanism, not GPU performance.
If adaptive allocation or broad fixed tasks match explicit restructuring, prefer the
simpler mechanism. More messages, larger task graphs and stronger supervisor models are
not substitutes for this comparison.

### Implementation and next steps

1. **Policy and executor contracts — implemented.** Worker-only behavior, Python/model
   policies and compatible executor subflows share explicit inputs and outputs. Results
   persist before policy calls; decision application is recoverable and idempotent.
2. **Scoped discoveries — implemented.** Continuity, relevant/unread selection, group-local
   search/get/read, exact imports and per-task acknowledgements use the same retained records.
3. **Group scheduling — implemented.** Round-robin initial assignment, group/global concurrency
   and attempt limits, ready-task priority, pause and resume. Default single-group parameters
   preserve existing saved-run contracts.
4. **Team coordination — implemented.** Per-group writer selection, optional synthesis
   specialization, hierarchical dashboards, claimable group requests, directed messages and opt-in asynchronous
   policy calls share the same task IDs and controller.
5. **Adapters — next.** Add resource-aware executors where a task needs them.
   AND/OR proof obligations would need
   their own dependency contract; provenance alone does not imply it.
6. **Case studies and ablations — next.** Compare independent sampling, report sharing,
   adaptive allocation and joint experiments with fixed worker, evaluator and workload budgets.
   Test one-worker groups before increasing within-group concurrency.

For high-throughput kernel exploration, a candidate study could test whether discoveries
about packing/layout and grouped compute motivate a new joint experiment. This is a
hypothesis, not an existing result. Record valid-candidate rate, duplicate experiments,
cross-task discovery reuse, time/GPU-hours to a target, synthesis success rate and the
best validated end-to-end throughput under fixed latency/correctness constraints.
Isolated kernel speedups are diagnostic, not the final success criterion.

The decisive comparison is the incremental value of information reuse and joint
experiments after accounting for their costs.
