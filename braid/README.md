# Braid

<p align="center">
  <img src="assets/braid-logo.png" alt="Braid mascot: three agent strands woven into a braid" width="360">
</p>

**Independent exploration, collaborative synthesis.**

Braid is a model-agnostic flow for adaptive parallel exploration. It starts with a configurable
number of independent tasks. Workers publish intermediate discoveries and may propose follow-up
experiments, including joint tasks drawing on multiple exploration histories. The controller
admits, schedules and retires tasks asynchronously within the run's resource and budget limits.
New discoveries can change the decomposition of the problem without restarting unrelated work.

Braid is a coordination template, not a prescribed cast of agents. A worker can use any compatible
HMZ model/harness. A separate planner or reviewer is optional. Tasks may use a single worker or
optional alternating workers or a compatible HMZ subflow; no particular provider or model is required.
Expand/Synthesize decisions can come from workers, a Python policy, or a model-backed policy.
The current artifact adapter
works on versioned Git artifacts and can use an independent, task-specific evaluator.

## Why "Braid"?

A **braid** weaves distinct strands together while each strand remains traceable. In this
flow, the strands are exploration histories: workers keep pursuing their own questions,
publish discoveries, and use findings from other strands to motivate new experiments.
An expanded task can coexist with its parent. A synthesis cites multiple histories and
produces a fresh candidate that must be evaluated in its own right. The mascot's three
agent strands illustrate this idea; they do not impose a three-worker limit.

Braid targets the gap between **sharing a report** and **changing the search because of
that report**. Parallel lanes can communicate useful findings while leaving a shared
assumption or a cross-task question without an explicit owner. Braid provides a small
contract for turning that evidence into an admitted follow-up or joint experiment,
preserving its sources and measured outcome. Even a candidate that loses globally can
contribute a useful discovery.

Existing HMZ flows already provide report sharing, and recursive proof flows already
support dynamic decomposition and checked reuse. Braid's proposed contribution is a
reusable, configurable contract for evidence-driven exploration in settings where local
improvements may interact and composition needs fresh evaluation. Its practical benefit
still needs comparison against strong existing flows. See the
[design comparison and evaluation plan](COLLABORATION.md).

## Architecture

![Braid architecture](assets/architecture.svg)

The controller grows and shrinks the active worker population as tasks become ready or finish.
`initial_workers` sets the initial breadth; `max_workers` caps concurrent task pipelines when set.
With `max_workers=None` there is no additional worker-count cap in Braid, although task admission,
turn budgets, evaluator concurrency and the enclosing HMZ budget still apply.

## Search primitives

![Braid search primitives: publish, expand, synthesize](assets/primitives.svg)

These are conceptual operations, not new HMZ SDK methods. They are expressed by
structured `TurnReport` and `Proposal` records.

| Operation | Meaning | Current implementation |
| --- | --- | --- |
| **Publish** | Retain a discovery whether or not its candidate is best. | Freeze the candidate; record a report and optional evaluator receipt. |
| **Expand** | Turn findings into new search questions. | Propose `kind="explore"` with source IDs and an optional source base. |
| **Synthesize** | Reconsider a shared decision using discoveries from different tasks. | Propose `kind="synthesize"` with sources from at least two distinct tasks. |
| **Continue / retire** | Continue a trajectory or stop spending effort on it. | Requeue on `continue`; retire on `complete` or `blocked`; expire at the attempt limit. |

A fork is a new task starting from a pinned commit; a request is a follow-up task proposal.
Neither requires a new conversation-fork or messaging API. Source references express
provenance rather than blocking dependencies or a demand to merge all source patches.

### Who decides?

The planner proposes the initial objectives. After that, **a policy proposes; the controller
admits and schedules; an optional reviewer reviews the final synthesis proposals; the optional
evaluator judges candidates.** The default policy uses the worker's proposals directly. There
is no mandatory central LLM that replans every worker.

At the start of a turn, a worker receives its task checkpoint, its previous report and
explicit sources, plus relevant historical findings and unread notices
(`report_context`, default 12 additional cards). The worker may abstain or
propose follow-up experiments. The controller checks that source IDs exist and are distinct,
that synthesis draws on at least two distinct tasks, that an explicitly chosen base belongs
to the sources, and that exact-duplicate and capacity limits permit admission. With a reviewer
configured, unapproved synthesis proposals are rejected. Admitted tasks enter the ready queue.
Expand does not replace its parent: parent continuation and child admission are separate decisions.

Exploration normally starts from the reporting task's candidate. Synthesis starts from the
best validated commit (or the baseline if there is none), unless a source commit is selected
explicitly. It is a fresh experiment, not an automatic multi-parent Git merge. A nonwinning
or negative result remains available for later exploration.

The default policy is intentionally small: worker-generated proposals, bounded fan-out,
exact duplicate suppression and asynchronous scheduling. Neither it nor the reference model policy
automatically measures coupling
strength, estimate information gain, semantically deduplicate hypotheses or optimize
budget allocation. Whether particular expansion or synthesis decisions help is an empirical
question.

### Shared discoveries

Completed reports remain in HMZ resumable state and a derived `search.json` catalog.
Every worker receives a bounded context packet with:

- Its own previous report and explicit sources, pinned independently of recency.
- Historical discoveries selected by deterministic lexical relevance.
- Unread reports, with source-task round-robin selection within the batch.
- Reported contradictions or supersessions concerning its sources or previously used
  discoveries. These notices remain visible across a scope mismatch, clearly flagged.

Each card preserves its report ID, candidate commit and available receipt. Long content
is explicitly excerpted; the prompt provides a read-only `CATALOG COMMAND` with `search`,
`get` and paginated `read`. Search supports exact scope, task and commit filters. Missing
scope is marked unknown; `--require-scope` requires all requested scope keys. Scope and
findings are worker claims, not facts certified by the candidate's evaluator.

`context_max_bytes` bounds the serialized shared packet; `policy_context_bytes` bounds
the evidence snapshot shown to the built-in model policy and reviewer. These are byte
limits, not whole-turn token limits. The root instruction and complete final review
decision are separate. Custom Python policies retain the full validated input and can
use its `shared_context` excerpt when calling their own models.

The controller saves the exact offered IDs, packet bytes and SHA-256 before dispatch.
Only successful result publication acknowledges those IDs. Failure or interruption
leaves them unread; a concurrent new report is never acknowledged by an older snapshot.
`used_sources` records worker attribution, separately from delivery. Unknown references
are flagged and excluded from controller-validated relationships without discarding the
completed candidate. Neither delivery nor attribution proves a performance gain.

This reuses HMZ state, shell/file environments and Git artifacts and adapts PFC's
delivery contract to task-addressed discoveries. PFC's private `ReportBus` is tied to its
fixed lanes, directory layout and independently shipped flow, so Braid does not import
that entire runtime or introduce a second authoritative database. The search-then-read
pattern follows the [Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer)
and [Hub interface](https://github.com/agentsand-app/hub/blob/14bc153476c725c7ba48bdfc692ae0b0d8f547ab/services/plugins/integrations/codex-agent-hub/plugins/agent-hub/skills/agent-hub/SKILL.md).

See [Sharing contracts and examples](SHARING.md) for report fields, query usage, failure
behavior and remaining limits. The catalog is run-local; this is not a distributed
knowledge service, semantic retriever or cross-run memory system.

## Customize decisions and execution independently

The extension points are ordinary [HMZ subflows](https://humanfia.ai/humanize/builder/calling-flows),
loaded by `load(ref)`. Python rules and model-backed reasoning use the same proposal contract;
the controller remains deterministic. No callback object is serialized into HMZ params.

| Extension | Input and output | Binding contract |
| --- | --- | --- |
| `policy_flow` | JSON `PolicyInput` task text → `Decision` JSON object | Optional `coordinator` agent and `workspace` environment; empty collections work for pure Python. |
| `executor_flow` | Assigned task prompt → `TurnReport` JSON object | Optional `worker` agent and `workdir` environment, explicitly bound to the isolated task worktree. |

Each child can return a matching Pydantic model or mapping. Unknown roles, unbound resource
pools and invalid output schemas are rejected. The child receives only capabilities granted by
the enclosing flow. Existing flows with different roles or outputs need an adapter; extra
capabilities require an appropriately declared enclosing flow. This is not arbitrary-flow
compatibility or automatic permission expansion.

### Decision choices

| Configuration | Behavior |
| --- | --- |
| No `policy_flow` | Use the worker's proposed experiments. |
| A Python flow | Generate, filter or replace proposals from the current snapshot without a model call. |
| `policy_flow=:model_policy`, `policy_params.mode=global` | A read-only coordinator selects or generates proposals from cross-task evidence. |
| `policy_flow=:model_policy`, `policy_params.mode=hybrid` | Keep a share of local worker exploration; ask the coordinator for synthesis; refill unused slots with local proposals if it abstains. |

The model policy defaults to `hybrid` and skips model consultation until evidence from two tasks
is available. Its quota rule is a reference policy, not a claim to optimal allocation. With a
single proposal slot it may choose synthesis; if the coordinator abstains, local work is retained.
`coordinator` defaults to `worker` narrowed to read-only. Binding a different model is optional;
`reviewer` remains a separate synthesis gate and is never made a writer by these settings.

```sh
# Add to a Braid run to use the included model policy:
# -p policy_flow=:model_policy -p policy_params.mode=hybrid
# Optionally bind -a coordinator=your-harness/your-model

# Or use the included pure Python rules example:
# -p policy_flow=/absolute/path/to/flows/braid/examples/rules_policy:rules_policy
# -p policy_params.max_pending=8 -p policy_params.allow_synthesis=false
```

The [rules example](examples/rules_policy/__init__.py) has no model or Braid-private imports.
To write a richer policy, read `PolicyInput` from the task text and return
`{"proposals": [...], "reason": "..."}`. Its snapshot contains the current discovery and receipt,
task frontier, incumbent, limits, selected full reports, bounded `shared_context` and the
catalog path/command. It is a JSON copy,
not a reference to live controller state. Source validation, capacity and the evaluator remain
outside the policy. Policy subflows are trusted Python code, not an adversarial sandbox.

### Execution choices and recovery

`executor_flow` replaces one worker attempt, independently of `policy_flow`. A bounded coding
loop, review loop or compatible Flame-Chase wrapper can implement that attempt. Braid still
freezes its result, evaluates the exact commit, and admits follow-up proposals. A text claim of
success cannot replace an evaluator receipt. Configure child arguments with `executor_params`.
The first adapter binds one worker; arbitrary multi-role executors and GPU pool mappings remain
TODO rather than silently reusing the reviewer as a writer.

Results are published and persisted **before** policy/review calls. Decisions retain the original
worker report, the final proposal batch, policy reference, input hash and review outcome. Ordinary
policy failure records an empty decision; it does not erase findings or repeat the worker.
Interrupted decisions have their own charged attempt counter, and applied decisions are idempotent.
An interrupted, uncommitted policy call may run again; exactly-once model invocation is not promised.

`policy_budget` and `executor_budget` accept HMZ `Budget` objects/mappings. They inherit the outer
budget when absent. A `BudgetExceeded` from either currently stops new dispatch and drains existing
pipelines; it is not automatically treated as a successful child result. An adapter that uses
budget exhaustion as its normal stopping rule should handle that rule and return its report.

Policies currently run serially at completed-result boundaries: existing workers keep running,
but a slow policy delays new dispatch. The executor is **restarted as a new charged attempt**
after interruption; arbitrary child-state resume is not implemented. `max_workers` bounds outer
pipelines, not additional agents spawned inside a custom executor. Pin external flow references
to a Git revision for reproducibility; mutable local policy code is not content-fingerprinted.

See [Collaboration design and TODO](COLLABORATION.md) for the shared-information protocol,
3C mapping, comparison with existing flows and staged extension plan.

## Design perspective

| Capability | Braid realization |
| --- | --- |
| Communication | Versioned discoveries, candidate references and evidence. |
| Coordination | Ready queue, leases, capacity, attempt limits and recovery. |
| Collaboration | Evidence-linked new exploration and joint experiments that can change the decomposition. |

These are complementary mechanisms, not mandatory sequential phases. The
[Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer) motivates a shared
layer between agents and the separation of task context from individual sessions. The
related [Sepo design](https://www.szj.io/posts/sepo.html) uses a shared repository, versioned
memory and issue/PR workflows. Braid instead focuses on the evolution of a bounded search
frontier from intermediate findings.

The [Lean Option Tree](https://antoinegg1.github.io/others/lean-check-pipeline/) (LOT) and
[Recursive Lean Prover](https://github.com/humanfia/recursive-lean-prover-flow) already support
dynamic proof exploration, asynchronous work and checked reuse of intermediate results.
Braid does not claim novelty in these abilities.

| | Proof exploration | Braid's measured optimization setting |
| --- | --- | --- |
| Search unit | Frozen proof obligation or alternative decomposition | Revisable experiment objective |
| Cross-task relation | Checked prerequisites and alternative proof routes | Discovery provenance; no requirement that a source wins |
| Composition | Prove the parent from children, then check the proof | Construct a fresh candidate; rerun the task evaluator |
| Progress | Discharge a logical obligation | Retain useful evidence independently of the global score |

The difference is the intended search semantics, not a claim that proof agents cannot
combine or revise tasks. Measured optimization can be nonmonotonic: a valid local change
can lose globally, and two individually useful changes may interact negatively. Braid makes
such combinations explicit experiments rather than treating prior successes as guarantees.
Lean is not required.

## Relationship to Flame Chase and proof flows

Flame Chase specifies **how** agents take turns within a task. Braid specifies **what** to explore
next and when findings should motivate a new joint task. In this implementation, `rotation=none`
uses one worker role with fresh sessions per turn. `rotation=alternate` alternates the `worker`
and `alternate` bindings on successive turns of the same task. It is a Flame-Chase-style
execution option, not a call to the existing unbounded Flame Chase flow. The same model can fill
both bindings. Review is independent of rotation.

Braid borrows the idea of task graphs and reusable intermediate results from recursive proof
flows; it separates local task completion from the measured value of a whole candidate. Lean
is not a dependency. Unlike a proof obligation, a locally useful optimization need not produce
an immediately superior global result.

The older [`flame_chasoid:braid`](../flame_chasoid/_braid/README.md) is the fixed three-lane Git PR
pilot. It remains available for comparison and preserves the existing receipt/publisher path.
The standalone flow uses public HMZ agents, resumable state, worktrees and shell/file interfaces
instead of importing another flow's private modules. A future shared Git PR executor could be
exposed as a bounded subflow; this implementation does not claim parity with PFC's publisher.

## Roles

| Role | Required? | Responsibility |
| --- | --- | --- |
| `worker` | Yes | Runs independently spawned exploration or synthesis sessions. |
| `planner` | No | Generates the initial complementary objectives; defaults to the worker narrowed to read-only. |
| `reviewer` | No | Reviews synthesis proposals in a read-only turn; does not determine scores or write candidates. |
| `alternate` | Only for `rotation=alternate` | Alternates as a writer within a task. |
| `coordinator` | No | Read-only model consulted by a configured policy; defaults to the worker narrowed to read-only. |

All bindings are runtime configuration. For example, a cheap coding model can fill `worker`
and a stronger model can fill `reviewer`; a homogeneous team or no reviewer is equally valid.

## Run from a development checkout

Run from a clean Git task repository (not from the flows repository). Choose model identifiers
supported by your HMZ installation.

```sh
BRAID_FLOW=/absolute/path/to/flows/braid
WORKER=your-harness/your-model
REVIEWER=your-harness/your-review-model

hmz exec -f "$BRAID_FLOW:braid" \
  -a worker="$WORKER" \
  -a reviewer="$REVIEWER" \
  -p initial_workers=4 \
  -p max_workers=12 \
  -p budget.duration=1h \
  "$(cat TASK.md)"
```

Omit the reviewer binding for an all-worker run. To use alternating writers, bind `alternate`
and set `rotation=alternate`. In SDK calls, `Params(max_workers=None)` removes the Braid
concurrency cap; use your HMZ CLI's JSON null representation if setting it on the command line.

For a measured task, also supply a fixed evaluator command, allowed change paths and metric
contract. Example (with an evaluator that prints exactly one `SCORE: <number>` line):

```sh
# Add these options to the command above:
# -p 'evaluator_command=python tools/eval.py'
# -p 'allowed_paths=["src/kernel.py"]'
# -p direction=maximize
# -p score_label=SCORE
```

`score_label=CYCLES` and `direction=minimize` can express the legacy scalar contract; no
particular metric or hardware is required. Without an evaluator, Braid retains versioned
research artifacts and reports but does not declare a validated best candidate.

## Parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `initial_workers` | `3` | Initial independent task count; not a hard limit. |
| `max_workers` | `8` | Maximum active task pipelines; `None` disables this additional cap. |
| `max_queued_tasks` | `64` | Backpressure on newly admitted pending tasks, not a limit on the population's lifetime. |
| `max_new_tasks_per_turn` | `2` | Maximum new task proposals considered from a completed report. |
| `max_turns_per_task` | `3` | Bound on attempts per task, including interrupted attempts. |
| `max_total_tasks` | `None` | Optional lifetime limit on created tasks. |
| `rotation` | `none` | `none` or `alternate`; independent of proposal review. |
| `evaluator_command` | `None` | Task-specific trusted argv string, run without an implicit shell. |
| `allowed_paths` | `[]` | Repository-relative files or directory prefixes allowed to change; required for evaluation. |
| `direction` | `maximize` | `maximize` or `minimize`. |
| `score_label` | `SCORE` | Exact single metric output field. |
| `evaluation_parallelism` | `1` | Independent limit on concurrent evaluator commands. |
| `evaluation_timeout` | `3600` | Timeout in seconds for each evaluation command. |
| `report_context` | `12` | Additional relevant/unread cards, beyond own-history and source pins; at most 1000. |
| `context_max_bytes` | `24576` | Serialized UTF-8 byte cap for the worker's shared discovery packet; minimum 8192. |
| `policy_context_bytes` | `65536` | JSON evidence-snapshot byte cap for the built-in model policy/reviewer; minimum 8192. |
| `context_scope` | `{}` | Exact applicability filters for automatic selection; unknown scope stays visible and flagged. |
| `policy_flow` | `None` | Compatible HMZ decision flow; unset uses worker proposals. |
| `policy_params` | `{}` | JSON configuration for that decision flow. |
| `policy_budget` | `None` | Optional child HMZ budget for a policy call. |
| `max_policy_attempts` | `2` | Charged policy/review attempts per published report, including interrupted calls. |
| `executor_flow` | `None` | Compatible HMZ executor flow; unset runs one worker turn. |
| `executor_params` | `{}` | JSON configuration for that executor flow. |
| `executor_budget` | `None` | Optional child HMZ budget for one executor attempt. |

The flow ends when the frontier is exhausted or its HMZ budget stops further work. Task
proposals are processed at completed turn boundaries. The first implementation uses a finite
fan-out, exact duplicate suppression, a fresh session per turn, and a single controller; it does
not infer a full semantic dependency graph or promise that all proposed collaborations help.

## Artifacts, evaluation and recovery

Every task turn starts from a pinned Git commit in an isolated HMZ worktree. The controller
freezes the result in a new detached commit and retains a reference under
`refs/hmz/braid/<run-id>/`. A separate checkout is used for configured evaluation. A candidate
must stay within the allowed path contract, pass the evaluator, and produce a finite score to
be considered for the best ref. The original repository checkout and its branch are not
intentionally updated by the publisher; a best ref is available for explicit inspection or adoption.

The catalog includes task states, source report IDs, retained commits, evaluation receipts,
context delivery records and review decisions. `FlowContext.state` is authoritative; a JSON view,
exact offered context packets and raw evaluator logs live
in run scratch space. Attempt counters are reserved before dispatch, so interruption cannot
provide unlimited free retries. Resume requires the same objective, parameters and source HEAD.
Worktrees left by an abrupt process death may need manual cleanup; their candidate refs are retained.
Old state records remain readable with defaults for new decision/delivery fields; cross-version run resume
is not guaranteed because new parameters change the saved contract hash. Within this version,
pending decisions resume separately from completed workers. Continued parents now enter FIFO
before their new children because result publication precedes policy admission.

The Git adapter is meant for cooperative agents, not an adversarial security sandbox. Linked
worktrees share Git objects and the machine. Use a protected evaluator and OS/container
isolation for untrusted code. For GPU campaigns, separate evaluator processes are not enough
to guarantee GPU measurement isolation: assign exclusive devices or use an external resource
lease. The new flow does not yet integrate HMZ GPU EnvPool or PFC receipt-backed publication.

## Validation and case studies

Controller tests cover dynamic growth, provenance, review, rotation, interruption and idempotent
decision admission. Adapter and end-to-end tests use the real HMZ fake runtime pinned at
`2ace4953ba2de3653c919fd01041b729c3fbc30c`, real Git worktrees and an independent toy evaluator.
They cover default/Python/model policies, compatible executor subflows, final-batch review,
capability/output rejection and preservation of discoveries after policy failure. These tests do
not demonstrate real-model quality, compatibility with every HMZ version, remote execution,
GPU performance, large-scale throughput or superiority over another flow.

Sharing tests cover old relevant findings, own/source continuity, exact-ID acknowledgements,
failed-turn redelivery, scope conflicts/unknown conditions, bounded Unicode payloads, paginated
read-only retrieval, policy excerpts and context-preparation failures that preserve unrelated work.
They exercise real helper commands and candidate evaluation without using model or GPU services.

High-throughput kernel optimization is one case study. An appropriate experiment tests whether
findings about producer layout and consumer computation can generate a better joint candidate,
then revises the exploration frontier using the new evidence. Compare with Parallel Flame Chase
and ordinary parallel workers under the same models, scope, workloads and evaluation budgets.
The [high-throughput task template](examples/high_throughput/TASK.md) specifies what to freeze,
what evidence workers should retain, and how to compare sharing modes before spending GPU time.

See also [Parallel Flame-Chase](https://humanfia.ai/flows/flame-chase),
[Recursive Lean Prover](https://github.com/humanfia/recursive-lean-prover-flow),
[The Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer) and
[Parallel kernel agents](https://jinweiyao.me/blog/parallel-kernel-agents/).
