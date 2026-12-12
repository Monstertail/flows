# Braid

**Independent exploration, collaborative synthesis.**

Braid is a model-agnostic flow for adaptive parallel exploration. It starts with a configurable
number of independent tasks. Workers publish intermediate discoveries and may propose follow-up
experiments, including joint tasks drawing on multiple exploration histories. The controller
admits, schedules and retires tasks asynchronously within the run's resource and budget limits.
New discoveries can change the decomposition of the problem without restarting unrelated work.

Braid is a coordination policy, not a prescribed cast of agents. A worker can use any compatible
HMZ model/harness. A separate planner or reviewer is optional. Tasks may use a single worker or
optional alternating workers; no particular provider or model is required. The current adapter
works on versioned Git artifacts and can use an independent, task-specific evaluator.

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

The planner proposes the initial objectives. After that, **workers propose; the controller
admits and schedules; an optional reviewer reviews synthesis proposals; the optional
evaluator judges candidates.** There is no mandatory central LLM that replans every worker.

At the start of a turn, a worker receives its task checkpoint, recent discoveries
(`report_context`, default 12), and its pinned source reports. The worker may abstain or
propose follow-up experiments. The controller checks that source IDs exist and are distinct,
that synthesis draws on at least two distinct tasks, that an explicitly chosen base belongs
to the sources, and that exact-duplicate and capacity limits permit admission. With a reviewer
configured, unapproved synthesis proposals are rejected. Admitted tasks enter the ready queue.

Exploration normally starts from the reporting task's candidate. Synthesis starts from the
best validated commit (or the baseline if there is none), unless a source commit is selected
explicitly. It is a fresh experiment, not an automatic multi-parent Git merge. A nonwinning
or negative result remains available for later exploration.

The current policy is intentionally small: worker-generated proposals, bounded fan-out,
exact duplicate suppression and asynchronous scheduling. It does not yet measure coupling
strength, estimate information gain, semantically deduplicate hypotheses or optimize
budget allocation. Whether particular expansion or synthesis decisions help is an empirical
question.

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

All bindings are runtime configuration. For example, a cheap coding model can fill `worker`
and a stronger model can fill `reviewer`; a homogeneous team or no reviewer is equally valid.

## Run from a development checkout

Run from a clean Git task repository (not from the flows repository). Choose model identifiers
supported by your HMZ installation.

```sh
BRAID_FLOW=/absolute/path/to/flows/braid
WORKER=your-harness/your-model
REVIEWER=your-harness/your-review-model

hmz exec -f "$BRAID_FLOW" \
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
| `report_context` | `12` | Recent discovery count supplied to workers, in addition to their pinned sources. |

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

The catalog includes task states, source report IDs, retained commits, evaluation receipts and
review decisions. `FlowContext.state` is authoritative; a JSON view and raw evaluator logs live
in run scratch space. Attempt counters are reserved before dispatch, so interruption cannot
provide unlimited free retries. Resume requires the same objective, parameters and source HEAD.
Worktrees left by an abrupt process death may need manual cleanup; their candidate refs are retained.

The Git adapter is meant for cooperative agents, not an adversarial security sandbox. Linked
worktrees share Git objects and the machine. Use a protected evaluator and OS/container
isolation for untrusted code. For GPU campaigns, separate evaluator processes are not enough
to guarantee GPU measurement isolation: assign exclusive devices or use an external resource
lease. The new flow does not yet integrate HMZ GPU EnvPool or PFC receipt-backed publication.

## Validation and case studies

The model-free controller tests cover dynamic growth, finite and unlimited worker caps,
provenance, optional review, rotation, and resume. Git-adapter tests run real local Git worktrees
and independent toy evaluation. Full HMZ fake/live runtime compatibility, formatting checks,
remote environments and real-model/GPU experiments remain to be validated.

High-throughput kernel optimization is one case study. An appropriate experiment tests whether
findings about producer layout and consumer computation can generate a better joint candidate,
then revises the exploration frontier using the new evidence. Compare with Parallel Flame Chase
and ordinary parallel workers under the same models, scope, workloads and evaluation budgets.

See also [Parallel Flame-Chase](https://humanfia.ai/flows/flame-chase),
[Recursive Lean Prover](https://github.com/humanfia/recursive-lean-prover-flow),
[The Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer) and
[Parallel kernel agents](https://jinweiyao.me/blog/parallel-kernel-agents/).
