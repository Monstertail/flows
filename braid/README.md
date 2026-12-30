# Braid

<p align="center">
  <img src="assets/braid-logo.png" alt="Braid mascot: three agent strands woven into a braid" width="360">
</p>

**Parallel groups, shared discoveries, adaptive exploration.**

Braid is a model-agnostic HMZ flow template for parallel exploration. Workers pursue tasks
in groups, publish discoveries, and propose follow-up or joint experiments. Members of a group
share reports directly. A controller imports selected discoveries across groups and schedules
both existing tasks and new experiments within the run's limits.

Use one model for the whole team or specialize by group and role. Workers can send a
short hint to one task, and a read-only coordinator can run in the background. A Python policy
or model-backed policy can choose what to explore next; a compatible HMZ executor subflow can
run an attempt. The current artifact adapter works on Git artifacts and supports an independent,
task-specific evaluator.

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

Existing HMZ flows provide report sharing, and recursive proof flows support dynamic
decomposition and checked reuse. Braid gives exploratory work a configurable contract:
retain findings from any candidate, control where they are shared, and use them to select
continuations or new experiments. See [the design comparison](COLLABORATION.md).

## Architecture

![Global dashboard, group boards and an optional coordinator above parallel tasks that can synthesize locally or exchange a scoped request and reply](assets/architecture.svg)

In [hierarchical mode](#hierarchical-coordination), groups can read a compact global
dashboard on demand and run their own joint experiments. The global policy handles
cross-group decisions, high costs and major conflicts. The Python controller
enforces the same source, queue and budget checks on both paths.

The controller schedules ready tasks asynchronously. `initial_workers` is the **total initial
task count**, distributed round-robin over `group_count` groups. The default `group_count=1`
keeps the original shared-group behavior. `group_count` cannot exceed `initial_workers`.

Each group is a collaboration scope: its workers see local discoveries and exact reports
imported by the controller. Every worker keeps an isolated task worktree. A group may have
one concurrent worker or several; it does not require another leader agent or nested flow.

| Limit | What it bounds |
| --- | --- |
| `max_workers` | Concurrent task pipelines across the run. |
| `max_workers_per_group` | Concurrent task pipelines in each group; optional. |
| `max_turns_per_task` | Charged attempts for one task. |
| `max_turns_per_group` | Charged attempts across all tasks in each group; optional. Failed and interrupted attempts count. |

The group limit and global limit both apply at dispatch. `None` removes that additional limit;
outer HMZ budgets, task limits and evaluator concurrency still apply. Group visibility is a
**collaboration boundary, not OS security isolation**: worktrees share Git objects and the machine.

### One state, different views

The run prints the path to `dashboard.html` in HMZ scratch space. Open it locally
and refresh to inspect a new snapshot. Expand a group, then a task, to see report
IDs, summaries, candidate commits and scores. There is no dashboard server.

| Reader | Default view | Detail available on demand |
| --- | --- | --- |
| Operator | `dashboard.html` | Run → component → group → task history |
| Coordinator | `dashboard.json` via `PolicyInput.dashboard_path` | Group counts, latest IDs and valid scores, then exact reports via the global catalog |
| Worker | `dashboard-group-N.json` via `GROUP DASHBOARD` | Local tasks, latest results and explicit imports, then the scoped catalog |
| Worker, on demand | `dashboard-global.json` via `GLOBAL DASHBOARD` | Group activity, best scores, latest report IDs, contradiction counts and optional public notes |

The last view is enabled by hierarchical coordination or independently with
`-p global_digest=true`. Append `dashboard` to the supplied `CATALOG COMMAND` to read
up to eight groups. Use `dashboard --offset N` with the returned `next_offset`.
A text-only worker can request a page on its next turn. Reading the digest does
not import a report. See [visibility and paging](SHARING.md#global-dashboard-on-demand).

`components` maps group IDs to display names. Groups with the same name share a
rollup. Each group still controls its own evidence. An unlisted group appears under
`default`. Local best scores use valid receipts from local candidates. The run best
also considers the measured baseline.

For a small team working on the same question, keep `group_count=1`. Reading every
update across a large team costs context, encourages workers to repeat an early
winner and can mix measurements made under different conditions. Group views keep
the common source of truth while limiting what workers need to read. Use an
explicit import when another group's finding should become citable evidence.

### Directed messages

Address a **task ID** so the recipient can change models between turns. Shell-capable
built-in workers get an HMZ `braid-peer` command to list peers, send one hint or
poll their inbox mid-turn. All workers and custom executors can also return
`TurnReport.messages`. The next receiving attempt gets a bounded `PEER INBOX`.
For example, a worker can return this field alongside its status and summary.

```json
{"messages":[{"to_task":"task-2","text":"Check the stride on the transposed input before retuning."}]}
```

The default scope is one group. Set `peer_scope=global` for unrestricted cross-group unicast or
`off` to disable messaging. A hint grants no catalog access and never promotes a
candidate. Messages are separate from public reports, dashboards and the returned
catalog. The [delivery protocol](SHARING.md#directed-task-messages) explains live
commands, limits, retry behavior and the trust boundary.

### Cross-group requests

Use `-p group_requests=true -p peer_scope=group` with at least two groups. The
[example run](#mixed-team-with-four-groups-and-two-components) enables this mode.
One model can do all the work, or each group can use a different model. No coordinator
call is required for posting, claiming, talking or returning a result.

Suppose two attention workers need the same weight layout. They know that the packing
group maintains it, but they do not know who is already working on it. The request
lets one task take responsibility while others keep exploring.

| Step | How it works |
| --- | --- |
| Ask a group | Both workers post the same key and text to the packing group. The controller keeps one ticket and registers both task IDs. |
| Claim | One running task in the target group claims the ticket. If two try together, only the first succeeds. A claim covers this request, not the whole file. |
| Talk directly | Each requester can message the owner and vice versa by supplying the ticket ID. Other workers keep their existing permissions. |
| Return the result | The owner publishes a short answer in `request_results`. The controller attaches that turn’s report ID, frozen commit, and any evaluator verdict and score. All requesters can retrieve it, even if their peer inbox is full. |

If you already know a reachable task, send it a normal hint. When only a request
connects two groups, use its ID for each message. The temporary route closes on
release or resolution. A result points to evidence. To cite a full report from
another group, the controller must still import it.

Workers can check `braid-peer requests` during a shell session or use the
`GROUP REQUESTS` cards in the next turn. A task that finishes, runs out of
turns or has no remaining group budget will not wake up for an answer. The
operator can still follow the outcome in `dashboard.html`. Unclaimed work
remains visible and does not keep the run alive.

See the [command walkthrough and report-only example](SHARING.md#cross-group-requests)
for key matching, retries, handoff and result delivery.

## Search primitives

![Braid search primitives: publish, expand, synthesize](assets/primitives.svg)

These are conceptual operations, not new HMZ SDK methods. They are expressed by
structured `TurnReport` and `Proposal` records.

| Operation | Meaning | Current implementation |
| --- | --- | --- |
| **Publish** | Retain a discovery whether or not its candidate is best. | Freeze the candidate; record a report and optional evaluator receipt. |
| **Expand** | Turn findings into new search questions. | Propose `kind="explore"` with source IDs and an optional source base. |
| **Synthesize** | Reconsider a shared decision using discoveries from different tasks. | Propose `kind="synthesize"` with sources from at least two distinct tasks. |
| **Continue / pause / resume** | Allocate more attempts to a task, hold it, or return to it later. | Workers report `continue`, `complete` or `blocked`; policy decisions can `prioritize`, `pause` and `resume` tasks within their budgets. |

A fork starts a new task from a pinned commit. A group request asks an existing
task for help. If the work needs a separate experiment, propose one through the
usual admission policy. Source references track provenance and leave the original
tasks free to continue.

### Who decides?

The planner proposes the initial objectives. Workers or a policy propose follow-ups.
The controller admits and schedules tasks. An optional reviewer checks synthesis
proposals and an independent evaluator can measure candidates. The default policy
uses the worker's proposals within its group. Cross-group imports or assignments
require a global Python policy or the built-in model policy.

At the start of a turn, a worker receives its task checkpoint, its previous report and
explicit sources, plus relevant historical findings and unread notices
(`report_context`, default 12 additional cards). The worker may abstain or
propose follow-up experiments. The controller checks that source IDs exist, are distinct and are visible to the destination
group; that synthesis draws on at least two distinct tasks; that an explicitly chosen base
belongs to the sources; and that duplicate and capacity limits permit admission. Where
review applies, unapproved synthesis proposals are rejected. Admitted tasks enter the ready queue.
Expand does not replace its parent: parent continuation and child admission are separate decisions.

Exploration normally starts from the reporting task's candidate. Synthesis normally starts from the
best validated commit visible to the destination group (or the baseline if there is none),
unless a source commit is selected explicitly. It is a fresh experiment, not an automatic multi-parent Git merge. A nonwinning
or negative result remains available for later exploration.

### Hierarchical coordination

Use `-p policy_flow=:model_policy -p coordinator_trigger=hierarchical -p async_coordinator=true`.
The [four-group example](#mixed-team-with-four-groups-and-two-components) shows the full command.
A compatible Python policy can replace `:model_policy`.

Suppose two attention tasks report a faster layout and a cheaper reduction. A worker
can propose a joint test using those two report IDs. The controller checks the sources
and budget, then schedules a regular group writer in a fresh worktree. The group keeps
its usual model rotation. The default base is the best validated **local** candidate
including the baseline. An imported winner cannot silently become the base.

| What needs a decision | Who handles it |
| --- | --- |
| Ordinary exploration or synthesis from local tasks | The group. Local synthesis skips the coordinator, reviewer and dedicated `synthesis_worker`. |
| A proposal targets another group or cites a foreign report, even one already imported | Global policy. The target group must have the exact sources before admission. |
| A worker sets `proposal.escalation` to `high_cost` or `major_conflict` | Global policy. Explain the expected expense or conflict in `rationale`. |
| A synthesis cites two reports linked by a validated `contradicts` reference | Global policy. The controller checks the link, while the claim itself still needs testing. |
| An entire turn needs global help, including a request to import evidence without spawning work | Tag the report `cross_group`, `high_cost` or `major_conflict`. This escalates the whole batch. |

Cost is declared by workers. The router does not predict GPU time or token spend.
Routine blockers, isolated disagreements and the request/claim/P2P protocol
do not call the coordinator. A proposal-level flag keeps unrelated work local.

The controller splits a mixed report once, in worker order up to `max_new_tasks_per_turn`.
It handles local proposals immediately. Each local proposal consumes one slot even if
admission fails. A single policy call gets the escalated subset and remaining slots.
With async coordination, local work can run while the call is pending. The policy can
abstain, share evidence or propose new work. A declined escalation stays declined,
including in hybrid mode. The optional reviewer and specialist writer apply only
to synthesis on the global path. [See a mixed report and its recovery behavior](SHARING.md#mixed-proposals).

### Shared discoveries

HMZ resumable state retains all reports. Workers receive their group's derived catalog,
`search-group-N.json`, while a global policy receives the full `search.json`. A worker's
bounded context combines:

- Its own previous report and explicit sources.
- Relevant historical findings visible to its group.
- Unread findings from different tasks and updates to sources already in use.

Reports keep their original IDs, candidate commits and available evaluator receipts.
Workers can search the group catalog, fetch an exact report, or read long reports in pages.
A cross-group import names the exact IDs to add to that view; it does not subscribe the group
to every future report from the source. Imports also work without creating a new task.

The shared layer reuses HMZ state, shell/file environments and Git artifacts, adapting
[PFC's unread-report handling](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/_parallel_flame_chase/persistence/events.py)
and the search-then-read interaction from the
[Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer) and
[Hub interface](https://github.com/agentsand-app/hub/blob/14bc153476c725c7ba48bdfc692ae0b0d8f547ab/services/plugins/integrations/codex-agent-hub/plugins/agent-hub/skills/agent-hub/SKILL.md).
See [Sharing contracts and examples](SHARING.md) for selection, visibility, byte limits and recovery.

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
| No `policy_flow` | Admit worker-proposed exploration or synthesis within the worker's group. No automatic cross-group imports. |
| A Python flow | Select proposals, cross-group imports and task controls from the global snapshot. |
| `policy_flow=:model_policy`, `policy_params={"mode":"global"}` | A read-only coordinator chooses proposals, imports, priorities, pauses and resumes. |
| `policy_flow=:model_policy`, `policy_params={"mode":"hybrid"}` | Retain a share of local exploration; the coordinator can add synthesis, imports and task controls. Refill unused proposal slots with local work. |

These model-policy choices apply to `always` and `selective`. Hierarchical mode
handles the local proposals first and gives the coordinator full discretion over
the escalated subset in either mode.

The model policy defaults to `hybrid`. It can share evidence or adjust ongoing tasks even when
it proposes no new experiment. With a single proposal slot it may choose synthesis; if it
abstains, local work is retained.
`coordinator` defaults to `worker` narrowed to read-only. Binding a different model is optional;
`reviewer` remains a separate synthesis gate and is never made a writer by these settings.

```sh
# Add to a Braid run to use the included model policy:
# -p policy_flow=:model_policy -p 'policy_params={"mode":"hybrid"}'
# Optionally bind -a coordinator=your-harness/your-model

# Or use the included pure Python rules example:
# -p policy_flow=/absolute/path/to/flows/braid/examples/rules_policy:rules_policy
# -p 'policy_params={"max_pending":8,"allow_synthesis":false}'
```

The [rules example](examples/rules_policy/__init__.py) uses ordinary Python. Both Python and
model-backed policies receive `PolicyInput` and return the same `Decision`:

```json
{
  "shares": [{"group_id": "group-1", "sources": ["task-2:1"]}],
  "prioritize": ["task-1"],
  "pause": ["task-3"],
  "resume": [],
  "proposals": [],
  "reason": "Let group-1 test the observed layout interaction before expanding the search."
}
```

Use task/report IDs present in the supplied snapshot. `PolicyInput` includes the task frontier,
groups, imports, charged group attempts, incumbent, limits, selected reports, bounded
`shared_context`, `dashboard_path` and the global catalog command. The optional `Proposal.group_id` selects an
existing destination group; if omitted, it uses the triggering task's group.

Decision application follows this order:

1. **Share exact reports.** Apply `shares` before admitting proposals, so a new task can cite
   a report imported by the same decision.
2. **Pause or resume tasks.** A pause on a running task lets its current attempt finish and
   stops later attempts. Resume remains subject to task, group and outer run budgets.
3. **Admit proposals.** Check source visibility, review outcomes and capacity.
4. **Prioritize ready tasks.** Move the listed ready task IDs to the front of the dispatch queue.

Policies run at completed-result boundaries. If all remaining tasks are paused and no work
is running, the flow returns with those tasks saved; it does not make an idle planning call
or automatically resume them.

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

### Background coordination

By default, the scheduler waits for each decision before refilling open slots.
Set `async_coordinator=true` to let ready work and continuations start while one
policy/review call chain runs on a detached snapshot. The Python controller remains
the only scheduler. It rechecks capacity, sources and imports on return. It skips
pause, resume and priority changes for tasks that advanced since the snapshot and
records `control_not_applied`. Decisions remain pending until applied, including
when the workers have finished. The live dashboard may be newer than the snapshot.

With a configured policy, `coordinator_trigger=selective` calls it for a blocked
report, an explicit `escalate` tag, a reported contradiction or a synthesis proposal.
Other reports use the group-local worker policy and can expand immediately. Use
[`hierarchical`](#hierarchical-coordination) to let groups decide routine synthesis,
or `always` when every report needs global selection. Binding a coordinator alone
does not enable a policy. Async mode overlaps calls with useful work, but a long
queue of decisions can still extend the end of the run.

The executor is **restarted as a new charged attempt**
after interruption; arbitrary child-state resume is not implemented. `max_workers` bounds outer
pipelines, not additional agents spawned inside a custom executor. Pin external flow references
to a Git revision for reproducibility; mutable local policy code is not content-fingerprinted.

See [Collaboration design and TODO](COLLABORATION.md) for the shared-information protocol,
3C mapping, comparison with existing flows and staged extension plan.

## Design perspective

| Capability | Braid realization |
| --- | --- |
| Communication | Scoped reports, request-linked P2P and explicit cross-group imports. |
| Coordination | Exclusive claims, joint scheduling of continuations and proposals, group/global limits, priority, pause and resume. |
| Collaboration | Reuse discoveries in an existing task or create an evidence-linked joint experiment. |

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
keeps the selected writer role across fresh sessions. `rotation=alternate` alternates the `worker`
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
| `reviewer` | No | Reviews final synthesis proposals. Hierarchical mode exempts autonomous local synthesis. |
| `alternate` | When selected by `group_workers` or rotation | Starts selected groups or alternates within a task. |
| `synthesis_worker` | No | Overrides group selection and rotation for synthesis, except autonomous local synthesis in hierarchical mode. |
| `coordinator` | No | Read-only model consulted by a configured policy; defaults to the worker narrowed to read-only. |

Bind only `worker` for a homogeneous team. The planner and built-in model policy
can reuse it read-only. Review is optional. For a mixed team, `group_workers`
chooses the first writer for each group. With rotation enabled the other writer
takes even attempts. A text-only LiteLLM session can reason over its prompt and
exchange report messages. Code changes and mid-turn commands require a shell-capable
worker or a suitable executor.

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

### Mixed team with four groups and two components

Run this from a clean task repository with a `TASK.md` and replace the three
model identifiers. Each group can run two workers. The fourth group starts on
the alternate binding. The stronger model decides escalations and writes
globally selected synthesis tasks. Omit `synthesis_worker` to use it only for coordination.

```sh
BRAID_FLOW=/absolute/path/to/flows/braid
WORKER=your-harness/fast-model
OTHER=your-harness/second-model
STRONG=your-harness/strong-model

hmz exec -f "$BRAID_FLOW:braid" \
  -a worker="$WORKER" -a alternate="$OTHER" \
  -a synthesis_worker="$STRONG" -a coordinator="$STRONG" \
  -p initial_workers=8 -p group_count=4 \
  -p max_workers=8 -p max_workers_per_group=2 \
  -p 'components={"group-1":"packing","group-2":"packing","group-3":"compute","group-4":"compute"}' \
  -p 'group_workers={"group-4":"alternate"}' \
  -p peer_scope=group -p group_requests=true -p async_coordinator=true \
  -p policy_flow=:model_policy -p coordinator_trigger=hierarchical \
  -p budget.duration=1h \
  "$(cat TASK.md)"
```

For the same topology with a single model, keep only the `worker` binding and
remove `group_workers`. Keep the policy options to reuse that model for coordination.

### Three groups with one concurrent worker each

Use model identifiers available in your HMZ installation. The coordinator and reviewer may
use an Opus model; replace these placeholders with the identifiers your harness exposes.

```sh
BRAID_FLOW=/absolute/path/to/flows/braid
WORKER=your-harness/your-available-worker-model
COORDINATOR=your-harness/your-available-coordinator-model
REVIEWER=your-harness/your-available-review-model

hmz exec -f "$BRAID_FLOW:braid" \
  -a worker="$WORKER" \
  -a coordinator="$COORDINATOR" \
  -a reviewer="$REVIEWER" \
  -p initial_workers=3 \
  -p group_count=3 \
  -p max_workers=3 \
  -p max_workers_per_group=1 \
  -p policy_flow=:model_policy \
  -p 'policy_params={"mode":"global"}' \
  -p budget.duration=1h \
  "$(cat TASK.md)"
```

This creates three initial tasks, one per group. Each group can later have queued follow-up
tasks, with at most one attempt running at a time. Add `-p max_turns_per_group=12` to cap each
group at twelve charged attempts. Omit `reviewer` if proposal review is unnecessary.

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
| `initial_workers` | `3` | Total initial tasks, distributed round-robin across groups. |
| `group_count` | `1` | Number of groups; no greater than `initial_workers`. |
| `components` | `{}` | Group ID → component name for dashboard aggregation. |
| `global_digest` | `false` | Publish a compact, read-only global view for workers. Hierarchical mode enables it automatically. |
| `group_workers` | `{}` | Group ID → first writer, `worker` (default) or `alternate`. |
| `peer_scope` | `group` | Directed task messages within `group`, across groups (`global`), or `off`. |
| `group_requests` | `false` | Address another group, claim work, exchange scoped messages and return results. Requires two or more groups and peer messaging. |
| `peer_inbox_limit` | `8` | Maximum pending messages per receiving task, 1–32. |
| `max_peer_messages_per_turn` | `8` | Total accepted live and report sends per attempt, 1–16. |
| `max_workers_per_group` | `None` | Optional per-group concurrent task-pipeline cap. |
| `max_turns_per_group` | `None` | Optional total charged-attempt budget per group, across all its tasks. |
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
| `policy_flow` | `None` | Compatible HMZ decision flow; unset uses group-local worker proposals. |
| `async_coordinator` | `false` | Allow one policy and its review to overlap worker dispatch. |
| `coordinator_trigger` | `always` | `always`, `selective` or [`hierarchical`](#hierarchical-coordination). The last two require a policy. |
| `policy_params` | `{}` | JSON configuration for that decision flow. |
| `policy_budget` | `None` | Optional child HMZ budget for a policy call. |
| `max_policy_attempts` | `2` | Charged policy/review attempts per published report, including interrupted calls. |
| `executor_flow` | `None` | Compatible HMZ executor flow; unset runs one worker turn. |
| `executor_params` | `{}` | JSON configuration for that executor flow. |
| `executor_budget` | `None` | Optional child HMZ budget for one executor attempt. |

The flow returns when there is no runnable work, active attempt or pending decision,
including when all remaining tasks are paused. Budget exhaustion stops further work.
A single controller maintains the frontier and creates a fresh worker
session for each charged attempt.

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
Saved single-group runs retain contract compatibility when the new group parameters remain
at their defaults. Their tasks and reports load into `group-1`. Changing the group configuration
requires a new run. Pending decisions resume separately from completed workers. Continued
parents enter the queue before new children; `prioritize` can then adjust the ready order.

For GPU campaigns, assign exclusive devices or an external resource lease to evaluator
processes so concurrent measurements do not interfere. The new flow does not yet integrate HMZ GPU EnvPool or PFC receipt-backed publication.

## Validation and case studies

Controller tests cover dynamic growth, provenance, review, rotation, interruption and idempotent
decision admission. Adapter and end-to-end tests use the real HMZ fake runtime pinned at
`2ace4953ba2de3653c919fd01041b729c3fbc30c`, real Git worktrees and an independent toy evaluator.
They cover default/Python/model policies, compatible executor subflows, final-batch review,
capability/output rejection and preservation of discoveries after policy failure.

Sharing tests cover old relevant findings, own/source continuity, exact-ID acknowledgements,
failed-turn redelivery, scope conflicts/unknown conditions, bounded Unicode payloads, paginated
read-only retrieval, policy excerpts and context-preparation failures that preserve unrelated work.
They also cover mixed group assignments, reviewed synthesis, dashboard scoping, live
replies, LiteLLM message fallback, stale controls and budget exhaustion in both scheduling
modes. Request tests exercise competing claims, interrupted handoffs, scoped messages,
result delivery to multiple requesters and controller-supplied receipts. Hierarchy tests
cover digest isolation and pagination, local synthesis during an outstanding policy call,
mixed-batch recovery and shared proposal limits. They exercise real helper commands and candidate evaluation without using model
or GPU services.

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
