# Braid — fixed Git PR pilot

> The general [standalone Braid flow](../../braid/README.md) supports an elastic worker population, arbitrary model bindings and optional rotation. This guide describes the earlier fixed-lane Git PR pilot, preserved for compatibility and as an evaluation/publication baseline.

**Independent exploration, collaborative synthesis.**

`flame_chasoid:braid` is an experimental coordination policy for evaluator-backed
optimization. Three isolated lanes explore in parallel. Findings from different lanes can
become a bounded joint experiment, claimed by an available worker. Its complete candidate
uses the existing Git PR evaluation and publication path.

The purpose is to make cross-lane follow-up work explicit and recoverable. A source need
not be the best candidate: a negative result, an interface constraint or a useful artifact
can motivate the next experiment. An unverified report remains a hypothesis, not a passing
evaluation receipt.

## Braid and Flame Chase

Braid controls **which exploration task should run next and which findings it should use**.
Flame Chase controls **how agents take turns within a task**. A future task executor could
use Flame Chase, a worker/reviewer loop or another bounded flow. This first implementation
uses the existing Git PR lane turn with one worker role per lane and fresh sessions.

It is packaged inside `flame_chasoid` to reuse the existing scheduler, workspaces, artifacts,
receipts and publisher without copying them. Flow directories are shipped independently;
an unrelated top-level directory cannot import this package's private modules. No change
to Humanize core is required.

In particular, configuring a DeepSeek writer and an Opus reviewer does **not** alternate
DeepSeek and Opus as writers. Each lane's two internal execution slots map to that lane's
same worker role. The optional reviewer only audits proposed joint experiments, in a
separate read-only role. Correctness and score still come from the evaluator.

## Execution

1. Reuse the initial three-lane plan and the normal report-sharing execution loop.
2. Periodically inspect a bounded batch of completed reports in a background proposal turn.
3. Propose either no joint experiment or one experiment with explicit report sources,
   a question and a mission. If configured, an independent reviewer accepts or rejects it.
4. Check the proposal and retain it in resumable controller state. Source references express
   provenance; they are not additional prerequisite tasks that block execution.
5. The next eligible idle lane claims the mission. Other lanes keep working. There is at
   most one active joint mission, and its work consumes the existing worker slots.
6. Give the owner the source packet and scope. It may redesign the affected components to
   produce a new candidate. Source report snapshots and artifact hashes are retained;
   changed source artifacts invalidate the mission before its next worker turn.
7. Finish after the bounded turns or a terminal result. Record the outcome and return the
   lane to exploration. Every candidate still needs its own exact-tree evaluator receipt.

Task proposals, reviewer decisions and outcomes are recorded independently of the best
candidate. A joint experiment that does not improve the score can still answer its question.

The first version takes the latest non-failed report from each lane as the proposal batch
(at most three reports). Full reports and artifacts remain in the existing archive, with
their locations supplied to the proposer and reviewer. Selecting arbitrary historical
reports, changing the worker count and nesting worker groups are outside this version.

## Roles

| Role | Responsibility |
| --- | --- |
| `orchestrator` | Initial plan and bounded joint-experiment proposals. Can use the same inexpensive model as the workers. |
| `worker_1`, `worker_2`, `worker_3` | Coding, profiling and candidate construction, including joint tasks. |
| `reviewer` | Optional proposal review. It is not a second writer or the performance evaluator. |
| `human` | HMZ-provided role, inherited from the existing workspace setup. |

All model choices are supplied at launch. A DeepSeek-first configuration binds the
orchestrator and all workers to DeepSeek and reserves Opus for `reviewer`.

## Run a development checkout

Run from the **task repository**, with a clean checkout and the same task/evaluator
contract as [`parallel_git_pr`](../_parallel_flame_chase_git_pr/README.md).
Point `-f` at this repository's `flame_chasoid` directory and the `braid` entry.

```sh
BRAID_FLOW=/absolute/path/to/flows/flame_chasoid:braid
BRAID_WORKER=dsh/dpskv41-flash-1017
BRAID_REVIEWER=claude/opus

hmz exec -f "$BRAID_FLOW" \
  -a orchestrator="$BRAID_WORKER" \
  -a worker_1="$BRAID_WORKER" \
  -a worker_2="$BRAID_WORKER" \
  -a worker_3="$BRAID_WORKER" \
  -a reviewer="$BRAID_REVIEWER" \
  -p budget.duration=1h \
  -p max_joint_missions=4 \
  -p max_joint_turns=2 \
  "$(cat TASK.md)"
```

The model names above are example local harness identifiers, not verified provider
availability. Use the identifiers configured in your own DeepSeek and Claude harnesses.
Omit the `reviewer` binding to run without a model reviewer. No paid model calls are needed
for the automated tests.

This package's tests use the HMZ revision pinned by the `hmz-flame-chasoid` dependency
group. They do not establish compatibility with every HMZ release or every live provider.

## Additional parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `max_joint_missions` | `4` | Bound on admitted joint experiments in a run. |
| `max_joint_turns` | `2` | Worker-turn budget for one joint experiment. A dispatched attempt consumes budget even if the run is interrupted. |
| `proposal_interval_turns` | `6` | Completed report-turn interval between proposal opportunities. |
| `max_proposal_calls` | `8` | Bound on proposal rounds. |
| `max_proposal_attempts` | `2` | Retry bound for one proposal round, including resume. |

The mission's deadline is checked between worker turns; it does not interrupt a model call
already in progress. The underlying Git PR parameters and HMZ run budget still apply.
Braid does not start an unbounded helper population. Proposal and review calls consume
the same enclosing run budget as coding work.

## Evaluation and scope

This implementation preserves the Git PR publisher's existing scalar `CYCLES` contract:
a non-negative integer emitted by the official evaluator, with smaller values preferred.
It does not yet add a throughput/maximize adapter, a multi-objective optimizer, a GPU
evaluation pool or a kernel-specific benchmark. Those belong to task adapters or separate
changes. Lean is not required.

The trusted evaluation path decides whether a new complete candidate can advance the
incumbent. A report, reviewer decision or passing result for another tree cannot substitute
for that candidate's evaluation. Source artifacts can be reused as evidence without
promoting their associated candidate.

Resume uses the HMZ controller checkpoint and the existing report/artifact store. Braid
keeps its queue, task ownership, source identities and bounded attempt counters together;
it does not introduce a second writable knowledge database. The flow remains a local
Git PR experiment, not a deployment controller.

## Validation

From the flows checkout:

```sh
uv sync --no-default-groups --group dev --group hmz-flame-chasoid
uv run --no-default-groups --group dev --group hmz-flame-chasoid pytest tests/flame_chasoid
uv run --no-default-groups --group dev --group hmz-flame-chasoid ruff check
uv run --no-default-groups --group dev --group hmz-flame-chasoid ruff format --check
```

The tests use fake agents and local Git repositories. They check orchestration and
evaluation/publication boundaries, not DeepSeek/Opus quality or GPU speedup.

For a high-throughput kernel study, compare against the existing PFC with its report
sharing enabled, using the same models, workload, evaluation protocol and resource
budgets. Record the source findings, the resulting joint candidate, its independent
measurements and all model/evaluator costs. A synthesis trace establishes that collaboration
occurred; a matched comparison is needed to establish a benefit.

## Related work and design context

- [Parallel Flame-Chase](https://humanfia.ai/flows/flame-chase): execution, reporting and measured publication reused here.
- [Recursive Lean Prover](https://github.com/humanfia/recursive-lean-prover-flow): dynamic dependency-ready work, isolated candidates and independently checked integration.
- [The Collaboration Layer](https://www.agentsand.app/blog/collaboration-layer): communication, coordination and collaboration as infrastructure concerns.
- [Parallel kernel agents](https://jinweiyao.me/blog/parallel-kernel-agents/): independent sampling, complementary exploration and joint redesign as different sources of search progress.

Braid is a proposed flow-level extension, not a claim that these systems lack dynamic
exploration or that the coordination policy has already improved kernel performance.
