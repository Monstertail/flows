# Shared discoveries: continuity, delivery and retrieval

Braid retains reports independently of their score and gives each attempt a bounded
view of useful evidence. The shared layer has one persistence authority: HMZ's
`FlowContext.state`. `search.json`, context packet files and the read-only query helper
are derived artifacts. No database service, embedding model or additional agent role
is required.

## What is reused

| Existing facility | Use in Braid |
| --- | --- |
| HMZ resumable state | Reports, exact delivery sets, task leases and decisions survive interruption. |
| HMZ shell/file environments | Expose a self-contained, read-only query helper to existing worker/executor bindings. |
| HMZ worktrees and existing Git/evaluator adapter | Keep candidate code and independent measurement evidence separate from claims. |
| PFC unread/acknowledgement contract | Offer bounded batches; acknowledge only after the receiving attempt successfully publishes; retry without consuming omitted items. |
| Hub search-then-read interaction | Locate a discovery using a compact card, then expand its exact source record. |

PFC's private `ReportBus` depends on fixed lanes, `RunPaths`, its workspace/probe
protocol and append-only lane logs. Flows in this repository are shipped as independent
directories. Importing that class would also import its persistence/layout assumptions.
Braid therefore uses its existing state records and adapts the delivery semantics to
task-addressed stable IDs. This is protocol reuse, not a claim that the private class
has become a public HMZ SDK primitive. No PFC implementation is changed.

Sources: [PFC ReportBus](https://github.com/humanfia/flows/blob/012b4963011656d4e787530af20787fe0858fb64/flame_chasoid/_parallel_flame_chase/persistence/events.py),
[HMZ state](https://humanfia.ai/humanize/builder/resumable),
[the 3C blog](https://www.agentsand.app/blog/collaboration-layer), and
[Hub search/read](https://github.com/agentsand-app/hub/blob/14bc153476c725c7ba48bdfc692ae0b0d8f547ab/services/plugins/integrations/codex-agent-hub/plugins/agent-hub/skills/agent-hub/SKILL.md).

## Context selection

1. Pin the task's previous report and its explicit source reports. Recency never
   removes these identities. Their prose may be excerpted within the byte budget.
2. Prioritize new, controller-resolved contradiction/supersession notices concerning
   those sources or discoveries previously attributed by this task.
3. Mix lexically relevant historical findings with oldest unread reports. Selection
   rotates across source tasks within a batch. Even a one-card allowance advances
   unread evidence instead of repeatedly replaying an acknowledged historical match.
4. Keep exact report IDs, task IDs, candidate commits and available evaluator scores.
   Scope values and artifact references remain whole or are left out of a marked
   excerpt; get/read recovers full metadata. Clipping must never invent a different
   version or path.
5. Supply selection reasons, exact requested scope, bounded query terms and pending
   counts. Detailed reports remain available through search/get/read.

Lexical ranking uses normalized words/literal text, frequency capped per term, and
rarer-term weighting. It is deterministic and has no extra model call. It is not an
embedding retriever and does not resolve semantic equivalence or truth of findings.
Published order breaks relevance ties. Round-robin within a batch is not a general
cross-turn fairness guarantee under unlimited arrivals.

`context_scope` is an exact string mapping. A requested key can match, conflict or be
missing. Missing scope is reported as unknown and is allowed by automatic selection.
Ordinary optional cards with conflicting scope are excluded. Explicit source pins and
direct relationship notices remain visible across a conflict, with a warning reason.
That makes a disputed dependency inspectable without transferring its measurement to
another workload. Search's `--require-scope` requires all requested keys to match.

## Delivery and recovery

Before dispatch, the controller records `ContextRecord` under `task-id:generation`
and saves `context-task-id-generation.json` in run scratch space. The record has:

- The exact offered report IDs, not a high-water mark over global history.
- SHA-256 of the exact serialized packet and its byte count.
- An acknowledgement flag, initially false.

Only validated `SearchState.publish()` acknowledges these offered IDs. A failed or
interrupted attempt does not acknowledge them. A report published by another worker
during this turn is not retroactively included. Noncontiguous relevant selection cannot
consume intervening, omitted reports. Policy/review failure after publication does not
undo completed delivery or repeat paid worker work.

The same HMZ state write persists the discovery and acknowledgement. The readable
catalog is regenerated after a write and on resume; it is not a second authority.
Search/get/read operations do not acknowledge anything or mutate the catalog. A worker
can read discoveries published after its initial packet, but such reads are distinct
from prompt delivery and are not automatically recorded as verified adoption.

A permanent context preparation failure blocks that task with a diagnostic while
other active/queued work continues. A policy context failure records a failed decision
while keeping the completed discovery. Budgets still stop new admission and drain
already active pipelines as the main flow documents.

## Report metadata

The original `summary`, `findings`, `status` and `proposals` remain compatible. Workers
may additionally return these optional fields:

```json
{
  "status": "continue",
  "summary": "A layout change needs a matching consumer; this candidate is not yet better.",
  "findings": ["The follow-up should test producer and consumer together."],
  "scope": {"hardware": "MI355X", "workload": "throughput"},
  "tags": ["layout", "producer-consumer"],
  "evidence_refs": ["experiments/layout-observation.md"],
  "used_sources": ["task-1:1"],
  "contradicts": [],
  "supersedes": [],
  "proposals": []
}
```

This is a schema illustration, not a measured kernel result. Use report IDs that
actually exist. The controller derives `Discovery.references` from IDs present at
publication. Unknown/self/future references stay in the original worker report as
claims, are excluded from the resolved relationships, and produce diagnostic events.
They do not erase an otherwise completed candidate. A claimed supersession never
deletes the older report or automatically certifies the newer claim.

Scope, tags, findings and source usage are worker-reported. A valid receipt checks the
candidate under the evaluator contract; it does not establish every statement in a
report. `used_sources` is attribution, not proof of causality or proof that raw evidence
was inspected. Report the distinction between offered, acknowledged, attributed and
independently measured outcomes in experiments.

Evidence paths should name retained artifacts or files committed inside allowed paths.
Temporary worktree paths do not survive successful cleanup. A full report returns its
candidate commit so a reader can use Git to inspect those files at the exact revision.
The helper returns references as data and does not execute or follow them.

## Query the catalog

Each worker and policy receives the exact `CATALOG COMMAND` / `catalog_command` prefix,
including a Python interpreter, a helper copied into scratch, and the catalog path.
Append one of these commands to that prefix:

```text
search --query "packing layout" --scope hardware=MI355X --limit 6
search --query "layout" --scope hardware=MI355X --require-scope
search --task task-1 --commit EXACT_COMMIT
get task-1:1
read task-1:1 --offset 0 --length 4096
```

Search returns bounded cards with exact IDs and reasons. `get` returns the whole report
when it fits; otherwise it explicitly returns an excerpt with read instructions.
`read` pages the complete canonical JSON using Unicode **character** offsets and
returns `next_offset`. Follow that offset until it becomes null. Read sizes shrink to
fit the serialized-byte cap, including JSON escaping. Errors are structured JSON with
a nonzero exit status. The helper requires only the Python standard library.

Queries read the live, atomically replaced catalog. Reports themselves are immutable,
so pagination of a report remains stable while new reports arrive. The complete
catalog also contains task/frontier state for policies that need omitted task details.
The helper uses already-granted shell/file capabilities; the inspected HMZ read-only
presets retain shell execution while restricting writes. If a particular harness cannot
execute the command, use its permitted file-reading tools on the supplied catalog path.
Live DeepSeek/Opus authorization and remote interpreter placement have not been tested.

## Budgets and limits

| Setting | Scope |
| --- | --- |
| `report_context=12` | Maximum additional cards beyond required own/source pins. |
| `context_max_bytes=24576` | Exact UTF-8 byte cap of the worker shared packet; minimum 8192. |
| `policy_context_bytes=65536` | Conservative serialized JSON cap for the built-in model/reviewer evidence snapshot; minimum 8192. |
| `context_scope={}` | Exact optional applicability mapping; no kernel-specific fields required. |

These limits do not bound the entire model turn or its tools' later output. Root/task
instructions and the reviewer's complete final proposal batch remain separate. Python
and custom policy flows receive a full validated snapshot plus the bounded
`shared_context`; they control how much to place in their own model prompts.
Mandatory identity/scope metadata that cannot fit produces a clear failure rather
than silently dropping or modifying source identities.

Current retrieval scans a run-local JSON catalog and the controller retains exact
per-task delivery sets. This is suitable for validating the collaboration mechanism;
large-scale indexing, cross-run memory, remote stores, semantic search, automatic
truth resolution, live mid-turn push, read-access auditing and custom selector subflows
remain extensions. Evaluate these before claiming hundred-agent scaling.

## Validation and the next case study

Tests exercise chronological noise, old relevant evidence, own/source pinning,
noncontiguous acknowledgement, interruption/retry, concurrent publication, scope
conflicts, negative candidates, oversized Unicode payloads, full pagination, read-only
helper behavior, model-policy excerpts and failures that preserve unrelated work.
Integration tests use real HMZ fake flows, Git and a CPU evaluator. They do not establish
real-model search quality or GPU throughput.

Use the [high-throughput preparation template](examples/high_throughput/TASK.md) for
the next case study. Compare information selection while keeping the worker models,
executor, evaluator, workload and spend/evaluation budgets fixed. First measure source
availability, invalid scope use, repeated experiments and attributed follow-up work;
then measure independently validated end-to-end throughput under fixed correctness
and latency constraints. The effect of sharing and the effect of dynamic task creation
need separate comparisons.
