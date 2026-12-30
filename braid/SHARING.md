# Shared discoveries: continuity, delivery and retrieval

Braid retains reports independently of their score and gives each attempt a bounded
view of useful evidence. The shared layer has one persistence authority: HMZ's
`FlowContext.state`. The global `search.json`, each group's `search-group-N.json`,
dashboard views, context packet files and the read-only query helper are derived artifacts.
No database service, embedding model or additional agent role
is required.

## What is reused

| Existing facility | Use in Braid |
| --- | --- |
| HMZ resumable state | Reports, exact delivery sets, task leases and decisions survive interruption. |
| HMZ shell/file environments | Expose a self-contained, read-only query helper to existing worker/executor bindings. |
| HMZ `FakeCli` and `FakeCommand` | Run task mail, request and claim commands on the controller loop using the worker’s current lease. |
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

## Group visibility and controller imports

A task belongs to one `group_id`; the controller stamps each discovery with its
`origin_group_id`. Workers see all reports published in their group plus exact report IDs
imported into that group. Their context packets and `CATALOG COMMAND` use the same group view.
The global policy receives the full catalog, group records, import sets and frontier.

| Reader | Catalog | Visible reports |
| --- | --- | --- |
| Worker or executor in `group-1` | `search-group-1.json` | Group-1 reports plus IDs imported into group-1. |
| Worker or executor in `group-2` | `search-group-2.json` | Group-2 reports plus IDs imported into group-2. |
| Global Python/model policy | `search.json` | All reports, groups and tasks in the run. |

`group_count=1` preserves the shared view used by existing runs. With multiple groups,
`policy_flow=None` keeps worker proposals within their originating group. Configure a Python
policy or `:model_policy` in `global` or `hybrid` mode for cross-group decisions.

To import a discovery, the policy returns `Decision.shares`. For example, after both reports
exist, one decision can import a report and use it in a new joint task:

```json
{
  "shares": [{"group_id": "group-1", "sources": ["task-2:1"]}],
  "proposals": [{
    "kind": "synthesize",
    "group_id": "group-1",
    "objective": "Test a common producer-consumer layout on the complete path.",
    "rationale": "One report finds a faster layout; the other identifies its conversion cost.",
    "sources": ["task-1:1", "task-2:1"]
  }],
  "reason": "Bring the two observations into one measured experiment."
}
```

Shares apply **before** proposal admission. The destination can then cite those imported
sources; it does not need a rewritten report or a copied conversation. An import adds the
named reports only: it does not expose the source group's other reports or future updates.
A decision with `shares` and no `proposals` lets existing tasks reuse the evidence directly.

Group visibility is applied before retrieval. `context_scope` then filters applicability
inside that visible set—for example, hardware or workload. A matching scope, explicit source
pin or high relevance score cannot reveal a report that has not been imported. Global policy
choices use the same IDs as worker reports, so provenance survives a cross-group handoff.

## Global dashboard on demand

With `coordinator_trigger=hierarchical` or `global_digest=true`, the same HMZ
checkpoint produces a worker digest alongside the coordinator index. The prompt
includes a path to `dashboard-global.json`. The controller keeps the contents out
of ordinary worker prompts. The view works even with `peer_scope=off`.

Append `dashboard --offset 0` to the worker's existing `CATALOG COMMAND`. Continue
with the returned `next_offset` until it is null. A page includes up to eight
whole groups within `context_max_bytes`. For a worker without file access, the
following fields in a normal turn request the first page on its next attempt.

```json
{
  "status": "continue",
  "summary": "Test a second tile size on the same input.",
  "global_note": "Packing group is testing 16-byte alignment on TP2.",
  "digest_offset": 0
}
```

`GLOBAL DIGEST` appears on the next turn of that task. Omit `digest_offset` to
stop reading. Requesting a page does not extend the task or its budget. Pages
reflect the latest published snapshot, so scores may change between reads.

- The digest contains the optimization direction, run best score, pending decision
  count and aggregate request counts when enabled. Each group lists its component,
  activity counts, local best valid report and score, latest report ID and count
  of contradiction links to known visible reports.
- A group can publish one short `global_note` of up to 160 characters with its
  latest report. A subsequent report without a note clears that group's note.
  Use it for a public lead such as a shared interface constraint. Never put
  private messages there. A worker note is an unverified claim.
- Task objectives, commits, automatic report excerpts, evaluator logs and private
  exchanges stay out of the digest. A read neither acknowledges a discovery nor
  changes `get`, `read` or search visibility. For a useful foreign lead, ask the
  group a question or request an explicit report import through the global policy.

## Mixed proposals

In hierarchical mode, suppose tasks 1 and 3 belong to the attention group and
task 2 belongs to the packing group. The attention worker can try a local
combination while asking for one cross-group decision in the same turn.

```json
{
  "status": "complete",
  "summary": "The new tile needs a matching reduction. The packing constraint is still open.",
  "proposals": [
    {
      "kind": "synthesize",
      "sources": ["task-1:1", "task-3:1"],
      "objective": "Measure the tile with the new local reduction.",
      "rationale": "Both changes affect the same attention loop."
    },
    {
      "kind": "synthesize",
      "sources": ["task-2:1", "task-3:1"],
      "objective": "Test the packed layout across the whole pipeline.",
      "rationale": "The layout may remove a conversion but needs a full workload sweep.",
      "escalation": "high_cost"
    }
  ]
}
```

With two slots and no conflict between the local sources, the controller handles
index 0 immediately. The policy receives index 1 as its sole trigger proposal.
`PolicyInput.escalation` records the reasons (`cross_group`, `high_cost`) and
the original zero-based indices. `limits.max_new_tasks_per_turn` in this snapshot
is the remaining allowance. A reviewer, if bound, indexes the policy's **final**
proposal list starting at zero. The cross-group test needs `task-2:1` imported
into the destination group before admission.

The original report and its split are checkpointed together. Inspect
`search.json` under `escalations[report_id]` and `decisions[report_id]`.
Only the global portion remains pending after the split. A retry cannot resubmit
the local proposal, increase the shared allowance or bypass the review. A failed
or declined policy leaves the local admission intact.

## Directed task messages

Use one message for a time-sensitive hint or question. Publish a report for evidence
that others may want to cite. A live sender may fail before it publishes, so a
message identifies a sending **attempt**, even if no corresponding report exists.

The built-in shell worker receives a temporary `PEER LEASE` for its attempt. Substitute
that value for `$LEASE` in these examples. Keep it out of shared reports. HMZ runs the
commands on the flow's event loop. No separate listener, database or chat log is needed.

```sh
braid-peer peers --lease "$LEASE" --offset 0
braid-peer send --lease "$LEASE" --client-id stride1 --to-task task-2 --text "Check the stride."
braid-peer inbox --lease "$LEASE"
braid-peer send --lease "$LEASE" --client-id answer1 --to-task task-1 --reply-to "$ID" --text "Checking."
```

- **Addressing.** A directory page lists up to 128 eligible tasks, their groups and
  status. Choose one other ready, running or paused task. `peer_scope=global` only
  widens the set of recipients. Report imports still require a global policy.
- **Retry.** Use a unique `--client-id` matching `[A-Za-z0-9_-]{1,64}` per send in the
  attempt. Repeating an identical send returns its original ID. Reusing a key for a
  different payload fails. Replies must point to a message received from the addressee.
- **Delivery.** A worker polls voluntarily or receives its inbox in the next attempt's
  prompt. Acknowledgement occurs when that attempt publishes and covers only IDs
  actually offered. Late messages stay pending while the task is open. A failed or
  interrupted receiver gets unacknowledged items again if it can retry. Terminal
  tasks expire unread mail. There is no guaranteed response or mid-turn push.
- **Fallback.** LiteLLM workers and custom executors receive the inbox and a directory
  page in the prompt. Every worker can return `messages` entries with `to_task`, `text`
  and optional `reply_to`. These are routed on publication, then removed from the
  discovery. A closed recipient or full inbox rejects the note without losing the report.
- **Budgets.** Each note has at most 512 characters. Live sends and report sends share
  the per-attempt cap. The inbox cap applies across senders. Both default to eight.
  These limits are separate from the shared discovery packet's byte budget.
- **Visibility.** Public views include delivery metadata. Mail bodies and exact offers
  remain in trusted HMZ state. Model sessions and tool logs may contain messages.
  Worktrees and commands share a host. Use trusted collaborators and keep secrets out
  of messages. An agent could repeat the text in its own output.

## Cross-group requests

Enable `group_requests=true` with `group_count>=2` and peer messaging enabled.
Keep `peer_scope=group` to open only the routes created by a claim. With
`peer_scope=global`, ordinary untagged messages can already cross groups.
Tagged messages always require an active claim and matching participants.

### Live worker walkthrough

Each shell-capable worker uses **its own** temporary lease from the current prompt.
Substitute the returned request ID for `$RID`. The example assumes an attention
task named `task-1` and a packing group named `group-2`.

1. The requester selects the group and posts once. Include the relevant version
   and test conditions so another task can tell whether the result applies.

   ```sh
   braid-peer groups --lease "$LEASE"
   braid-peer request --lease "$LEASE" --to-group group-2 --key wo_a.tp2.h3.v1 \
     --text 'Check a 16x16 packed wo_a layout for TP2 h3 on base aa5e558.'
   ```

2. A task in the packing group lists open work, takes responsibility, then
   reads the ticket to find its requesters. A racing task that loses the claim
   should continue its own work.

   ```sh
   braid-peer requests --lease "$LEASE"
   braid-peer claim --lease "$LEASE" --request-id "$RID"
   braid-peer requests --lease "$LEASE"
   braid-peer send --lease "$LEASE" --to-task task-1 --client-id align1 \
     --request-id "$RID" --text 'Can the reader use 16-byte aligned loads?'
   ```

3. The requester polls `braid-peer inbox` or reads its next `PEER INBOX`.
   Take `$OWNER` and `$MSG` from the incoming message's `from_task` and `id`.
   Replies must match the original message’s request ID.

   ```sh
   braid-peer send --lease "$LEASE" --to-task "$OWNER" --client-id answer1 \
     --reply-to "$MSG" --request-id "$RID" --text 'Yes, including the h3 tail.'
   ```

4. The owner returns a `TurnReport` with a `request_results` entry. For
   example, replace this illustrative ID with the ID from step 1.

   ```json
   {
     "status": "complete",
     "summary": "Tested the layout and reader together on h3.",
     "request_results": [{
       "request_id": "req-0123456789abcdef0123456789abcdef",
       "text": "The tail still needs a separate load. Keep the original layout."
     }]
   }
   ```

   Only publication closes the ticket. The answer can report a negative finding.
   Each requester can inspect `result` using `braid-peer requests --lease "$LEASE"`.
   The controller supplies `report_id`, `commit`, `valid` and `score` from that
   specific discovery. Without evaluation both measurement fields are null.
   Failed validation sets `valid=false` and leaves the score null. The text
   itself is a worker claim. Resolving a request never promotes a candidate.

### Report-only workers and custom executors

LiteLLM workers and compatible HMZ executors use the same state transitions
at publication. A turn receives `GROUP DIRECTORY`, `GROUP REQUESTS` and
`PEER INBOX`. All action fields are optional lists on `TurnReport`.

| Field | Elements | When to send |
| --- | --- | --- |
| `requests` | `{to_group, key, text}` | Ask another group. Up to four in a report. |
| `claim_requests` | One ticket ID | Return `status="continue"`. On the next turn verify `owner` equals your task ID before doing the shared edit. |
| `messages` | `{to_task, request_id, text, reply_to?}` | Exchange hints while the claim is active. The ordinary peer limits apply. |
| `release_requests` | One ticket ID | Hand unfinished work back to the group. |
| `request_results` | One `{request_id, text}` | Return the answer to every requester. Use this field for the final response. |

For example, the requester can publish the following turn without a shell.

```json
{
  "status": "continue",
  "summary": "Investigating the reader while packing is checked.",
  "requests": [{
    "to_group": "group-2",
    "key": "wo_a.tp2.h3.v1",
    "text": "Check a 16x16 packed wo_a layout for TP2 h3 on base aa5e558."
  }]
}
```

The controller resolves an existing claim first, then handles posts, releases,
new claims and peer notes in that order. A report cannot both acquire a new
claim and answer it. A live claim is already effective before the report.
A rejected action leaves the discovery intact and emits `request_rejected`.
Request fields and private messages are stripped before policy, review and publication.

### Ownership, recovery and limits

- **Identity.** Within a run the target group and versioned key identify a ticket.
  Use 1–64 letters from the ASCII alphabet, digits, dots, underscores, colons or
  hyphens. Request and answer text each allow 1–512 characters and must contain
  non-whitespace. An exact retry has no additional effect. A new sender posting
  the same text joins even after resolution. Different text under the same key
  is rejected. Use a new key when changing the experiment. There is no semantic
  matching or automatic code merge.
- **Claim.** The controller checks the task and turn lease in the same synchronous
  HMZ callback that assigns ownership. Only a member of the target group can claim.
  One task can own one open claim. A continuing task keeps its claim across model
  rotation. Use `braid-peer release --lease "$LEASE" --request-id "$RID"` to give it up.
  Failure, interruption, pause or terminal exit releases an unfinished claim.
  Closing that channel expires pending hints. A new owner receives no prior private
  conversation. Include the essential context in the request itself.
- **Delivery.** One result lives on the ticket in HMZ state. A requester can poll
  it or receive it on a later dispatch. Only publication of the receiving attempt
  acknowledges that prompt delivery. After a failed attempt the result is offered
  again. Live polling is read-only. Resolved history remains available via the CLI.
  No extra task is created, no finished task is restarted, and no GPU or model
  budget is reserved for waiting. A group with no remaining workers can leave a
  request unanswered.
- **Bounds.** At most four outstanding requests per sender and 32 unresolved tickets
  per target group. Each page has up to eight cards, with the current claim first,
  then outbound requests, unread results and open work. The owner sees requester IDs.
  `groups` lists up to 64 other group IDs and component labels. Both commands accept
  `--offset N`. Prompt cards have separate limits from the discovery context.
- **Visibility.** Group dashboards expose ticket metadata to participating groups.
  The operator can follow requesters, owners and reports in the HTML dashboard.
  The global catalog includes routing metadata and the global dashboard counts
  each state. Request keys, bodies, private hints and short answers stay out of
  these projections. An ID in a card does not grant access to another group's
  catalog. Report sharing still uses an explicit controller import.

## Context selection

1. Start from the group's visible reports and pin the task's previous report and explicit sources. Recency never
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
can query newly published local reports and newly imported reports after its initial packet.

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
including a Python interpreter, a helper copied into scratch, and its catalog path. Worker
commands point to the group view; global policy commands point to the complete run catalog.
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
so pagination of a report remains stable while new reports arrive. The global
catalog also contains the full task frontier. Group catalogs contain local tasks and their
visible reports, along with the group's import set and attempt count.
The helper uses already-granted shell/file capabilities; the inspected HMZ read-only
presets retain shell execution while restricting writes. If a particular harness cannot
execute the command, use its permitted file-reading tools on the supplied catalog path.

## Budgets and limits

| Setting | Scope |
| --- | --- |
| `report_context=12` | Maximum additional cards beyond required own/source pins. |
| `context_max_bytes=24576` | Exact UTF-8 byte cap of the worker shared packet; minimum 8192. |
| `policy_context_bytes=65536` | Conservative serialized JSON cap for the built-in model/reviewer evidence snapshot; minimum 8192. |
| `context_scope={}` | Exact optional applicability mapping inside the group's visible reports. |
| `group_count=1` | Group count; initial tasks are assigned round-robin. |
| `max_workers_per_group=None` | Optional concurrency cap for each group. |
| `max_turns_per_group=None` | Optional charged-attempt budget across each group's tasks. |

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
remain extensions.

## Validation and the next case study

Tests exercise chronological noise, old relevant evidence, own/source pinning,
noncontiguous acknowledgement, interruption/retry, concurrent publication, scope
conflicts, negative candidates, oversized Unicode payloads, full pagination, read-only
helper behavior, model-policy excerpts and failures that preserve unrelated work.
Group coverage includes local views, exact imports, cross-group source admission and
compatibility of the default single-group contract. Integration tests use real HMZ fake
flows, Git and a CPU evaluator.

Use the [high-throughput preparation template](examples/high_throughput/TASK.md) for
the next case study. Compare information selection while keeping the worker models,
executor, evaluator, workload and spend/evaluation budgets fixed. First measure source
availability, invalid scope use, repeated experiments and attributed follow-up work;
then measure independently validated end-to-end throughput under fixed correctness
and latency constraints. The effect of sharing and the effect of dynamic task creation
need separate comparisons.
