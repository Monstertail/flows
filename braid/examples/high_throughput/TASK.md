# High-throughput kernel exploration: preparation template

This is a task specification to complete in the target kernel repository before a
GPU campaign. It is not an existing benchmark result or a runnable GPU setup.

## Freeze the evaluation contract

Fill in these fields with measured baseline data and actual benchmark commands:

- Repository and baseline commit:
- Hardware, device allocation and software versions:
- Model checkpoint, precision and parallelism:
- Request/shape distribution, batching policy and input/output lengths:
- Correctness checks and tolerances:
- Primary end-to-end throughput metric and aggregation:
- Latency/SLO constraints and memory limits:
- Evaluator argv, with one finite `SCORE: <value>` output on a valid candidate:
- Allowed source/evidence paths and protected evaluator paths:
- Warm-up, repetition and noise-check procedure:
- Exclusive GPU/resource lease and total evaluation budget:

Keep workload and score semantics constant throughout the comparison. A new faster
configuration that changes the workload or violates correctness/SLO is not a winning
candidate. Record individual-kernel timing as diagnostic evidence alongside the
end-to-end measurement. Do not infer an end-to-end speedup from local timings.

## Objective for Braid

Improve the fixed end-to-end throughput metric within the contract above. Begin with
complementary, falsifiable hypotheses based on the measured profile. Adapt locally;
propose a joint experiment when multiple discoveries expose a shared assumption or
interface that needs testing together. A new task can coexist with its parent.

Retain conditions, negative results and useful partial findings even when the whole
candidate loses. Synthesis must reference actual discoveries from different tasks and
must pass the same evaluator as other candidates. Reusing a source is not evidence
that its score transfers to the combined implementation.

## What workers should share

Use generic report fields from [SHARING.md](../../SHARING.md):

- `scope`: exact hardware/workload/shape-family/dtype fields from the contract.
- `tags`: components, layouts or hypotheses that another worker may search for.
- `findings`: observation, conditions, uncertainty and next falsifiable question.
- `evidence_refs`: retained trace/experiment files, with the candidate commit.
- `used_sources`: report IDs actually used to motivate this attempt.
- `contradicts` / `supersedes`: existing IDs plus the explanation in the findings.

Before repeating a failed route or assuming another worker's interface, use catalog
search with words, paths, scope or commit filters. Expand a relevant card with get/read
and inspect the exact source code when needed. Unknown scope is uncertainty; an
incompatible measurement may supply an idea for a new test, not a reusable score.

## Configuration starting point

Keep the main `worker` bound to your installed DeepSeek Flash model. A reviewer or
coordinator can use Opus if configured; no new model is required for sharing itself.
Use actual HMZ binding names from your installation.

Additional flow params:

```text
initial_workers=3
group_count=3
max_workers=3
max_workers_per_group=1
max_turns_per_group=8
policy_flow=:model_policy
policy_params={"mode":"global"}
report_context=12
context_max_bytes=24576
policy_context_bytes=65536
context_scope={"hardware":"MI355X","workload":"throughput"}
evaluation_parallelism=1
```

This starts three groups with one active worker each. The planner assigns three
initial hypotheses; follow-ups stay in the source group unless the controller
chooses another destination. Keep the group boundaries around hypotheses or coupled
decisions rather than permanently naming groups after model components. For example,
one group may test producer layout, another consumer tiling, and another the shared
schedule. A controller can import an exact report into another group so an existing
task can use it, or propose a joint experiment with those sources.

For a second run with the same task and budget, set `async_coordinator=true`.
Compare the time workers spend waiting for new assignments and the number of
outstanding decisions at the end. Set `peer_scope=off` for a no-messaging
control. With one worker per group, live group messaging has no concurrent
recipient. To test live messages within a group, allow two workers there.

To give each group more parallel capacity, increase `initial_workers`, `max_workers`
and `max_workers_per_group`; the same sharing and decision contract applies. Initial
tasks may outnumber concurrent workers and wait in the ready queue. The group turn
limit counts all attempts, including interruptions; model spending and evaluator
allowances remain separate budgets.

Change the scope values to the actual contract. `evaluation_parallelism=1` serializes
this run's evaluator processes; it does not reserve a GPU against other jobs. Use an
exclusive device allocation externally. HMZ GPU-pool integration remains separate work.

## Evidence required before a larger campaign

1. Run the frozen baseline and a correctness-preserving toy edit on the real device.
2. Confirm a worker can query a known older report and inspect its exact source commit.
3. Verify GPU isolation and timing noise before comparing candidate scores.
4. Hold model/reviewer allocation, local adaptation, executor and evaluation budgets
   fixed when comparing sharing policies. Keep the existing Round 2 architect/integration
   ability in the baseline; do not artificially prevent joint reasoning.
5. Compare a recorded recent-only baseline with continuity/unread delivery and with
   scoped retrieval. The old mode is available from the prior Git revision, not a hidden
   runtime switch in the new implementation. A controlled ablation driver remains work.
6. Measure whether findings become available and are used, separately from whether
   dynamic expansion/synthesis changes the final result. Report total model cost,
   evaluation/GPU time and best independently validated end-to-end score.

This preparation does not establish a 1.2x improvement or a throughput advantage over
PFC. Those claims require real-model/GPU experiments under the frozen contract.
