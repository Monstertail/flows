"""Groups bound scheduling and visibility without changing discovery provenance."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_state import (
    Decision,
    DecisionRecord,
    Discovery,
    InitialPlan,
    Limits,
    Proposal,
    Receipt,
    SearchState,
    Share,
    Task,
    TurnReport,
)


def search(**limits) -> SearchState:
    options = {
        "initial_workers": 2,
        "max_workers": 4,
        "group_count": 2,
        "max_workers_per_group": 1,
    }
    options.update(limits)
    state = SearchState(
        run_id="groups", contract="same", baseline="baseline", limits=Limits(**options)
    )
    state.seed(
        InitialPlan(
            objectives=[
                f"question {index}" for index in range(options["initial_workers"])
            ]
        )
    )
    return state


def result(
    task: Task,
    *,
    status: str = "complete",
    score: float | None = None,
    used_sources: list[str] | None = None,
) -> Discovery:
    commit = f"candidate-{task.id}-{task.turns}"
    return Discovery(
        id=f"{task.id}:{task.turns}",
        task_id=task.id,
        generation=task.turns,
        commit=commit,
        # Publication must derive the origin from its lease, not trust this default.
        report=TurnReport(
            status=status,
            summary=f"finding from {task.id}",
            used_sources=used_sources or [],
        ),
        receipt=Receipt(commit=commit, valid=True, score=score)
        if score is not None
        else None,
    )


def proposal(title: str, **fields) -> Proposal:
    return Proposal(objective=title, rationale="test a specific hypothesis", **fields)


def decide(
    state: SearchState, trigger: Discovery, *, global_policy: bool = False, **actions
) -> bool:
    return state.apply_decision(
        trigger.id,
        DecisionRecord(
            decision=Decision(reason="allocate the next attempt", **actions),
            policy="test-controller" if global_policy else "worker",
            input_hash="snapshot",
        ),
        global_policy=global_policy,
    )


def test_round_robin_groups_refill_independently_with_one_worker_each() -> None:
    state = search(initial_workers=4)
    assert [task.group_id for task in state.tasks.values()] == [
        "group-1",
        "group-2",
        "group-1",
        "group-2",
    ]
    a, b = state.reserve()
    assert [a.id, b.id] == ["task-1", "task-2"]
    assert state.ready == ["task-3", "task-4"]
    assert not state.reserve()

    # The earlier queued group-1 task cannot stall an available group-2 slot.
    state.publish(result(b))
    (d,) = state.reserve()
    assert d.id == "task-4"
    assert state.tasks[a.id].status == "running"
    state.publish(result(a))
    (c,) = state.reserve()
    assert c.id == "task-3"
    assert {group.turns for group in state.groups.values()} == {2}


def test_global_worker_cap_still_applies_across_groups() -> None:
    state = search(initial_workers=2, max_workers=2, max_workers_per_group=None)
    a, b = state.reserve()
    ra = result(a)
    state.publish(ra)
    decide(state, ra, proposals=[proposal("A1"), proposal("A2")])
    (child,) = state.reserve()
    assert child.group_id == "group-1"
    assert len(state.ready) == 1
    assert state.tasks[b.id].status == "running"
    assert not state.reserve()


def test_initial_plan_can_queue_more_tasks_than_global_worker_slots() -> None:
    state = search(initial_workers=4, max_workers=1)
    (first,) = state.reserve()
    assert first.id == "task-1"
    assert state.ready == ["task-2", "task-3", "task-4"]
    state.publish(result(first))
    (second,) = state.reserve()
    assert second.id == "task-2"


@pytest.mark.parametrize(
    "options",
    [
        {"group_count": 0},
        {"initial_workers": 1, "group_count": 2},
        {"max_workers_per_group": 0},
        {"max_turns_per_group": 0},
    ],
)
def test_invalid_group_limits_are_rejected(options: dict) -> None:
    with pytest.raises(ValueError):
        Limits(**options)


def test_empty_state_has_groups_before_seed() -> None:
    state = SearchState(
        run_id="empty", contract="same", baseline="baseline", limits=Limits()
    )
    assert list(state.groups) == ["group-1"]
    assert state.visible_report_ids("group-1") == []
    assert state.group_catalog("group-1")["reports"] == {}
    assert state.reserve() == []


def test_attempt_budget_survives_failures_interruptions_and_resume() -> None:
    state = search(initial_workers=4, max_turns_per_group=2)
    a, b = state.reserve()
    state.fail(a.id, a.turns, "compiler failed")
    state.publish(result(b))
    c, d = state.reserve()
    assert [c.id, d.id] == ["task-3", "task-4"]
    assert {group.turns for group in state.groups.values()} == {2}

    restored = SearchState.model_validate_json(state.model_dump_json())
    restored.recover()
    assert not restored.reserve()
    assert not restored.ready
    assert restored.tasks[a.id].status == "expired"
    assert restored.tasks[c.id].status == "expired"
    assert restored.tasks[d.id].status == "expired"
    assert {group.turns for group in restored.groups.values()} == {2}


def test_exhausted_group_does_not_consume_another_groups_budget() -> None:
    state = search(max_turns_per_group=2)
    a, b = state.reserve()
    ra = result(a)
    state.publish(ra)
    decide(state, ra, proposals=[proposal("A1"), proposal("A2")])
    (child,) = state.reserve()
    state.publish(result(child, status="continue"))
    assert state.tasks[child.id].status == "expired"
    assert state.groups["group-1"].turns == 2

    state.publish(result(b, status="continue"))
    (continuation,) = state.reserve()
    assert continuation.id == b.id
    assert continuation.turns == 2
    assert state.groups["group-2"].turns == 2
    assert not state.ready


def test_publication_origin_context_and_references_use_group_visibility() -> None:
    state = search(initial_workers=4, max_workers_per_group=None)
    a, b, c, _ = state.reserve()
    ra = result(a, score=1)
    ra.origin_group_id = "group-2"  # A worker cannot relabel its publication.
    rb = result(b, score=2)
    state.publish(ra)
    state.publish(rb)
    assert state.reports[ra.id].origin_group_id == "group-1"
    assert state.reports[rb.id].origin_group_id == "group-2"
    assert state.visible_report_ids("group-1") == [ra.id]
    assert state.visible_report_ids("group-2") == [rb.id]

    before = state.model_dump_json()
    with pytest.raises(ValueError, match="invisible"):
        state.offer_context(c.id, c.turns, [rb.id], "digest", 100)
    assert state.model_dump_json() == before
    state.offer_context(c.id, c.turns, [ra.id], "digest", 100)
    rc = result(c, used_sources=[ra.id, rb.id])
    state.publish(rc)
    assert state.reports[rc.id].references["used_sources"] == [ra.id]
    assert state.delivered[c.id] == [ra.id]

    catalog = state.group_catalog("group-1")
    assert set(catalog["tasks"]) == {a.id, c.id}
    assert set(catalog["reports"]) == {ra.id, rc.id}
    assert catalog["best"]["commit"] == ra.commit
    assert "decisions" not in catalog and "events" not in catalog
    catalog["reports"][ra.id]["report"]["summary"] = "changed copy"
    catalog["tasks"][a.id]["objective"] = "changed copy"
    assert state.reports[ra.id].report.summary != "changed copy"
    assert state.tasks[a.id].objective != "changed copy"


def test_worker_cannot_import_or_dispatch_to_other_groups() -> None:
    state = search(max_new_tasks_per_turn=3)
    a, b = state.reserve()
    ra, rb = result(a), result(b)
    state.publish(ra)
    state.publish(rb)
    decide(
        state,
        ra,
        shares=[Share(group_id="group-1", sources=[rb.id])],
        proposals=[
            proposal("invisible source", sources=[rb.id], base_report=rb.id),
            proposal("other group", group_id="group-2", sources=[rb.id]),
            proposal("local experiment"),
        ],
    )
    assert not state.imports["group-1"]
    assert state.visible_report_ids("group-1") == [ra.id]
    assert [state.tasks[ident].objective for ident in state.ready] == [
        "local experiment"
    ]
    assert state.tasks[state.ready[0]].group_id == "group-1"
    assert any(event["kind"] == "share_not_applied" for event in state.events)


def test_controller_must_import_before_cross_group_admission() -> None:
    state = search()
    a, b = state.reserve()
    ra, rb = result(a), result(b)
    state.publish(ra)
    state.publish(rb)
    joint = proposal(
        "joint experiment",
        group_id="group-2",
        kind="synthesize",
        sources=[ra.id, rb.id],
        base_report=ra.id,
    )
    decide(state, ra, global_policy=True, proposals=[joint])
    assert not state.ready

    # A controller can import evidence and use it in the same decision.
    decide(
        state,
        rb,
        global_policy=True,
        shares=[Share(group_id="group-2", sources=[ra.id])],
        proposals=[joint],
    )
    (task,) = state.reserve()
    assert task.group_id == "group-2"
    assert task.base == ra.commit
    assert task.sources == [ra.id, rb.id]
    assert state.reports[ra.id].origin_group_id == "group-1"
    assert state.imports["group-2"] == [ra.id]
    state.publish(result(task))
    assert state.reports[f"{task.id}:1"].origin_group_id == "group-2"


def test_imports_are_exact_not_transitive_or_group_wide() -> None:
    state = search(initial_workers=4, max_workers_per_group=None)
    a, b, c, _ = state.reserve()
    ra = result(a)
    state.publish(ra)
    rc = result(c, used_sources=[ra.id])
    state.publish(rc)
    rb = result(b)
    state.publish(rb)
    decide(
        state,
        rb,
        global_policy=True,
        shares=[Share(group_id="group-2", sources=[rc.id])],
    )
    assert state.visible_report_ids("group-2") == [rc.id, rb.id]
    assert ra.id not in state.group_catalog("group-2")["reports"]
    assert state.reports[rc.id].references["used_sources"] == [ra.id]
    assert state.visible_report_ids("group-1") == [ra.id, rc.id]


@pytest.mark.parametrize("invalid", ["unknown", "duplicate", "unknown_group"])
def test_invalid_share_never_partially_imports(invalid: str) -> None:
    state = search()
    a, b = state.reserve()
    ra, rb = result(a), result(b)
    state.publish(ra)
    state.publish(rb)
    share = Share(group_id="group-1", sources=[rb.id])
    if invalid == "unknown":
        share.sources.append("not-published")
    elif invalid == "duplicate":
        share.sources.append(rb.id)
    else:
        share.group_id = "group-unknown"
    decide(state, ra, global_policy=True, shares=[share])
    assert state.imports == {"group-1": [], "group-2": []}
    assert state.visible_report_ids("group-1") == [ra.id]


def test_cross_group_default_base_cannot_bypass_report_visibility() -> None:
    state = search()
    a, b = state.reserve()
    ra, rb = result(a), result(b)
    state.publish(ra)
    state.publish(rb)
    decide(
        state,
        ra,
        global_policy=True,
        proposals=[
            proposal("hidden default base", group_id="group-2", sources=[rb.id]),
            proposal(
                "visible explicit base",
                group_id="group-2",
                sources=[rb.id],
                base_report=rb.id,
            ),
        ],
    )
    (task,) = state.reserve()
    assert task.objective == "visible explicit base"
    assert task.base == rb.commit


def test_synthesis_cannot_implicitly_checkout_an_invisible_global_best() -> None:
    state = search(initial_workers=4, max_workers_per_group=None)
    a, b, _, d = state.reserve()
    ra, rb, rd = result(a, score=10), result(b, score=2), result(d, score=3)
    for report in (ra, rb, rd):
        state.publish(report)
    decide(
        state,
        rd,
        proposals=[proposal("local joint", kind="synthesize", sources=[rb.id, rd.id])],
    )
    assert state.best.commit == ra.commit
    assert state.tasks[state.ready[0]].base == rd.commit
    assert state.group_catalog("group-2")["best"]["commit"] == rd.commit
    decide(
        state,
        rb,
        global_policy=True,
        shares=[Share(group_id="group-2", sources=[ra.id])],
    )
    assert state.group_catalog("group-2")["best"]["commit"] == ra.commit


@pytest.mark.parametrize(
    ("direction", "baseline", "local", "remote", "expected_local"),
    [
        ("maximize", 1, 2, 3, 2),
        ("maximize", 4, 2, 5, 4),
        ("minimize", 3, 2, 1, 2),
        ("minimize", 1, 2, 0, 1),
    ],
)
def test_group_incumbent_changes_only_after_relevant_evidence_is_visible(
    direction: str,
    baseline: float,
    local: float,
    remote: float,
    expected_local: float,
) -> None:
    state = search()
    state.direction = direction
    state.consider(Receipt(commit=state.baseline, valid=True, score=baseline))
    a, b = state.reserve()
    ra, rb = result(a, score=local), result(b, score=remote)
    state.publish(ra)
    assert state.group_catalog(a.group_id)["best"]["score"] == expected_local
    state.publish(rb)
    assert state.best.score == remote
    assert state.group_catalog(a.group_id)["best"]["score"] == expected_local

    restored = SearchState.model_validate_json(state.model_dump_json())
    assert restored.baseline_receipt.score == baseline
    assert restored.group_catalog(a.group_id)["best"]["score"] == expected_local
    decide(
        restored,
        rb,
        global_policy=True,
        shares=[Share(group_id=a.group_id, sources=[rb.id])],
    )
    assert restored.group_catalog(a.group_id)["best"]["score"] == remote


def test_exact_dedup_is_scoped_to_target_group() -> None:
    state = search(max_new_tasks_per_turn=3)
    a, _ = state.reserve()
    ra = result(a)
    state.publish(ra)
    first = proposal("same experiment", sources=[ra.id], base_report=ra.id)
    second = first.model_copy(update={"group_id": "group-2"})
    decide(
        state,
        ra,
        global_policy=True,
        shares=[Share(group_id="group-2", sources=[ra.id])],
        proposals=[first, second, first],
    )
    children = [state.tasks[ident] for ident in state.ready]
    assert len(children) == 2
    assert {task.group_id for task in children} == {"group-1", "group-2"}
    assert len({task.key for task in children}) == 2


@pytest.mark.parametrize(
    ("limits", "expected"),
    [
        ({"max_new_tasks_per_turn": 1}, 1),
        ({"max_total_tasks": 3}, 1),
        ({"max_queued_tasks": 2, "max_new_tasks_per_turn": 3}, 2),
    ],
)
def test_global_admission_limits_still_span_groups(limits: dict, expected: int) -> None:
    state = search(**limits)
    a, b = state.reserve()
    ra = result(a)
    state.publish(ra)
    state.publish(result(b))
    decide(
        state,
        ra,
        global_policy=True,
        shares=[Share(group_id="group-2", sources=[ra.id])],
        proposals=[
            proposal("one", group_id="group-1"),
            proposal("two", group_id="group-2"),
            proposal("three", group_id="group-1"),
        ],
    )
    assert len(state.ready) == expected
    assert len(state.tasks) == expected + 2


def test_pause_running_preserves_lease_and_resume_continues_its_checkpoint() -> None:
    state = search()
    a, b = state.reserve()
    ra = result(a, status="continue")
    state.publish(ra)
    decide(state, ra, global_policy=True, pause=[b.id])
    assert state.tasks[b.id].status == "running"
    assert state.tasks[b.id].pause_requested
    rb = result(b, status="continue")
    state.publish(rb)
    assert state.tasks[b.id].status == "paused"
    assert state.tasks[b.id].checkpoint == rb.commit
    (next_a,) = state.reserve()
    assert next_a.id == a.id

    ra2 = result(next_a)
    state.publish(ra2)
    decide(state, ra2, global_policy=True, resume=[b.id])
    (next_b,) = state.reserve()
    assert next_b.id == b.id
    assert next_b.turns == 2
    assert next_b.checkpoint == rb.commit
    assert not next_b.pause_requested


def test_recovery_preserves_requested_pause_without_refunding_attempt() -> None:
    state = search()
    a, b = state.reserve()
    ra = result(a)
    state.publish(ra)
    decide(state, ra, global_policy=True, pause=[b.id])
    restored = SearchState.model_validate_json(state.model_dump_json())
    restored.recover()
    assert restored.tasks[b.id].status == "paused"
    assert restored.tasks[b.id].turns == 1
    assert restored.groups[b.group_id].turns == 1
    assert not restored.reserve()
    with pytest.raises(ValueError, match="stale"):
        restored.publish(result(b))


def test_resume_cannot_bypass_a_group_budget_consumed_while_paused() -> None:
    state = search(initial_workers=4, max_turns_per_group=2)
    a, _ = state.reserve()
    ra = result(a, status="continue")
    state.publish(ra)
    decide(state, ra, pause=[a.id])
    assert state.tasks[a.id].status == "paused"
    (c,) = state.reserve()
    rc = result(c)
    state.publish(rc)
    decide(state, rc, global_policy=True, resume=[a.id])
    assert state.tasks[a.id].status == "expired"
    assert a.id not in state.ready
    assert state.groups[a.group_id].turns == 2


def test_worker_controls_cannot_pause_or_reorder_peer_work_in_same_group() -> None:
    state = search(group_count=1, max_workers_per_group=None)
    a, b = state.reserve()
    ra, rb = result(a, status="continue"), result(b, status="continue")
    state.publish(ra)
    state.publish(rb)
    decide(state, ra, pause=[b.id, a.id], resume=[b.id], prioritize=[b.id])
    assert state.tasks[a.id].status == "paused"
    assert state.tasks[b.id].status == "ready"
    assert state.ready == [b.id]
    rejected = [
        event for event in state.events if event["kind"] == "control_not_applied"
    ]
    assert {event["action"] for event in rejected} == {"pause", "resume", "prioritize"}


def test_explicit_priority_preserves_relative_order_of_the_remaining_queue() -> None:
    state = search(initial_workers=4)
    a, b = state.reserve()
    ra = result(a, status="continue")
    state.publish(ra)
    assert state.ready == ["task-3", "task-4", a.id]
    decide(state, ra, global_policy=True, prioritize=[a.id, "task-4", a.id])
    assert state.ready == [a.id, "task-4", "task-3"]
    (next_a,) = state.reserve()
    assert next_a.id == a.id
    state.publish(result(b))
    (d,) = state.reserve()
    assert d.id == "task-4"
    assert state.ready == ["task-3"]


def test_paused_tasks_still_count_against_the_queue_limit() -> None:
    state = search(max_queued_tasks=2, max_new_tasks_per_turn=3)
    a, b = state.reserve()
    ra = result(a, status="continue")
    state.publish(ra)
    state.publish(result(b))
    decide(
        state,
        ra,
        pause=[a.id],
        proposals=[proposal("one"), proposal("two"), proposal("three")],
    )
    assert state.tasks[a.id].status == "paused"
    assert len(state.ready) == 1
    assert len(state.tasks) == 3


def test_group_decision_is_idempotent_across_resume() -> None:
    state = search()
    a, b = state.reserve()
    ra, rb = result(a, status="continue"), result(b)
    state.publish(ra)
    state.publish(rb)
    actions = {
        "shares": [Share(group_id="group-1", sources=[rb.id])],
        "pause": [a.id],
        "proposals": [
            proposal("imported follow-up", sources=[rb.id], base_report=rb.id)
        ],
    }
    assert decide(state, ra, global_policy=True, **actions)
    restored = SearchState.model_validate_json(state.model_dump_json())
    before = restored.model_dump_json()
    assert not decide(restored, ra, global_policy=True, **actions)
    assert restored.model_dump_json() == before
    assert restored.imports["group-1"] == [rb.id]


def test_old_state_migrates_group_fields_attempt_counts_and_dedup_keys() -> None:
    state = search(group_count=1, max_workers_per_group=None)
    a, b = state.reserve()
    ra, rb = result(a), result(b)
    state.publish(ra)
    decide(state, ra, proposals=[proposal("existing child")])
    state.publish(rb)
    old = state.model_dump(mode="json")
    old.pop("groups")
    old.pop("imports")
    old.pop("baseline_receipt")
    for field in ("group_count", "max_workers_per_group", "max_turns_per_group"):
        old["limits"].pop(field)
    for task in old["tasks"].values():
        task.pop("group_id")
        task.pop("pause_requested")
        task["key"] = hashlib.sha256(
            json.dumps(
                [task["kind"], task["base"], sorted(task["sources"]), task["objective"]]
            ).encode()
        ).hexdigest()
    for report in old["reports"].values():
        report.pop("origin_group_id")

    restored = SearchState.model_validate(old)
    assert set(restored.groups) == {"group-1"}
    assert restored.groups["group-1"].turns == 2
    assert set(restored.visible_report_ids("group-1")) == {ra.id, rb.id}
    decide(
        restored,
        rb,
        proposals=[proposal("existing child", sources=[ra.id], base_report=ra.id)],
    )
    assert len(restored.tasks) == 3
    assert len(restored.ready) == 1


@pytest.mark.parametrize("invalid", ["task", "origin", "group", "import"])
def test_restored_state_rejects_invalid_group_ownership(invalid: str) -> None:
    state = search()
    a, _ = state.reserve()
    ra = result(a)
    state.publish(ra)
    data = state.model_dump(mode="json")
    if invalid == "task":
        data["tasks"][a.id]["group_id"] = "group-unknown"
    elif invalid == "origin":
        data["reports"][ra.id]["origin_group_id"] = "group-2"
    elif invalid == "group":
        data["groups"]["group-3"] = {"id": "group-3", "turns": 0}
    else:
        data["imports"]["group-2"] = ["missing"]
    with pytest.raises(ValueError):
        SearchState.model_validate(data)
