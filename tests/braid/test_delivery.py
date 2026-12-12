"""Delivery acknowledgement follows committed worker attempts, not shared activity."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_state import (
    Discovery,
    InitialPlan,
    Limits,
    Receipt,
    SearchState,
    Task,
    TurnReport,
)


def frontier(count: int = 3) -> tuple[SearchState, list[Task]]:
    search = SearchState(
        run_id="delivery-test",
        contract="same",
        baseline="baseline",
        limits=Limits(
            initial_workers=count,
            max_workers=count,
            max_turns_per_task=4,
        ),
    )
    search.seed(InitialPlan(objectives=[f"question {index}" for index in range(count)]))
    return search, search.reserve()


def result(task: Task, *, status: str = "complete") -> Discovery:
    return Discovery(
        id=f"{task.id}:{task.turns}",
        task_id=task.id,
        generation=task.turns,
        commit=f"candidate-{task.id}-{task.turns}",
        report=TurnReport(status=status, summary=f"finding from {task.id}"),
    )


def offer(
    search: SearchState, task: Task, reports: list[str], *, digest: str = "a" * 64
):
    search.offer_context(
        task_id=task.id,
        generation=task.turns,
        report_ids=reports,
        digest=digest,
        payload_bytes=1024,
    )


def test_publication_acknowledges_offered_snapshot_not_later_discoveries() -> None:
    search, (consumer, first, later) = frontier()
    initial = result(first)
    search.publish(initial)
    offer(search, consumer, [initial.id])

    # This report did not exist in the consumer's context when its turn started.
    arrived_during_turn = result(later)
    search.publish(arrived_during_turn)
    search.publish(result(consumer))

    assert search.delivered[consumer.id] == [initial.id]
    assert arrived_during_turn.id not in search.delivered[consumer.id]
    record = search.context_records[f"{consumer.id}:{consumer.turns}"]
    assert record.report_ids == [initial.id]
    assert record.acknowledged


def test_failed_attempt_does_not_consume_reports_and_retry_can_acknowledge() -> None:
    search, (consumer, first, second) = frontier()
    reports = [result(first), result(second)]
    for report in reports:
        search.publish(report)
    offered = [report.id for report in reports]
    offer(search, consumer, offered)

    search.fail(consumer.id, consumer.turns, "worker process interrupted")
    assert not search.context_records[f"{consumer.id}:1"].acknowledged
    assert search.delivered.get(consumer.id, []) == []

    (retry,) = search.reserve()
    assert retry.id == consumer.id
    assert retry.turns == 2
    offer(search, retry, offered)
    search.publish(result(retry))

    assert search.delivered[consumer.id] == offered
    assert not search.context_records[f"{consumer.id}:1"].acknowledged
    assert search.context_records[f"{consumer.id}:2"].acknowledged


def test_recovery_preserves_successful_delivery_but_not_inflight_acknowledgement() -> (
    None
):
    search, (consumer, first, second) = frontier()
    reports = [result(first), result(second)]
    for report in reports:
        search.publish(report)

    offer(search, consumer, [reports[0].id])
    search.publish(result(consumer, status="continue"))
    (inflight,) = search.reserve()
    offer(search, inflight, [reports[0].id, reports[1].id])

    resumed = SearchState.model_validate_json(search.model_dump_json())
    resumed.recover()
    assert resumed.delivered[consumer.id] == [reports[0].id]
    assert resumed.context_records[f"{consumer.id}:1"].acknowledged
    assert not resumed.context_records[f"{consumer.id}:2"].acknowledged

    (retry,) = resumed.reserve()
    assert retry.turns == 3  # The interrupted attempt is still charged.
    offer(resumed, retry, [reports[1].id])
    resumed.publish(result(retry))
    assert resumed.delivered[consumer.id] == [report.id for report in reports]
    assert not resumed.context_records[f"{consumer.id}:2"].acknowledged


def test_stale_and_duplicate_results_cannot_change_delivery_state() -> None:
    search, (consumer, first, second) = frontier()
    reports = [result(first), result(second)]
    for report in reports:
        search.publish(report)
    offer(search, consumer, [reports[0].id])
    search.fail(consumer.id, consumer.turns, "interrupted")
    (retry,) = search.reserve()
    offer(search, retry, [reports[1].id])

    before = search.model_dump_json()
    with pytest.raises(ValueError):
        search.publish(result(consumer))
    assert search.model_dump_json() == before

    completed = result(retry)
    search.publish(completed)
    assert search.delivered[consumer.id] == [reports[1].id]
    before = search.model_dump_json()
    with pytest.raises(ValueError):
        search.publish(completed)
    assert search.model_dump_json() == before


@pytest.mark.parametrize("invalid", ["identity", "receipt"])
def test_invalid_publication_does_not_acknowledge_context(invalid: str) -> None:
    search, (consumer, first, _) = frontier()
    report = result(first)
    search.publish(report)
    offer(search, consumer, [report.id])
    completed = result(consumer)
    if invalid == "identity":
        completed.id = "wrong-report"
    else:
        completed.receipt = Receipt(commit="different-candidate", valid=True, score=1)

    before = search.model_dump_json()
    with pytest.raises(ValueError):
        search.publish(completed)
    assert search.model_dump_json() == before


def test_context_offer_is_idempotent_and_cannot_be_replaced() -> None:
    search, (consumer, first, _) = frontier()
    report = result(first)
    search.publish(report)
    supplied_ids = [report.id]
    offer(search, consumer, supplied_ids)
    before = search.model_dump_json()
    offer(search, consumer, [report.id])
    assert search.model_dump_json() == before

    with pytest.raises(ValueError):
        offer(search, consumer, [report.id], digest="b" * 64)
    assert search.model_dump_json() == before

    # Caller-owned lists cannot rewrite the record after validation.
    supplied_ids.clear()
    assert search.context_records[f"{consumer.id}:1"].report_ids == [report.id]


@pytest.mark.parametrize("invalid", ["unknown", "duplicate", "stale_generation"])
def test_invalid_context_offers_leave_state_unchanged(invalid: str) -> None:
    search, (consumer, first, _) = frontier()
    report = result(first)
    search.publish(report)
    ids = [report.id]
    if invalid == "unknown":
        ids.append("task-unknown:1")
    elif invalid == "duplicate":
        ids.append(report.id)
    else:
        consumer = consumer.model_copy(update={"turns": consumer.turns + 1})

    before = search.model_dump_json()
    with pytest.raises(ValueError):
        offer(search, consumer, ids)
    assert search.model_dump_json() == before


def test_noncontiguous_budget_selection_never_acknowledges_omitted_reports() -> None:
    search, (consumer, first, omitted, last) = frontier(count=4)
    reports = [result(first), result(omitted), result(last)]
    for report in reports:
        search.publish(report)

    # A context selector selected two cards; an intervening report did not fit.
    selected = [reports[0].id, reports[2].id]
    offer(search, consumer, selected)
    search.publish(result(consumer, status="continue"))
    assert search.delivered[consumer.id] == selected
    assert reports[1].id not in search.delivered[consumer.id]

    (next_turn,) = search.reserve()
    offer(search, next_turn, [reports[1].id, reports[2].id])
    search.publish(result(next_turn))
    assert len(search.delivered[consumer.id]) == 3
    assert set(search.delivered[consumer.id]) == {report.id for report in reports}


def test_first_turn_can_record_empty_context_without_acknowledging_its_own_result() -> (
    None
):
    search, (consumer,) = frontier(count=1)
    offer(search, consumer, [])
    search.publish(result(consumer))
    assert search.context_records[f"{consumer.id}:1"].acknowledged
    assert search.delivered.get(consumer.id, []) == []
