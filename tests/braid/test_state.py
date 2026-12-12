"""Model-free tests of elastic exploration, provenance and promotion semantics."""

from __future__ import annotations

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
    ProposalReview,
    Receipt,
    SearchState,
    Task,
    TurnReport,
    use_alternate,
)


def state(**kw) -> SearchState:
    limits = Limits(**kw)
    search = SearchState(run_id="test", contract="same", baseline="base", limits=limits)
    search.seed(
        InitialPlan(objectives=[f"axis {i}" for i in range(limits.initial_workers)])
    )
    return search


def discovery(
    task: Task,
    *proposals: Proposal,
    valid: bool = True,
    score: float = 1,
    status: str = "complete",
    review: ProposalReview | None = None,
) -> Discovery:
    commit = f"{task.id}-{task.turns}"
    return Discovery(
        id=f"{task.id}:{task.turns}",
        task_id=task.id,
        generation=task.turns,
        commit=commit,
        report=TurnReport(
            status=status, summary="observation", proposals=list(proposals)
        ),
        receipt=Receipt(commit=commit, valid=valid, score=score if valid else None),
        review=review,
    )


def fork(title: str) -> Proposal:
    return Proposal(objective=title, rationale="falsifiable follow-up")


def decision(
    *proposals: Proposal, review: ProposalReview | None = None, error: str | None = None
) -> DecisionRecord:
    return DecisionRecord(
        decision=Decision(proposals=list(proposals), reason="policy choice"),
        review=review,
        policy="test-policy",
        input_hash="snapshot-hash",
        error=error,
    )


def test_initial_count_and_optional_unbounded_growth() -> None:
    s = state(initial_workers=2, max_workers=None)
    a, b = s.reserve()
    s.complete(discovery(a, fork("different A"), fork("different B")))
    s.complete(discovery(b, fork("different C"), fork("different D")))
    assert len(s.reserve()) == 4
    assert len(s.tasks) == 6


def test_finite_cap_and_refill_without_barrier() -> None:
    s = state(initial_workers=2, max_workers=3)
    a, b = s.reserve()
    s.complete(discovery(a, fork("A1"), fork("A2")))
    new = s.reserve()
    assert len(new) == 2
    assert s.tasks[b.id].status == "running"
    assert not s.reserve()
    s.complete(discovery(new[0], fork("A3")))
    assert len(s.reserve()) == 1


def test_single_worker_can_expand_from_one_discovery() -> None:
    s = state(initial_workers=1, max_workers=None)
    (a,) = s.reserve()
    s.complete(discovery(a, fork("probe A"), fork("probe B"), status="continue"))
    assert len(s.reserve()) == 3


def test_join_can_use_losing_source_and_select_exact_base() -> None:
    s = state(initial_workers=2, max_workers=2)
    a, b = s.reserve()
    ra = discovery(a, valid=False)
    s.complete(ra)
    rb = discovery(
        b,
        Proposal(
            objective="joint rewrite",
            rationale="conflicting layouts",
            kind="synthesize",
            sources=[ra.id, f"{b.id}:1"],
            base_report=ra.id,
        ),
        score=2,
    )
    s.complete(rb)
    (joint,) = s.reserve()
    assert joint.kind == "synthesize"
    assert joint.base == ra.commit
    assert joint.sources == [ra.id, rb.id]
    assert s.best.commit == rb.commit


def test_review_is_optional_and_does_not_control_publication() -> None:
    s = state(initial_workers=2)
    a, b = s.reserve()
    ra = discovery(a, score=1)
    s.complete(ra)
    proposal = Proposal(
        objective="join",
        rationale="shared interface",
        kind="synthesize",
        sources=[ra.id, f"{b.id}:1"],
    )
    rb = discovery(
        b,
        proposal,
        score=2,
        review=ProposalReview(approved_indices=[], reason="not worth it"),
    )
    s.complete(rb)
    assert not s.ready
    assert s.best.commit == rb.commit


def test_source_validation_dedup_and_fanout() -> None:
    s = state(initial_workers=1, max_workers=None, max_new_tasks_per_turn=3)
    (a,) = s.reserve()
    s.complete(
        discovery(
            a,
            fork("same"),
            fork("same"),
            Proposal(
                objective="bad join",
                rationale="no source",
                kind="synthesize",
                sources=["missing", f"{a.id}:1"],
            ),
            fork("too many"),
        )
    )
    assert len(s.ready) == 1
    assert len(s.tasks) == 2


def test_resume_preserves_attempts_and_rejects_stale_results() -> None:
    s = state(initial_workers=1, max_turns_per_task=2)
    (first,) = s.reserve()
    resumed = SearchState.model_validate_json(s.model_dump_json())
    resumed.recover()
    (second,) = resumed.reserve()
    assert second.turns == 2
    with pytest.raises(ValueError, match="stale"):
        resumed.complete(discovery(first))
    resumed.recover()
    assert not resumed.ready
    assert resumed.tasks[first.id].status == "expired"


def test_exact_candidate_receipt_and_direction() -> None:
    s = state(initial_workers=1)
    s.direction = "minimize"
    s.consider(Receipt(commit="baseline", valid=True, score=100))
    (a,) = s.reserve()
    r = discovery(a, score=99)
    r.receipt = Receipt(commit="wrong", valid=True, score=1)
    with pytest.raises(ValueError, match="different commit"):
        s.complete(r)
    assert s.best.commit == "baseline"
    s.complete(discovery(a, score=99))
    assert s.best.score == 99


def test_configuration_and_rotation() -> None:
    assert Limits(initial_workers=4, max_workers=2).initial_workers == 4
    with pytest.raises(ValueError):
        Limits(initial_workers=2, group_count=3)
    assert not any(use_alternate("none", n) for n in range(1, 5))
    assert [use_alternate("alternate", n) for n in range(1, 5)] == [
        False,
        True,
        False,
        True,
    ]


@pytest.mark.parametrize("invalid_field", ["identity", "receipt"])
def test_publication_validation_precedes_state_changes(invalid_field: str) -> None:
    s = state(initial_workers=1)
    (a,) = s.reserve()
    result = discovery(a, score=3)
    if invalid_field == "identity":
        result.id = "wrong-report"
    else:
        result.receipt = Receipt(commit="wrong-commit", valid=True, score=3)
    before = s.model_dump_json()
    with pytest.raises(ValueError):
        s.publish(result)
    assert s.model_dump_json() == before


def test_published_turn_survives_policy_interruption_without_worker_retry() -> None:
    s = state(initial_workers=1, max_turns_per_task=2)
    (a,) = s.reserve()
    result = discovery(a, fork("pending proposal"), score=3)
    s.publish(result)
    assert s.reserve_decision(result.id, max_attempts=2)
    resumed = SearchState.model_validate_json(s.model_dump_json())
    resumed.recover()
    assert resumed.pending_decisions == [result.id]
    assert resumed.reports[result.id].receipt.score == 3
    assert resumed.tasks[a.id].status == "complete"
    assert resumed.tasks[a.id].turns == 1
    assert len(resumed.tasks) == 1
    assert not resumed.ready
    assert resumed.reserve_decision(result.id, max_attempts=2)
    assert not resumed.reserve_decision(result.id, max_attempts=2)
    assert resumed.decision_attempts[result.id] == 2


def test_failed_policy_does_not_erase_discovery_or_candidate() -> None:
    s = state(initial_workers=1)
    (a,) = s.reserve()
    result = discovery(a, fork("worker suggestion"), score=3)
    s.publish(result)
    assert s.apply_decision(result.id, decision(error="policy unavailable"))
    assert not s.pending_decisions
    assert s.best.commit == result.commit
    assert s.best.score == 3
    assert s.reports[result.id].report.proposals == result.report.proposals
    assert s.tasks[a.id].status == "complete"
    assert len(s.tasks) == 1
    assert s.decisions[result.id].error == "policy unavailable"


def test_review_applies_to_final_policy_batch_not_worker_proposals() -> None:
    s = state(initial_workers=2, max_new_tasks_per_turn=3)
    a, b = s.reserve()
    ra = discovery(a, valid=False)
    s.complete(ra)
    rb = discovery(
        b,
        fork("original worker proposal"),
        score=2,
        review=ProposalReview(approved_indices=[0], reason="legacy worker review"),
    )
    s.publish(rb)
    sources = [ra.id, rb.id]
    rejected = Proposal(
        objective="rejected joint",
        rationale="first combination",
        kind="synthesize",
        sources=sources,
    )
    approved = Proposal(
        objective="approved joint",
        rationale="second combination",
        kind="synthesize",
        sources=sources,
    )
    final = decision(
        rejected,
        approved,
        fork("local probe"),
        fork("past batch cap"),
        review=ProposalReview(approved_indices=[1], reason="second joint is useful"),
    )
    s.apply_decision(rb.id, final)
    assert {s.tasks[t].objective for t in s.ready} == {"approved joint", "local probe"}
    assert s.reports[rb.id].report.proposals == [fork("original worker proposal")]
    assert s.decisions[rb.id].decision == final.decision
    assert s.best.commit == rb.commit


def test_decision_effect_is_idempotent_after_resume() -> None:
    s = state(initial_workers=1)
    (a,) = s.reserve()
    result = discovery(a)
    s.publish(result)
    first = decision(fork("one experiment"))
    assert s.apply_decision(result.id, first)
    resumed = SearchState.model_validate_json(s.model_dump_json())
    before = resumed.model_dump_json()
    assert not resumed.apply_decision(result.id, decision(fork("should not exist")))
    assert not resumed.reserve_decision(result.id, max_attempts=2)
    assert resumed.model_dump_json() == before


def test_parent_continuation_and_later_decision_are_independent() -> None:
    s = state(initial_workers=1, max_workers=2)
    (first,) = s.reserve()
    result = discovery(first, status="continue")
    s.publish(result)
    (next_turn,) = s.reserve()
    assert next_turn.id == first.id
    assert next_turn.turns == 2
    s.apply_decision(result.id, decision(fork("follow-up from first turn")))
    (child,) = s.reserve()
    assert child.id != first.id
    assert child.base == result.commit
    assert child.sources == [result.id]
    assert s.tasks[first.id].status == "running"
    assert s.tasks[first.id].turns == 2


def test_custom_policy_still_obeys_provenance_and_fanout() -> None:
    s = state(initial_workers=1, max_workers=None, max_new_tasks_per_turn=2)
    (a,) = s.reserve()
    result = discovery(a)
    s.publish(result)
    invalid = Proposal(
        objective="unsupported joint",
        rationale="missing evidence",
        kind="synthesize",
        sources=[result.id, "not-published"],
    )
    s.apply_decision(result.id, decision(invalid, fork("allowed"), fork("over fanout")))
    assert [s.tasks[t].objective for t in s.ready] == ["allowed"]
    assert any(
        event.get("reason") == "unknown or duplicate source report"
        for event in s.events
    )


def test_published_and_decided_records_do_not_alias_callers() -> None:
    s = state(initial_workers=1)
    (a,) = s.reserve()
    result = discovery(a, fork("worker source"))
    s.publish(result)
    result.report.summary = "changed outside controller"
    final = decision(fork("kept proposal"))
    s.apply_decision(result.id, final)
    final.decision.proposals.clear()
    assert s.reports[result.id].report.summary == "observation"
    assert s.decisions[result.id].decision.proposals == [fork("kept proposal")]


def test_older_state_loads_without_decision_fields() -> None:
    s = state(initial_workers=1)
    (a,) = s.reserve()
    s.complete(discovery(a))
    old = s.model_dump(mode="json")
    for field in ("pending_decisions", "decisions", "decision_attempts"):
        old.pop(field)
    resumed = SearchState.model_validate(old)
    assert not resumed.pending_decisions
    assert not resumed.decisions
    assert not resumed.decision_attempts
    assert len(resumed.reports) == 1
