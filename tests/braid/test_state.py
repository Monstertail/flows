"""Model-free tests of elastic exploration, provenance and promotion semantics."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_state import (  # noqa: E402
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
    search.seed(InitialPlan(objectives=[f"axis {i}" for i in range(limits.initial_workers)]))
    return search


def discovery(task: Task, *proposals: Proposal, valid: bool = True,
              score: float = 1, status: str = "complete",
              review: ProposalReview | None = None) -> Discovery:
    commit = f"{task.id}-{task.turns}"
    return Discovery(id=f"{task.id}:{task.turns}", task_id=task.id,
                     generation=task.turns, commit=commit,
                     report=TurnReport(status=status, summary="observation", proposals=list(proposals)),
                     receipt=Receipt(commit=commit, valid=valid, score=score if valid else None),
                     review=review)


def fork(title: str) -> Proposal:
    return Proposal(objective=title, rationale="falsifiable follow-up")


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
    a, = s.reserve()
    s.complete(discovery(a, fork("probe A"), fork("probe B"), status="continue"))
    assert len(s.reserve()) == 3


def test_join_can_use_losing_source_and_select_exact_base() -> None:
    s = state(initial_workers=2, max_workers=2)
    a, b = s.reserve()
    ra = discovery(a, valid=False)
    s.complete(ra)
    rb = discovery(b, Proposal(objective="joint rewrite", rationale="conflicting layouts",
                               kind="synthesize", sources=[ra.id, f"{b.id}:1"],
                               base_report=ra.id), score=2)
    s.complete(rb)
    joint, = s.reserve()
    assert joint.kind == "synthesize"
    assert joint.base == ra.commit
    assert joint.sources == [ra.id, rb.id]
    assert s.best.commit == rb.commit


def test_review_is_optional_and_does_not_control_publication() -> None:
    s = state(initial_workers=2)
    a, b = s.reserve()
    ra = discovery(a, score=1)
    s.complete(ra)
    proposal = Proposal(objective="join", rationale="shared interface", kind="synthesize",
                        sources=[ra.id, f"{b.id}:1"])
    rb = discovery(b, proposal, score=2, review=ProposalReview(approved_indices=[], reason="not worth it"))
    s.complete(rb)
    assert not s.ready
    assert s.best.commit == rb.commit


def test_source_validation_dedup_and_fanout() -> None:
    s = state(initial_workers=1, max_workers=None, max_new_tasks_per_turn=3)
    a, = s.reserve()
    s.complete(discovery(a, fork("same"), fork("same"),
                         Proposal(objective="bad join", rationale="no source", kind="synthesize",
                                  sources=["missing", f"{a.id}:1"]), fork("too many")))
    assert len(s.ready) == 1
    assert len(s.tasks) == 2


def test_resume_preserves_attempts_and_rejects_stale_results() -> None:
    s = state(initial_workers=1, max_turns_per_task=2)
    first, = s.reserve()
    resumed = SearchState.model_validate_json(s.model_dump_json())
    resumed.recover()
    second, = resumed.reserve()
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
    a, = s.reserve()
    r = discovery(a, score=99)
    r.receipt = Receipt(commit="wrong", valid=True, score=1)
    with pytest.raises(ValueError, match="different commit"):
        s.complete(r)
    assert s.best.commit == "baseline"
    s.complete(discovery(a, score=99))
    assert s.best.score == 99


def test_configuration_and_rotation() -> None:
    with pytest.raises(ValueError):
        Limits(initial_workers=4, max_workers=2)
    assert not any(use_alternate("none", n) for n in range(1, 5))
    assert [use_alternate("alternate", n) for n in range(1, 5)] == [False, True, False, True]
