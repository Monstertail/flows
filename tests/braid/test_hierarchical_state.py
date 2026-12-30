"""Admission, recovery and visibility of hierarchical Braid proposals."""

import pytest
from test_groups_state import SearchState, TurnReport, decide, proposal, result, search


def setup_reports():
    state = search(initial_workers=3, max_workers_per_group=2)
    a, foreign, b = state.reserve()
    state.publish(result(a, score=1), hierarchical=True)
    state.publish(result(foreign, score=10), hierarchical=True)
    return state, result(b, score=2)


def joint(name, *ids, **changes):
    return proposal(
        name,
        kind="synthesize",
        sources=[f"task-{i}:1" for i in ids],
        **changes,
    )


def test_mixed_split_survives_policy_interruption_with_one_shared_allowance():
    state, latest = setup_reports()
    state.imports["group-1"] = ["task-2:1"]
    local = joint("local", 1, 3)
    foreign = joint("foreign", 2, 3, base_report="task-2:1")
    latest.report.proposals = [foreign, local]
    state.publish(latest, hierarchical=True)
    assert state.pending_decisions == [latest.id]
    route = state.escalations[latest.id]
    assert route.global_indices == [0] and route.local_indices == [1]
    assert route.reasons == ["cross_group"]
    assert state.policy_slots(latest.id) == 1
    assert state.ready == ["task-4"]
    assert state.tasks["task-4"].local_synthesis
    # The imported winner is eligible only for the global decision.
    assert state.tasks["task-4"].base == latest.commit
    assert state.reserve_decision(latest.id, 2)
    damaged = state.model_dump()
    damaged["escalations"][latest.id]["local_indices"] = [0]
    with pytest.raises(ValueError, match="escalation indices"):
        SearchState.model_validate(damaged)
    restored = SearchState.model_validate_json(state.model_dump_json())
    restored.recover()
    assert restored.reserve_decision(latest.id, 2)
    with pytest.raises(ValueError, match="global policy"):
        decide(restored, latest, proposals=[foreign])
    assert decide(
        restored, latest, global_policy=True, proposals=[foreign, proposal("overflow")]
    )
    assert not decide(restored, latest, global_policy=True, proposals=[foreign])
    assert not restored.pending_decisions
    assert restored.ready == ["task-4", "task-5"]
    assert restored.tasks["task-5"].base == restored.reports["task-2:1"].commit
    assert not restored.tasks["task-5"].local_synthesis
    assert restored.reports[latest.id].report.proposals == [foreign, local]


def test_synthesis_conflict_uses_visible_links_and_only_routes_affected_work():
    state, latest = setup_reports()
    latest.report.contradicts = ["task-1:1", "task-2:1"]
    latest.report.proposals = [proposal("try a new tile"), joint("incompatible", 1, 3)]
    state.publish(latest, hierarchical=True)
    assert state.reports[latest.id].references["contradicts"] == ["task-1:1"]
    assert state.escalations[latest.id].reasons == ["major_conflict"]
    assert state.escalations[latest.id].global_indices == [1]
    assert state.tasks["task-4"].objective == "try a new tile"


def test_routine_disagreement_is_local_and_bad_sources_never_create_a_task():
    state, latest = setup_reports()
    latest.report.contradicts = ["task-1:1"]
    latest.report.proposals = [joint("unknown", 1, 99), joint("duplicate", 1, 1)]
    state.publish(latest, hierarchical=True)
    assert not state.escalations and not state.pending_decisions and not state.ready
    assert not state.decision_attempts
    assert sum(e["kind"] == "proposal_not_admitted" for e in state.events) == 2


def test_cross_group_assignment_and_explicit_report_only_escalation():
    state, latest = setup_reports()
    latest.report.proposals = [proposal("move work", group_id="group-2")]
    state.publish(latest, hierarchical=True)
    assert state.escalations[latest.id].reasons == ["cross_group"]
    state, latest = setup_reports()
    latest.report.tags = ["major_conflict"]
    state.publish(latest, hierarchical=True)
    assert state.escalations[latest.id].global_indices == []
    assert state.pending_decisions == [latest.id]


@pytest.mark.parametrize("fields", [{"global_note": "x" * 161}, {"digest_offset": -1}])
def test_digest_fields_are_bounded_and_omitted_on_legacy_reports(fields):
    report = TurnReport(status="complete", summary="done")
    assert not {"global_note", "digest_offset"} & report.model_dump().keys()
    with pytest.raises(ValueError):
        TurnReport(**report.model_dump(), **fields)
