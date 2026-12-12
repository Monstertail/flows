"""Braid's multi-source work must remain bounded, attributable and recoverable."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

ROOT = Path(__file__).parents[2]
FLOW = ROOT / "flame_chasoid"
sys.path[:0] = [str(FLOW)]

import pytest
from _braid.models import BraidState, JointProposal, ProposalBatch, ProposalReview
from _braid.runtime import BraidRuntime
from _parallel_flame_chase_git_pr.models import (
    ArtifactRef,
    Deliverable,
    LaneReport,
    MissionSpec,
)
from _parallel_flame_chase_git_pr.repository import GitRunPaths
from _parallel_flame_chase_git_pr.runtime import Lane
from _parallel_flame_chase_git_pr.storage import CoordinationStore
from hmz.flows import Access, load
from hmz.runtime.flowing.environments import local_env
from hmz.runtime.flowing.fakes import FakeAgentDriver, FakeSession, run_fake

from tests.flame_chasoid.test_parallel_flame_chase_git_pr import (
    EVALUATOR,
    PLAN,
    make_source,
    run_root,
    shell,
    state_of,
)


def mission() -> MissionSpec:
    return MissionSpec(
        title="Test a common representation",
        objective="Determine whether a shared representation removes conversion cost.",
        success_criteria=["Evaluate one complete candidate and report the outcome."],
        kind="integration",
        approach_class="shared-representation",
        information_question="Can the two implementations share one representation?",
    )


def sources() -> list[dict[str, Any]]:
    # Neither source is a winner, and neither carries a claimed numeric score.
    # They are evidence inputs to an experiment, not blocking accepted children.
    return [
        {
            "report_id": "report-a",
            "lane": "lane-1",
            "status": "no_result",
            "summary": "The consumer needs a different input layout.",
            "evidence": ["Conversion remained on the critical path."],
            "artifacts": [],
        },
        {
            "report_id": "report-b",
            "lane": "lane-2",
            "status": "progress",
            "summary": "The producer can emit the consumer's layout.",
            "evidence": ["A standalone layout probe passed its checks."],
            "artifacts": [],
        },
    ]


def proposal(**changes: Any) -> JointProposal:
    values = {
        "should_synthesize": True,
        "rationale": "The findings identify a shared interface decision.",
        "source_report_ids": ["report-a", "report-b"],
        "mission": mission(),
        "max_turns": 2,
    }
    values.update(changes)
    return JointProposal.model_validate(values)


def batch() -> ProposalBatch:
    return ProposalBatch(id="batch-1", base_ref="baseline-commit", sources=sources())


def controller_state() -> BraidState:
    return BraidState(run_id="run-1", objective_fingerprint="objective-1")


def joint_inputs(prompt: str) -> dict[str, Any] | None:
    brief = json.loads(
        prompt.split("Current mission or base lane brief:\n", 1)[1].split(
            "\n\nLane-local runtime status", 1
        )[0]
    )
    objective = brief["mission"]["objective"]
    if "JOINT_INPUTS_JSON\n" not in objective:
        return None
    return json.loads(
        objective.split("JOINT_INPUTS_JSON\n", 1)[1].split("\nEND_JOINT_INPUTS", 1)[0]
    )


def plan_or_propose(prompt: str, *, output_schema: Any, session: FakeSession) -> Any:
    # HMZ may reload a flow package between runs; use its requested schema rather
    # than the Python identity of a model imported during pytest collection.
    if output_schema.__name__ == "InitialPlan":
        return output_schema.model_validate(PLAN.model_dump())
    assert output_schema.__name__ == "JointProposal"
    packet = json.loads(
        prompt.split("INPUT_REPORTS_JSON\n", 1)[1].split("\nEND_INPUT_REPORTS", 1)[0]
    )
    return proposal(
        source_report_ids=[item["report_id"] for item in packet["sources"][:2]]
    )


async def run_braid_until(
    source: Path,
    chosen: dict[str, FakeAgentDriver],
    until: Callable[[Path], bool],
    *,
    journal: Path,
    resume: bool = False,
    max_joint_turns: int = 2,
) -> Path:
    workspace = local_env(source)
    running = asyncio.create_task(
        run_fake(
            load(f"{FLOW}:braid"),
            "Improve candidate.py.",
            agents=chosen,
            params={
                "rest_seconds": 0.05,
                "proposal_interval_turns": 2,
                "max_joint_missions": 1,
                "max_joint_turns": max_joint_turns,
                "max_proposal_calls": 1,
            },
            local=workspace,
            journal=journal,
            resume=resume,
        )
    )
    try:
        async with asyncio.timeout(45):
            while True:
                if running.done():
                    running.result()
                    pytest.fail("Braid ended before the expected state transition")
                sessions = chosen["worker_1"].sessions
                if sessions:
                    root = run_root(sessions[0])
                    if until(root):
                        return root
                await asyncio.sleep(0.02)
    finally:
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running
        await workspace.close()


def test_worker_roles_do_not_alternate_with_the_optional_reviewer() -> None:
    declared = load(f"{FLOW}:braid").describe()
    assert declared.resumable
    assert not declared.hidden
    for number in range(1, 4):
        worker = declared.agent(f"worker_{number}")
        assert worker is not None and worker.required
        assert worker.permission.access("~") == Access.WRITE
    reviewer = declared.agent("reviewer")
    assert reviewer is not None and not reviewer.required
    assert reviewer.permission.access("~") == Access.READ
    assert not any("actor_b" in role.name for role in declared.agents)


def test_nonwinning_findings_can_start_a_joint_experiment() -> None:
    state = controller_state()
    accepted = state.enqueue(proposal(), batch(), max_missions=3, max_turns=3)
    assert accepted is not None
    assert accepted.base_ref == "baseline-commit"
    assert accepted.proposal.mission.dependencies == []
    assert {item["report_id"] for item in accepted.sources} == {
        "report-a",
        "report-b",
    }
    assert all("submission" not in item for item in accepted.sources)


def test_same_source_experiment_is_not_enqueued_twice() -> None:
    state = controller_state()
    first = state.enqueue(proposal(), batch(), max_missions=3, max_turns=3)
    assert first is not None
    repeated = proposal(source_report_ids=["report-b", "report-a"])
    assert state.enqueue(repeated, batch(), max_missions=3, max_turns=3) is None
    assert len(state.missions) == 1


@pytest.mark.parametrize("ids", [["report-a", "unknown"], ["report-a", "report-a"]])
def test_untraceable_inputs_cannot_create_joint_work(ids: list[str]) -> None:
    state = controller_state()
    with pytest.raises(ValueError):
        state.enqueue(
            proposal(source_report_ids=ids), batch(), max_missions=3, max_turns=3
        )
    assert not state.missions


def test_two_reports_from_one_lane_do_not_count_as_cross_lane_synthesis() -> None:
    same_lane = batch()
    same_lane.sources[1]["lane"] = "lane-1"
    state = controller_state()
    with pytest.raises(ValueError):
        state.enqueue(proposal(), same_lane, max_missions=3, max_turns=3)
    assert not state.missions


def test_declining_an_experiment_needs_no_dummy_sources() -> None:
    state = controller_state()
    declined = proposal(should_synthesize=False, source_report_ids=[], mission=None)
    assert state.enqueue(declined, batch(), max_missions=3, max_turns=3) is None
    assert not state.missions


def test_enqueued_evidence_does_not_change_with_later_source_mutation() -> None:
    state = controller_state()
    offered = batch()
    accepted = state.enqueue(proposal(), offered, max_missions=3, max_turns=3)
    assert accepted is not None
    offered.sources[0]["summary"] = "A later claim about a different experiment."
    assert accepted.sources[0]["summary"] == (
        "The consumer needs a different input layout."
    )


def test_experiment_cannot_raise_its_turn_budget_or_recycle_the_run_budget() -> None:
    state = controller_state()
    accepted = state.enqueue(
        proposal(max_turns=20), batch(), max_missions=1, max_turns=2
    )
    assert accepted is not None
    assert accepted.max_turns == 2
    accepted.status = "completed"
    new_question = mission().model_copy(
        update={"objective": "Try an alternative consumer implementation."}
    )
    assert (
        state.enqueue(
            proposal(mission=new_question), batch(), max_missions=1, max_turns=2
        )
        is None
    )


def test_deduplication_and_claim_identity_survive_state_roundtrip() -> None:
    state = controller_state()
    accepted = state.enqueue(proposal(), batch(), max_missions=3, max_turns=3)
    assert accepted is not None
    accepted.status = "running"
    accepted.owner = "lane-2"
    accepted.turns_used = 1
    state.lane_generations["lane-2"] = 7
    restored = BraidState.model_validate_json(state.model_dump_json())
    assert restored.active_for("lane-2").id == accepted.id
    assert restored.lane_generations["lane-2"] == 7
    assert restored.enqueue(proposal(), batch(), max_missions=3, max_turns=3) is None


@pytest.mark.asyncio
async def test_a_late_completion_cannot_finish_a_new_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the inherited collection fence against Braid's resumed identity."""
    runtime = object.__new__(BraidRuntime)
    runtime.braid = controller_state()
    accepted = runtime.braid.enqueue(proposal(), batch(), max_missions=1, max_turns=2)
    assert accepted is not None
    accepted.owner, accepted.status, accepted.turns_used = "lane-2", "running", 1
    runtime.braid.lane_generations["lane-2"] = 8
    runtime.control = {
        "run_id": "run-1",
        "lanes": {"lane-2": {"turns": 4}},
        "events": [],
    }
    report = LaneReport(status="no_result", summary="An obsolete answer.")
    late = asyncio.create_task(asyncio.sleep(0, result=report))
    await late
    lane = Lane("lane-2", (None, None), None, task=late)
    lane.identity = {**runtime._identity("lane-2"), "generation": 7}
    recorded, failed, persisted = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(runtime, "_record_report", recorded)
    monkeypatch.setattr(runtime, "_record_failure", failed)
    monkeypatch.setattr(runtime, "_persist", persisted)

    await runtime._collect_lane(lane)

    recorded.assert_not_awaited()
    failed.assert_not_awaited()
    persisted.assert_awaited_once()
    assert accepted.status == "running"
    assert accepted.turns_used == 1
    assert runtime.control["events"][0]["kind"] == "stale_turn_discarded"
    assert runtime.control["lanes"]["lane-2"]["turns"] == 4


@pytest.mark.parametrize("result_status", ["no_result", "blocked"])
@pytest.mark.asyncio
async def test_fake_workers_synthesize_without_alternating_the_reviewer_into_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, result_status: str
) -> None:
    """Run real isolated Git workspaces, with fake DSH workers and a read-only critic."""
    monkeypatch.setenv("HUMANIZE_HOME", str(tmp_path / "hmz-home"))
    source = make_source(tmp_path, repository=True)
    observed_packets: list[dict[str, Any]] = []
    worker_turns = {number: 0 for number in range(1, 4)}

    def reply(number: int) -> Any:
        async def work(
            prompt: str, *, output_schema: Any, session: FakeSession
        ) -> LaneReport:
            worker_turns[number] += 1
            assert output_schema.__name__ == "LaneReport"
            packet = joint_inputs(prompt)
            if packet is not None:
                observed_packets.append(packet)
                return LaneReport(
                    status=result_status,
                    summary="The combined design was tested and did not improve.",
                    evidence=["The complete candidate kept an extra conversion."],
                )
            await asyncio.sleep(0.01)
            return LaneReport(
                status="progress",
                summary=f"Worker {number} found a conditional layout observation.",
                evidence=["No overall winning candidate is claimed."],
                next_step="Investigate the shared representation.",
            )

        return work

    chosen = {
        "orchestrator": FakeAgentDriver("dsh", reply=plan_or_propose, forks=False),
        **{
            f"worker_{number}": FakeAgentDriver("dsh", reply=reply(number), forks=False)
            for number in range(1, 4)
        },
        "reviewer": FakeAgentDriver(
            "claude",
            reply=ProposalReview(approved=True, reason="The experiment is bounded."),
        ),
    }
    workspace = local_env(source)
    running = asyncio.create_task(
        run_fake(
            load(f"{FLOW}:braid"),
            "Improve candidate.py.",
            agents=chosen,
            params={
                "rest_seconds": 0.05,
                "proposal_interval_turns": 2,
                "max_joint_missions": 1,
                "max_joint_turns": 1,
                "max_proposal_calls": 1,
            },
            local=workspace,
            journal=tmp_path / "journal.jsonl",
        )
    )
    root: Path | None = None
    try:
        async with asyncio.timeout(45):
            while True:
                if running.done():
                    running.result()
                    pytest.fail("Braid ended before completing the experiment")
                sessions = chosen["worker_1"].sessions
                if sessions:
                    root = run_root(sessions[0])
                    state = state_of(root)
                    missions = state.get("braid", {}).get("missions", [])
                    if missions and missions[0]["status"] in {"completed", "failed"}:
                        break
                await asyncio.sleep(0.02)
    finally:
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running
        await workspace.close()

    assert root is not None
    state = state_of(root)
    [joint] = state["braid"]["missions"]
    assert joint["status"] == (
        "completed" if result_status == "no_result" else "failed"
    )
    assert joint["turns_used"] == 1
    assert joint["outcome"] == "The combined design was tested and did not improve."
    assert not state["lanes"][joint["owner"]]["blocked"]
    assert len(observed_packets) == 1
    assert len({item["lane"] for item in observed_packets[0]["sources"]}) == 2
    assert all(worker_turns.values())
    for number in range(1, 4):
        driver = chosen[f"worker_{number}"]
        assert driver.peak == 1
        assert all(session.forked_from is None for session in driver.sessions)
        assert all(session.closed for session in driver.sessions)
    reviewer = chosen["reviewer"]
    assert len(reviewer.sessions) == 1
    assert reviewer.sessions[0].permission.access("~") == Access.READ
    assert "Review this proposed joint experiment" in reviewer.prompts[0]
    assert all("JOINT_INPUTS_JSON" not in prompt for prompt in reviewer.prompts)
    [review_event] = [
        event for event in state["events"] if event["kind"] == "joint_review_decided"
    ]
    assert review_event["approved"] is True
    assert review_event["reason"] == "The experiment is bounded."
    assert review_event["batch"]
    # A reviewer approval or a useful negative report is not a performance receipt.
    ledger = json.loads((root / "shared" / "official-ledger.json").read_text())
    assert not ledger["entries"]
    assert (source / "candidate.py").read_text() == "VALUE = 1\n"


@pytest.mark.parametrize("max_turns", [1, 2])
@pytest.mark.asyncio
async def test_resume_keeps_one_owner_and_charges_the_interrupted_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, max_turns: int
) -> None:
    monkeypatch.setenv("HUMANIZE_HOME", str(tmp_path / "hmz-home"))
    source = make_source(tmp_path, repository=True)
    journal = tmp_path / "journal.jsonl"
    interrupted: list[dict[str, Any]] = []
    continued: list[dict[str, Any]] = []
    never = asyncio.Event()

    async def first_reply(
        prompt: str, *, output_schema: Any, session: FakeSession
    ) -> LaneReport:
        packet = joint_inputs(prompt)
        if packet is not None:
            interrupted.append(packet)
            await never.wait()
        return LaneReport(status="progress", summary="A conditional observation.")

    first = {
        "orchestrator": FakeAgentDriver("dsh", reply=plan_or_propose, forks=False),
        **{
            f"worker_{number}": FakeAgentDriver("dsh", reply=first_reply, forks=False)
            for number in range(1, 4)
        },
    }
    root = await run_braid_until(
        source,
        first,
        lambda root: bool(interrupted),
        journal=journal,
        max_joint_turns=max_turns,
    )
    before = state_of(root)
    [claimed] = before["braid"]["missions"]
    assert claimed["status"] == "running"
    assert claimed["turns_used"] == 1
    assert len(interrupted) == 1
    owner = claimed["owner"]
    generation = before["braid"]["lane_generations"][owner]

    def second_reply(
        prompt: str, *, output_schema: Any, session: FakeSession
    ) -> LaneReport:
        packet = joint_inputs(prompt)
        if packet is not None:
            continued.append(packet)
            assert Path(str(session.placement.workdir)).name == owner
            return LaneReport(
                status="no_result", summary="The resumed question is resolved."
            )
        return LaneReport(status="progress", summary="Ordinary exploration resumed.")

    second = {
        "orchestrator": FakeAgentDriver("dsh", reply=plan_or_propose, forks=False),
        **{
            f"worker_{number}": FakeAgentDriver("dsh", reply=second_reply, forks=False)
            for number in range(1, 4)
        },
    }
    expected = "expired" if max_turns == 1 else "completed"

    def completed(root: Path) -> bool:
        missions = state_of(root).get("braid", {}).get("missions", [])
        return bool(missions) and missions[0]["status"] == expected

    resumed_root = await run_braid_until(
        source,
        second,
        completed,
        journal=journal,
        resume=True,
        max_joint_turns=max_turns,
    )
    after = state_of(resumed_root)
    [finished] = after["braid"]["missions"]
    assert resumed_root == root
    assert finished["id"] == claimed["id"]
    assert finished["owner"] == owner
    assert finished["sources"] == claimed["sources"]
    assert finished["turns_used"] == max_turns
    assert after["braid"]["lane_generations"][owner] > generation
    assert not second["orchestrator"].sessions
    assert after["braid"]["proposal_calls"] == 1
    assert len(continued) == max_turns - 1
    if continued:
        assert continued[0]["joint_mission"] == interrupted[0]["joint_mission"]
        assert continued[0]["sources"] == interrupted[0]["sources"]
        assert continued[0]["turns_including_this_one"] == 1
    assert sum(event["kind"] == "joint_claimed" for event in after["events"]) == 1
    assert sum(event["kind"] == "joint_finished" for event in after["events"]) == 1


@pytest.mark.parametrize("mutate_input", [False, True])
@pytest.mark.asyncio
async def test_a_joint_candidate_uses_both_inputs_and_the_existing_receipt_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mutate_input: bool
) -> None:
    """A real toy evaluator demonstrates composition and publication, not kernel speed."""
    monkeypatch.setenv("HUMANIZE_HOME", str(tmp_path / "hmz-home"))
    source = make_source(tmp_path, repository=True)
    busy = asyncio.Event()
    proposing = asyncio.Event()
    allow_proposal = asyncio.Event()
    observed_packets: list[dict[str, Any]] = []
    progressed_during_proposal: set[int] = set()
    resumed_after_failure: set[str] = set()
    opened: dict[str, str] = {}
    advertised: dict[int, LaneReport] = {}

    async def asynchronous_proposal(
        prompt: str, *, output_schema: Any, session: FakeSession
    ) -> Any:
        if output_schema.__name__ == "InitialPlan":
            return output_schema.model_validate(PLAN.model_dump())
        assert output_schema.__name__ == "JointProposal"
        proposing.set()
        await allow_proposal.wait()
        return plan_or_propose(prompt, output_schema=output_schema, session=session)

    def worker(number: int) -> Any:
        async def reply(
            prompt: str, *, output_schema: Any, session: FakeSession
        ) -> LaneReport:
            if number == 1:
                # A busy lane must not be interrupted to accept the new mission.
                await busy.wait()
            packet = joint_inputs(prompt)
            if packet is not None:
                observed_packets.append(packet)
                findings = {}
                for source_report in packet["sources"]:
                    assert source_report["submission"] is None
                    assert len(source_report["artifacts"]) == 20
                    for artifact in source_report["artifacts"]:
                        path = (
                            Path(packet["artifact_roots"][source_report["lane"]])
                            / artifact["path"]
                        )
                        findings.update(json.loads(path.read_text()))
                assert findings == {"producer_width": 8, "consumer_width": 8}
                clone = str(session.placement.workdir)
                lane = Path(clone).name
                pfc = str(run_root(session) / "shared" / "bin" / "pfc")
                await shell(
                    "git",
                    "switch",
                    "-c",
                    f"{lane}/joint",
                    packet["base_ref"],
                    cwd=clone,
                )
                Path(clone, "candidate.py").write_text("VALUE = 0\n")
                await shell("git", "commit", "-am", "test the shared layout", cwd=clone)
                await shell("git", "push", "-u", "origin", "HEAD", cwd=clone)
                evaluated = await shell(pfc, "evaluate", "--", *EVALUATOR, cwd=clone)
                receipt = json.loads(evaluated.splitlines()[-1])["receipt_id"]
                pr = json.loads(
                    await shell(
                        pfc,
                        "pr",
                        "open",
                        "--draft",
                        "--title",
                        "Joint layout",
                        "--hypothesis",
                        "The two observations enable a common layout.",
                        cwd=clone,
                    )
                )["id"]
                await shell(pfc, "pr", "ready", pr, "--receipt", receipt, cwd=clone)
                opened.update(pr=pr, receipt=receipt, owner=lane)
                result_path = (
                    GitRunPaths(run_root(session)).artifact_root(lane) / "joint.json"
                )
                result_path.write_text(json.dumps({"pr": pr, "receipt": receipt}))
                return LaneReport(
                    status="deliverable_ready",
                    summary="The combined layout passed the complete toy evaluator.",
                    deliverable=Deliverable(
                        title="Complete joint candidate",
                        approach_class="shared-layout",
                        artifacts=[
                            ArtifactRef(
                                path="joint.json",
                                description="Candidate PR and receipt",
                            )
                        ],
                        integration_notes="Use the independently receipted exact Git tree.",
                    ),
                )
            if proposing.is_set():
                progressed_during_proposal.add(number)
                if mutate_input and number == 2:
                    # Fault injection: a source owner changes its last published
                    # artifact after the proposer has pinned all 20 hashes.
                    artifact = (
                        GitRunPaths(run_root(session)).artifact_root("lane-2")
                        / "producer-19.json"
                    )
                    artifact.write_text('{"producer_width": 16}')
                if progressed_during_proposal == {2, 3}:
                    allow_proposal.set()
            if number not in advertised:
                lane = Path(str(session.placement.workdir)).name
                name = "producer" if number == 2 else "consumer"
                references = []
                for index in range(20):
                    relative = f"{name}-{index:02}.json"
                    artifact = (
                        GitRunPaths(run_root(session)).artifact_root(lane) / relative
                    )
                    artifact.write_text(json.dumps({f"{name}_width": 8}))
                    references.append(
                        ArtifactRef(path=relative, description="Interface measurement")
                    )
                advertised[number] = LaneReport(
                    status="deliverable_ready",
                    summary=f"The {name} supports width 8; no standalone winner is claimed.",
                    deliverable=Deliverable(
                        title=f"{name} interface observation",
                        approach_class=f"{name}-layout",
                        artifacts=references,
                        integration_notes="A hypothesis for a cross-lane experiment.",
                    ),
                )
            if mutate_input:
                current = state_of(run_root(session))
                for joint in current.get("braid", {}).get("missions", []):
                    if (
                        joint["status"] == "failed"
                        and joint["owner"] == f"lane-{number}"
                    ):
                        resumed_after_failure.add(joint["owner"])
            return advertised[number]

        return reply

    chosen = {
        "orchestrator": FakeAgentDriver(
            "dsh", reply=asynchronous_proposal, forks=False
        ),
        **{
            f"worker_{number}": FakeAgentDriver(
                "dsh", reply=worker(number), forks=False
            )
            for number in range(1, 4)
        },
    }

    def merged(root: Path) -> bool:
        state = state_of(root)
        missions = state.get("braid", {}).get("missions", [])
        ledger = root / "shared" / "official-ledger.json"
        if mutate_input:
            return (
                bool(missions)
                and missions[0]["status"] == "failed"
                and bool(resumed_after_failure)
            )
        return (
            bool(missions)
            and missions[0]["status"] == "completed"
            and ledger.exists()
            and bool(json.loads(ledger.read_text())["entries"])
        )

    root = await run_braid_until(
        source, chosen, merged, journal=tmp_path / "journal.jsonl"
    )
    [joint] = state_of(root)["braid"]["missions"]
    assert joint["owner"] != "lane-1"
    assert len(chosen["worker_1"].sessions) == 1
    assert progressed_during_proposal == {2, 3}
    assert all(len(item["artifacts"]) == 20 for item in joint["sources"])
    paths = GitRunPaths(root)
    store = CoordinationStore(paths.database, paths.events)
    if mutate_input:
        assert joint["status"] == "failed"
        assert "source artifact changed" in joint["outcome"]
        assert joint["turns_used"] == 0
        assert joint["owner"] in resumed_after_failure
        assert not state_of(root)["lanes"][joint["owner"]]["blocked"]
        assert not observed_packets
        assert not store.ledger()
        assert (source / "candidate.py").read_text() == "VALUE = 1\n"
        return
    assert len(observed_packets) == 1
    assert {item["lane"] for item in observed_packets[0]["sources"]} == {
        "lane-2",
        "lane-3",
    }
    assert joint["sources"] == observed_packets[0]["sources"]
    assert (source / "candidate.py").read_text() == "VALUE = 0\n"
    [entry] = store.ledger()
    assert entry["pr_id"] == opened["pr"]
    assert entry["receipt_ids"] == [opened["receipt"]]
    assert entry["comparison"]["review_mode"] == "receipt_fast_path"
    assert entry["comparison"]["score"] == 0
    assert store.pr(opened["pr"])["status"] == "merged"
