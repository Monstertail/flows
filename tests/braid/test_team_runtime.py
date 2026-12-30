"""Exercise mixed HMZ role bindings, scoped views and asynchronous policy admission."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from hmz.flows import CostExceeded, load
from hmz.runtime.flowing.environments import local_env
from hmz.runtime.flowing.fakes import FakeAgentDriver, run_fake
from test_groups_runtime import assigned, write_candidate
from test_runtime import FLOW, run_braid, worker
from test_runtime import source as source


def snapshot(prompt: str) -> dict:
    return json.loads(prompt.split("POLICY INPUT:\n", 1)[1])


@pytest.mark.asyncio
async def test_one_binding_can_plan_write_and_coordinate(source):
    roles = []

    def respond(prompt, *, session, output_schema, **_):
        roles.append(output_schema.__name__)
        if output_schema.__name__ == "InitialPlan":
            return output_schema(objectives=["Investigate one hypothesis"])
        if output_schema.__name__ == "TurnReport":
            write_candidate(session)
            return output_schema(status="complete", summary="Finished the experiment")
        return output_schema(reason="Stop here")

    workspace = local_env(source)
    try:
        result = await run_fake(
            load(f"{FLOW}:braid"),
            "Test one hypothesis",
            agents={"worker": FakeAgentDriver(reply=respond)},
            params={
                "initial_workers": 1,
                "policy_flow": ":model_policy",
                "async_coordinator": True,
            },
            local=workspace,
        )
    finally:
        await workspace.close()
    assert roles == ["InitialPlan", "TurnReport", "Decision"]
    assert result["decisions"]["task-1:1"]["error"] is None


@pytest.mark.asyncio
async def test_policy_overlaps_next_dispatch_and_cannot_pause_a_new_attempt(source):
    second = asyncio.Event()
    decisions = []

    async def coordinate(prompt, *, output_schema, **_):
        view = snapshot(prompt)
        decisions.append(view["trigger"]["id"])
        if len(decisions) == 1:
            assert view["tasks"]["task-2"]["status"] == "ready"
            async with asyncio.timeout(5):
                await second.wait()
            return output_schema(
                pause=["task-2"], reason="The original attempt can wait"
            )
        return output_schema(reason="Done")

    def execute(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        if task["id"] == "task-2":
            second.set()
        write_candidate(session)
        return output_schema(status="complete", summary="Ready")

    policy = FakeAgentDriver(reply=coordinate)
    result = await run_braid(
        source,
        FakeAgentDriver(reply=execute),
        count=2,
        agents={"coordinator": policy},
        params={
            "policy_flow": ":model_policy",
            "policy_params": {"mode": "global"},
            "async_coordinator": True,
            "max_workers": 1,
        },
    )
    assert policy.peak == 1
    assert decisions == ["task-1:1", "task-2:1"]
    assert result["pending_decisions"] == []
    assert result["decision_attempts"] == {"task-1:1": 1, "task-2:1": 1}
    assert all(not record["error"] for record in result["decisions"].values())
    assert result["decisions"]["task-1:1"]["decision"]["pause"] == ["task-2"]
    assert result["tasks"]["task-2"]["status"] == "complete"
    assert any(
        e["kind"] == "control_not_applied" and e["reason"] == "stale task snapshot"
        for e in result["events"]
    )


@pytest.mark.asyncio
async def test_group_bindings_and_reviewed_synthesis_use_their_own_agents(source):
    boards = {}
    policy_boards = []
    reviews = []

    def execute(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        path = Path(prompt.split("\nGROUP DASHBOARD: ", 1)[1].splitlines()[0])
        boards[task["id"]] = json.loads(path.read_text())
        write_candidate(session, 10 if task["kind"] == "synthesize" else 3)
        return output_schema(status="complete", summary=f"Studied {task['group_id']}")

    def coordinate(prompt, *, output_schema, **_):
        view = snapshot(prompt)
        index = json.loads(Path(view["dashboard_path"]).read_text())
        policy_boards.append(index)
        if view["trigger"]["id"] != "task-2:1":
            return output_schema(reason="Wait for both reports")
        return output_schema(
            reason="Test together",
            shares=[{"group_id": "group-1", "sources": ["task-2:1"]}],
            proposals=[
                {
                    "group_id": "group-1",
                    "kind": "synthesize",
                    "objective": "Fit the two improvements together",
                    "rationale": "Different parts of one pipeline",
                    "sources": ["task-1:1", "task-2:1"],
                }
            ],
        )

    def review(prompt, *, output_schema, **_):
        reviews.append(prompt)
        return output_schema(approved_indices=[0], reason="Distinct sources")

    primary, other, synth = (FakeAgentDriver(reply=execute) for _ in range(3))
    result = await run_braid(
        source,
        primary,
        count=2,
        agents={
            "alternate": other,
            "synthesis_worker": synth,
            "coordinator": FakeAgentDriver(reply=coordinate),
            "reviewer": FakeAgentDriver(reply=review),
        },
        params={
            "group_count": 2,
            "max_workers": 1,
            "components": {"group-1": "packing", "group-2": "compute"},
            "group_workers": {"group-2": "alternate"},
            "async_coordinator": True,
            "policy_flow": ":model_policy",
        },
    )
    assert all(not record["error"] for record in result["decisions"].values())
    assert [len(actor.prompts) for actor in (primary, other, synth)] == [1, 1, 1]
    assert len(reviews) == 1
    assert set(policy_boards[-1]["components"]) == {"packing", "compute"}
    assert set(boards["task-2"]["tasks"]) == {"task-2"}
    assert boards["task-2"]["first_writer"] == "alternate"
    assert result["groups"]["group-2"]["component"] == "compute"
    assert boards["task-3"]["component"] == "packing"
    assert boards["task-3"]["imports"] == ["task-2:1"]
    assert result["best"]["score"] == 10
    assert set(result["reports"]) == set(result["decisions"])


@pytest.mark.asyncio
async def test_selective_policy_does_not_block_local_expansion(source):
    local_child = asyncio.Event()

    async def coordinate(prompt, *, output_schema, **_):
        async with asyncio.timeout(5):
            await local_child.wait()
        return output_schema(reason="Local progress observed")

    def execute(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        write_candidate(session)
        if task["id"] == "task-3":
            local_child.set()
        return output_schema(
            status="complete",
            tags=["escalate"] if task["id"] == "task-1" else [],
            summary="Ready",
            proposals=[{"objective": "Try another local layout", "rationale": "cheap"}]
            if task["id"] == "task-2"
            else [],
        )

    policy = FakeAgentDriver(reply=coordinate)
    result = await run_braid(
        source,
        FakeAgentDriver(reply=execute),
        count=2,
        agents={"coordinator": policy},
        params={
            "max_workers": 1,
            "policy_flow": ":model_policy",
            "async_coordinator": True,
            "coordinator_trigger": "selective",
        },
    )
    assert local_child.is_set()
    assert len(policy.prompts) == 1
    assert result["decisions"]["task-1:1"]["error"] is None
    assert result["decisions"]["task-2:1"]["policy"] == "worker"
    assert result["pending_decisions"] == []


@pytest.mark.parametrize(
    "invalid",
    [
        {"components": {"group-1": " "}},
        {"components": {"group-2": "gpu"}},
        {"group_workers": {"group-2": "worker"}},
        {"coordinator_trigger": "selective"},
    ],
)
def test_invalid_team_options_fail_before_launch(invalid):
    with pytest.raises(ValueError):
        load(f"{FLOW}:braid").expected_params(**invalid)


@pytest.mark.asyncio
async def test_missing_alternate_fails_before_paid_work(source):
    actor = worker()
    with pytest.raises(ValueError, match="unbound alternate"):
        await run_braid(
            source, actor, params={"group_workers": {"group-1": "alternate"}}
        )
    assert not actor.prompts


@pytest.mark.asyncio
async def test_policy_completed_during_worker_budget_drain_is_retained(
    source, tmp_path
):
    policy_started = asyncio.Event()
    draining = asyncio.Event()
    decided = asyncio.Event()
    journal = tmp_path / "drain.jsonl"

    async def coordinate(prompt, *, output_schema, **_):
        policy_started.set()
        await draining.wait()
        decided.set()
        return output_schema(reason="Retain this completed decision")

    async def execute(prompt, *, output_schema, session, **_):
        task, _, command = assigned(prompt)
        if task["id"] == "task-2":
            await policy_started.wait()
            raise CostExceeded("worker cost exhausted")
        if task["id"] == "task-3":
            path = Path(command[command.index("--catalog") + 1]).parent / "search.json"
            while not any(
                event["kind"] == "turn_failed"
                for event in json.loads(path.read_text())["events"]
            ):
                await asyncio.sleep(0.01)
            draining.set()
            await decided.wait()
        write_candidate(session)
        return output_schema(status="complete", summary="Keep completed work")

    async with asyncio.timeout(15):
        with pytest.raises(CostExceeded, match="worker cost exhausted"):
            await run_braid(
                source,
                FakeAgentDriver(reply=execute),
                count=3,
                agents={"coordinator": FakeAgentDriver(reply=coordinate)},
                params={
                    "max_workers": 3,
                    "async_coordinator": True,
                    "max_policy_attempts": 1,
                    "policy_flow": ":model_policy",
                },
                journal=journal,
            )
    writes = [json.loads(line) for line in journal.read_text().splitlines()]
    final = [
        w["value"] for w in writes if w.get("t") == "set" and w.get("key") == "braid"
    ][-1]
    assert (
        final["decisions"]["task-1:1"]["decision"]["reason"]
        == "Retain this completed decision"
    )
    assert final["pending_decisions"] == ["task-3:1"]
    assert final["decision_attempts"] == {"task-1:1": 1}
