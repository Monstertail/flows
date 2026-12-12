"""Group cooperation through the real HMZ runtime, Git and scoped catalog commands."""

from __future__ import annotations

import asyncio
import json
import shlex
import subprocess
from pathlib import Path

import pytest
from hmz.runtime.flowing.fakes import FakeAgentDriver
from test_runtime import FLOW, run_braid
from test_runtime import source as source


def assigned(prompt: str) -> tuple[dict, dict, list[str]]:
    task = json.loads(prompt.split("\nTASK: ", 1)[1].splitlines()[0])
    context = json.loads(prompt.split("\nSHARED CONTEXT: ", 1)[1].splitlines()[0])
    command = shlex.split(prompt.split("\nCATALOG COMMAND: ", 1)[1].splitlines()[0])
    return task, context, command


def write_candidate(session, value: int = 2) -> None:
    Path(str(session.placement.workdir), "candidate.txt").write_text(str(value))


def query(command: list[str], *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [*command, *args], capture_output=True, text=True, check=False
    )


@pytest.mark.asyncio
async def test_members_share_reports_but_other_group_catalog_cannot_retrieve_them(
    source,
):
    seen = {}

    def worker(prompt, *, output_schema, session, **_):
        task, context, command = assigned(prompt)
        catalog = Path(command[command.index("--catalog") + 1])
        view = json.loads(catalog.read_text())
        assert catalog.name == f"search-{task['group_id']}.json"
        assert view["group_id"] == task["group_id"]
        seen[task["id"]] = context
        if task["id"] == "task-2":
            assert context["discoveries"] == {}
            assert view["reports"] == {}
            assert query(command, "get", "task-1:1").returncode != 0
            assert set(view["tasks"]) == {"task-2"}
        if task["id"] == "task-3":
            assert set(context["discoveries"]) == {"task-1:1"}
            assert context["discoveries"]["task-1:1"]["origin_group_id"] == "group-1"
            assert query(command, "get", "task-1:1").returncode == 0
            assert query(command, "read", "task-2:1").returncode != 0
        write_candidate(session)
        return output_schema(status="complete", summary="Reusable local observation")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=3,
        params={"group_count": 2, "max_workers": 1, "max_workers_per_group": 1},
    )
    assert list(seen) == ["task-1", "task-2", "task-3"]
    assert len(result["reports"]) == 3
    assert result["imports"] == {"group-1": [], "group-2": []}


@pytest.mark.asyncio
async def test_controller_shares_and_reorders_continuations_with_no_new_task_budget(
    source,
):
    visits = []
    policy_visits = []

    def worker(prompt, *, output_schema, session, **_):
        task, context, command = assigned(prompt)
        ident = f"{task['id']}:{task['turns']}"
        visits.append(ident)
        if ident == "task-2:1":
            assert set(context["discoveries"]) == {"task-1:1"}
            original = json.loads(query(command, "get", "task-1:1").stdout)
            assert original["discovery"]["origin_group_id"] == "group-1"
        if ident == "task-1:2":
            assert "task-2:1" in context["discoveries"]
        write_candidate(session, len(visits) + 1)
        return output_schema(
            status="continue" if ident == "task-1:1" else "complete",
            summary="Evidence useful to the other group",
        )

    def policy(prompt, *, output_schema, **_):
        view = json.loads(prompt.split("POLICY INPUT:\n", 1)[1])
        ident = view["trigger"]["id"]
        policy_visits.append(ident)
        assert set(view["groups"]) == {"group-1", "group-2"}
        if ident == "task-1:1":
            return output_schema(
                shares=[{"group_id": "group-2", "sources": [ident]}],
                pause=["task-1"],
                prioritize=["task-2"],
                reason="Let the other group test this observation before continuing",
            )
        if ident == "task-2:1":
            assert view["tasks"]["task-1"]["status"] == "paused"
            return output_schema(
                shares=[{"group_id": "group-1", "sources": [ident]}],
                resume=["task-1"],
                prioritize=["task-1"],
                reason="Return the new evidence to the original task",
            )
        return output_schema(reason="Search complete")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=2,
        agents={"coordinator": FakeAgentDriver(reply=policy)},
        params={
            "group_count": 2,
            "max_workers": 1,
            "max_workers_per_group": 1,
            "max_turns_per_task": 2,
            "max_new_tasks_per_turn": 0,
            "policy_flow": f"{FLOW}:model_policy",
            "policy_params": {"mode": "global"},
        },
    )
    assert visits == policy_visits == ["task-1:1", "task-2:1", "task-1:2"]
    assert len(result["tasks"]) == 2
    assert result["imports"] == {"group-1": ["task-2:1"], "group-2": ["task-1:1"]}
    assert result["reports"]["task-1:1"]["origin_group_id"] == "group-1"
    assert result["tasks"]["task-1"]["status"] == "complete"
    assert result["best"]["score"] == 4


@pytest.mark.asyncio
async def test_import_and_cross_group_synthesis_use_one_reviewed_decision(source):
    joint = []

    def worker(prompt, *, output_schema, session, **_):
        task, context, _command = assigned(prompt)
        if task["kind"] == "synthesize":
            joint.append(task)
            assert task["group_id"] == "group-1"
            assert set(context["discoveries"]) == {"task-1:1", "task-2:1"}
        write_candidate(session, 5 if task["kind"] == "synthesize" else 2)
        return output_schema(
            status="complete", summary="Candidate ready for evaluation"
        )

    def policy(prompt, *, output_schema, **_):
        view = json.loads(prompt.split("POLICY INPUT:\n", 1)[1])
        if view["trigger"]["id"] == "task-2:1":
            return output_schema(
                shares=[{"group_id": "group-1", "sources": ["task-2:1"]}],
                proposals=[
                    {
                        "kind": "synthesize",
                        "group_id": "group-1",
                        "objective": "Test the producer and consumer layouts together",
                        "rationale": "Their shared boundary may remove an extra copy",
                        "sources": ["task-1:1", "task-2:1"],
                        "base_report": "task-1:1",
                    }
                ],
                reason="One bounded experiment at the shared boundary",
            )
        return output_schema(reason="No new experiment")

    def reviewer(prompt, *, output_schema, **_):
        decision = json.loads(prompt.split("FINAL DECISION: ", 1)[1].splitlines()[0])
        assert decision["shares"][0]["sources"] == ["task-2:1"]
        assert decision["proposals"][0]["group_id"] == "group-1"
        return output_schema(
            approved_indices=[0], reason="Test this concrete interaction"
        )

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=2,
        agents={
            "coordinator": FakeAgentDriver(reply=policy),
            "reviewer": FakeAgentDriver(reply=reviewer),
        },
        params={
            "group_count": 2,
            "max_workers": 1,
            "policy_flow": f"{FLOW}:model_policy",
            "policy_params": {"mode": "global"},
        },
    )
    assert len(joint) == 1
    assert result["tasks"]["task-3"]["base"] == result["reports"]["task-1:1"]["commit"]
    assert result["reports"]["task-3:1"]["receipt"]["score"] == 5
    assert result["reports"]["task-3:1"]["origin_group_id"] == "group-1"


@pytest.mark.asyncio
async def test_a_busy_group_does_not_block_another_groups_next_worker(source):
    second_group_progress = asyncio.Event()
    active = {"group-1": 0, "group-2": 0}
    order = []

    async def worker(prompt, *, output_schema, session, **_):
        task, _context, _command = assigned(prompt)
        group = task["group_id"]
        active[group] += 1
        assert active[group] == 1
        order.append(f"start:{task['id']}")
        try:
            if task["id"] == "task-1":
                async with asyncio.timeout(5):
                    await second_group_progress.wait()
            if task["id"] == "task-4":
                second_group_progress.set()
            write_candidate(session)
            return output_schema(status="complete", summary="Independent work finished")
        finally:
            active[group] -= 1
            order.append(f"finish:{task['id']}")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=4,
        params={
            "group_count": 2,
            "max_workers": 3,
            "max_workers_per_group": 1,
            "max_total_tasks": 4,
            "max_turns_per_group": 2,
        },
    )
    assert len(result["reports"]) == 4
    assert order.index("start:task-4") < order.index("finish:task-1")
    assert all(group["turns"] == 2 for group in result["groups"].values())


@pytest.mark.asyncio
async def test_all_paused_returns_without_consuming_another_attempt(source):
    def worker(prompt, *, output_schema, session, **_):
        write_candidate(session)
        return output_schema(status="continue", summary="Wait for a new direction")

    def policy(prompt, *, output_schema, **_):
        return output_schema(
            pause=["task-1", "task-2"], reason="No useful work remains now"
        )

    actor = FakeAgentDriver(reply=worker)
    result = await run_braid(
        source,
        actor,
        count=2,
        agents={"coordinator": FakeAgentDriver(reply=policy)},
        params={
            "group_count": 2,
            "max_workers": 1,
            "max_turns_per_task": 3,
            "policy_flow": f"{FLOW}:model_policy",
            "policy_params": {"mode": "global"},
        },
    )
    assert len(actor.prompts) == 1
    assert result["ready"] == []
    assert all(task["status"] == "paused" for task in result["tasks"].values())
    assert result["tasks"]["task-2"]["turns"] == 0


@pytest.mark.asyncio
async def test_exhausted_group_budget_retires_queued_and_continuing_tasks(source):
    def worker(prompt, *, output_schema, session, **_):
        write_candidate(session)
        return output_schema(status="continue", summary="More ideas remain")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=4,
        params={
            "group_count": 2,
            "max_workers": 2,
            "max_workers_per_group": 1,
            "max_total_tasks": 4,
            "max_turns_per_task": 3,
            "max_turns_per_group": 1,
        },
    )
    assert len(result["reports"]) == 2
    assert result["ready"] == []
    assert all(task["status"] == "expired" for task in result["tasks"].values())
    assert all(group["turns"] == 1 for group in result["groups"].values())
