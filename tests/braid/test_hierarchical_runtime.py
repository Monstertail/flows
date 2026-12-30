"""Route local and escalated experiments through real HMZ turns and worktrees."""

from __future__ import annotations

import asyncio
import json

import pytest
from hmz.runtime.flowing.fakes import FakeAgentDriver
from test_groups_runtime import assigned, query, write_candidate
from test_runtime import run_braid
from test_runtime import source as source
from test_team_runtime import snapshot

PARAMS = {
    "policy_flow": ":model_policy",
    "coordinator_trigger": "hierarchical",
    "async_coordinator": True,
    "max_workers": 1,
}


def joint(name, first, second):
    return {
        "objective": name,
        "kind": "synthesize",
        "sources": [f"task-{first}:1", f"task-{second}:1"],
        "rationale": "Check whether the two changes compose",
    }


@pytest.mark.asyncio
async def test_local_synthesis_and_routine_blocker_do_not_use_strong_roles(source):
    def execute(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        write_candidate(session, 5 if task["kind"] == "synthesize" else 2)
        return output_schema(
            status="blocked" if task["id"] == "task-1" else "complete",
            summary="Local observations",
            proposals=[joint("local", 1, 2)] if task["id"] == "task-2" else [],
        )

    strong = {
        name: FakeAgentDriver(reply="unexpected call")
        for name in ("coordinator", "reviewer", "synthesis_worker")
    }
    result = await run_braid(
        source, FakeAgentDriver(reply=execute), count=2, agents=strong, params=PARAMS
    )
    assert all(not agent.prompts for agent in strong.values())
    assert result["tasks"]["task-1"]["status"] == "blocked"
    assert result["tasks"]["task-3"]["sources"] == ["task-1:1", "task-2:1"]
    assert result["reports"]["task-3:1"]["receipt"]["score"] == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("share", [True, False])
async def test_mixed_report_overlaps_local_work_and_reviews_only_cross_group(
    source, share
):
    policy_started, local_started = asyncio.Event(), asyncio.Event()
    local = joint("local", 1, 3)
    cross = joint("cross", 2, 3)

    async def execute(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        if task["objective"] == "local":
            async with asyncio.timeout(5):
                await policy_started.wait()
            local_started.set()
        write_candidate(session, 3)
        return output_schema(
            status="complete",
            summary="Two groups explored related layouts",
            proposals=[cross, local] if task["id"] == "task-3" else [],
        )

    async def coordinate(prompt, *, output_schema, **_):
        policy_started.set()
        async with asyncio.timeout(5):
            await local_started.wait()
        return output_schema(
            reason="Propose more than the remaining single slot",
            proposals=[cross, joint("overflow", 1, 2)],
            shares=[{"group_id": "group-1", "sources": ["task-2:1"]}] if share else [],
        )

    def review(prompt, *, output_schema, **_):
        return output_schema(approved_indices=[0], reason="Test this interaction")

    def synthesize(prompt, *, output_schema, session, **_):
        write_candidate(session, 7)
        return output_schema(status="complete", summary="Tested together")

    policy = FakeAgentDriver(reply=coordinate)
    reviewer = FakeAgentDriver(reply=review)
    writer = FakeAgentDriver(reply=synthesize)
    result = await run_braid(
        source,
        FakeAgentDriver(reply=execute),
        count=3,
        agents={
            "coordinator": policy,
            "reviewer": reviewer,
            "synthesis_worker": writer,
        },
        params={
            **PARAMS,
            "group_count": 2,
            "max_total_tasks": 6,
            "max_new_tasks_per_turn": 2,
        },
    )
    assert len(policy.prompts) == len(reviewer.prompts) == 1
    trigger = snapshot(policy.prompts[0])["trigger"]["report"]
    decision = json.loads(
        reviewer.prompts[0].split("FINAL DECISION: ", 1)[1].splitlines()[0]
    )
    assert [p["objective"] for p in trigger["proposals"]] == ["cross"]
    assert [p["objective"] for p in decision["proposals"]] == ["cross"]
    assert result["pending_decisions"] == []
    assert result["decisions"]["task-3:1"]["error"] is None
    assert result["tasks"]["task-4"]["objective"] == "local"
    assert result["reports"]["task-4:1"]["receipt"]["score"] == 3
    assert len(result["tasks"]) == 4 + int(share)
    assert len(writer.prompts) == int(share)
    if share:
        assert result["imports"]["group-1"] == ["task-2:1"]
        assert result["tasks"]["task-5"]["objective"] == "cross"
        assert result["reports"]["task-5:1"]["receipt"]["score"] == 7
    else:
        assert not result["imports"]["group-1"]
        assert any("not visible" in e.get("reason", "") for e in result["events"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("escalation", "tags"),
    [
        ("high_cost", []),
        ("major_conflict", []),
        (None, ["high_cost"]),
        (None, ["major_conflict"]),
        (None, ["cross_group"]),
    ],
)
async def test_hybrid_abstention_cannot_readmit_escalated_exploration(
    source, escalation, tags
):
    def execute(prompt, *, output_schema, session, **_):
        write_candidate(session)
        return output_schema(
            status="complete",
            summary="Needs a global decision",
            tags=tags,
            proposals=[
                {
                    "objective": "rebuild",
                    "rationale": "shared scheduler",
                    "escalation": escalation,
                }
            ],
        )

    def abstain(prompt, *, output_schema, **_):
        return output_schema(reason="Decline the rebuild")

    policy = FakeAgentDriver(reply=abstain)
    result = await run_braid(
        source,
        FakeAgentDriver(reply=execute),
        agents={"coordinator": policy},
        params={**PARAMS, "policy_params": {"mode": "hybrid"}},
    )
    assert len(policy.prompts) == 1
    assert result["decisions"]["task-1:1"]["error"] is None
    assert result["decisions"]["task-1:1"]["decision"]["proposals"] == []
    assert list(result["tasks"]) == ["task-1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("hierarchical", [False, True])
async def test_worker_pulls_digest_without_import_or_implicit_delivery(
    source, hierarchical
):
    pages = []

    def execute(prompt, *, output_schema, session, **_):
        task, context, cmd = assigned(prompt)
        write_candidate(session)
        assert "GLOBAL DASHBOARD: " in prompt
        if task["id"] == "task-1":
            return output_schema(
                status="complete",
                summary="private run details",
                global_note="Public hint",
            )
        assert "task-1:1" not in context["discoveries"]
        assert query(cmd, "get", "task-1:1").returncode != 0
        assert "private run details" not in prompt
        if task["turns"] == 1:
            assert "Public hint" not in prompt and "GLOBAL DIGEST:" not in prompt
            pages.append(json.loads(query(cmd, "dashboard").stdout))
            return output_schema(
                status="continue", summary="use another turn", digest_offset=0
            )
        pages.append(
            json.loads(prompt.split("\nGLOBAL DIGEST: ", 1)[1].splitlines()[0])
        )
        return output_schema(status="complete", summary="done")

    params = PARAMS if hierarchical else {"global_digest": True, "max_workers": 1}
    coordinator = FakeAgentDriver(reply="unexpected coordinator")
    result = await run_braid(
        source,
        FakeAgentDriver(reply=execute),
        count=2,
        agents={"coordinator": coordinator},
        params={
            **params,
            "max_turns_per_task": 2,
            "group_count": 2,
            "peer_scope": "off",
        },
    )
    assert not coordinator.prompts
    assert not result["imports"]["group-2"]
    assert "task-1:1" not in result["delivered"]["task-2"]
    assert len(pages) == 2
    for page in pages:
        group = page["groups"]["group-1"]
        assert group["global_note"] == "Public hint"
        assert group["latest"] == "task-1:1"
