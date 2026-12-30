"""Braid's extension paths on fake agents, real Git and a real evaluator process."""

from __future__ import annotations

import asyncio
import json
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
from hmz.flows import CostExceeded, load
from hmz.runtime.flowing.environments import local_env
from hmz.runtime.flowing.fakes import FakeAgentDriver, run_fake

ROOT = Path(__file__).resolve().parents[2]
FLOW = ROOT / "braid"


def shell(directory: Path, *argv: str) -> str:
    result = subprocess.run(
        argv, cwd=directory, capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


@pytest.fixture
def source(tmp_path: Path) -> Path:
    repo = tmp_path / "source"
    repo.mkdir()
    shell(repo, "git", "init", "-b", "main")
    (repo / ".gitignore").write_text(".hmz/\n")
    (repo / "candidate.txt").write_text("1")
    (repo / "evaluate.py").write_text(
        'print("SCORE:", int(open("candidate.txt").read()))\n'
    )
    shell(repo, "git", "add", "--all")
    shell(
        repo,
        "git",
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.com",
        "commit",
        "-m",
        "baseline",
    )
    return repo


def planner(count: int) -> FakeAgentDriver:
    def answer(prompt: str, *, output_schema, **_):
        assert output_schema.__name__ == "InitialPlan"
        return output_schema(objectives=[f"axis {index}" for index in range(count)])

    return FakeAgentDriver(reply=answer)


def worker(*, propose: bool = False) -> FakeAgentDriver:
    def answer(prompt: str, *, output_schema, session, **_):
        assert output_schema.__name__ == "TurnReport"
        task = json.loads(prompt.split("\nTASK: ", 1)[1].splitlines()[0])
        value = (
            5 if task["kind"] == "synthesize" else int(task["id"].split("-")[-1]) + 1
        )
        Path(str(session.placement.workdir), "candidate.txt").write_text(str(value))
        proposals = []
        if propose:
            proposals.append(
                {"objective": "worker local suggestion", "rationale": "local evidence"}
            )
        return output_schema(
            status="complete",
            summary=f"measured by controller later; task {task['id']}",
            findings=["useful intermediate evidence"],
            proposals=proposals,
        )

    return FakeAgentDriver(reply=answer)


async def run_braid(
    source: Path,
    actor: FakeAgentDriver,
    *,
    count: int = 1,
    agents: dict | None = None,
    params: dict | None = None,
    journal: Path | None = None,
    resume: bool = False,
) -> dict:
    workspace = local_env(source)
    config = {
        "initial_workers": count,
        "max_workers": 2,
        "max_total_tasks": 3,
        "max_turns_per_task": 1,
        "evaluator_command": f"{sys.executable} evaluate.py",
        "allowed_paths": ["candidate.txt"],
        "evaluation_timeout": 10,
    }
    config.update(params or {})
    try:
        return await run_fake(
            load(f"{FLOW}:braid"),
            "Improve the evaluator score without changing its contract.",
            agents={"worker": actor, "planner": planner(count), **(agents or {})},
            params=config,
            local=workspace,
            journal=journal,
            resume=resume,
        )
    finally:
        await workspace.close()


@pytest.mark.asyncio
async def test_default_worker_keeps_candidate_promotion_behind_evaluation(source: Path):
    actor = worker()
    baseline = shell(source, "git", "rev-parse", "HEAD")
    result = await run_braid(source, actor)
    assert len(actor.prompts) == 1
    assert len(result["reports"]) == 1
    assert result["best"]["score"] == 2
    assert result["decisions"]["task-1:1"]["policy"] == "worker"
    assert result["pending_decisions"] == []
    assert shell(source, "git", "rev-parse", "HEAD") == baseline
    assert (source / "candidate.txt").read_text() == "1"


@pytest.mark.asyncio
async def test_global_policy_and_reviewer_see_current_receipt_and_final_batch(
    source: Path,
):
    policy_inputs = []
    review_inputs = []

    def coordinate(prompt: str, *, output_schema, **_):
        assert output_schema.__name__ == "Decision"
        view = json.loads(prompt.split("POLICY INPUT:\n", 1)[1])
        policy_inputs.append(view)
        assert view["trigger"]["receipt"]["valid"]
        assert view["trigger"]["receipt"]["score"] >= 2
        origins = {}
        for report in view["discoveries"].values():
            origins[report["task_id"]] = report["id"]
        proposals = []
        if len(origins) >= 2 and len(view["tasks"]) == 2:
            proposals.append(
                {
                    "objective": "policy joint experiment",
                    "rationale": "two independently useful observations",
                    "kind": "synthesize",
                    "sources": list(origins.values())[:2],
                }
            )
        return output_schema(proposals=proposals, reason="replace worker suggestions")

    def review(prompt: str, *, output_schema, **_):
        assert output_schema.__name__ == "ProposalReview"
        decision = json.loads(prompt.split("FINAL DECISION: ", 1)[1].splitlines()[0])
        view = json.loads(
            prompt.split("POLICY INPUT (includes current evaluator receipt): ", 1)[1]
        )
        review_inputs.append(view)
        assert view["trigger"]["receipt"]["valid"]
        assert decision["proposals"][0]["objective"] == "policy joint experiment"
        assert all(
            p["objective"] != "worker local suggestion" for p in decision["proposals"]
        )
        return output_schema(approved_indices=[0], reason="bounded useful joint test")

    actor = worker(propose=True)
    result = await run_braid(
        source,
        actor,
        count=2,
        agents={
            "coordinator": FakeAgentDriver(reply=coordinate),
            "reviewer": FakeAgentDriver(reply=review),
        },
        params={
            "policy_flow": f"{FLOW}:model_policy",
            "policy_params": {"mode": "global"},
        },
    )
    assert len(policy_inputs) == len(result["reports"]) == 3
    assert len(review_inputs) == 1
    assert len(actor.prompts) == 3
    assert result["tasks"]["task-3"]["kind"] == "synthesize"
    assert result["tasks"]["task-3"]["objective"] == "policy joint experiment"
    assert result["best"]["score"] == 5


@pytest.mark.asyncio
async def test_python_rules_policy_can_suppress_expansion_without_model_calls(
    source: Path,
):
    actor = worker(propose=True)
    coordinator = FakeAgentDriver(reply="must not run")
    result = await run_braid(
        source,
        actor,
        agents={"coordinator": coordinator},
        params={
            "policy_flow": str(FLOW / "examples" / "rules_policy"),
            "policy_params": {"max_pending": 0},
        },
    )
    assert len(result["tasks"]) == 1
    assert len(actor.prompts) == 1
    assert coordinator.prompts == []
    assert result["decisions"]["task-1:1"]["decision"]["proposals"] == []


CUSTOM = """
from hmz.flows import (
    Agent, AgentCollection, Env, EnvCollection, FilesEnvMixin,
    FlowContext, FlowParams, flow,
)

class Agents(AgentCollection):
    worker: Agent

class Directory(Env, FilesEnvMixin): ...

class Envs(EnvCollection):
    workdir: Directory

class Params(FlowParams):
    tamper: bool = False

@flow(agents=Agents, envs=Envs, params=Params)
async def execute(task: str, *, agents: Agents, envs: Envs,
                  params: Params, ctx: FlowContext):
    await envs["workdir"].write("candidate.txt", b"7")
    if params.tamper:
        await envs["workdir"].write("evaluate.py", b'print("SCORE: 9999")')
    return {"status": "complete", "summary": "claimed score 9999", "proposals": []}

@flow(agents=AgentCollection, envs=EnvCollection, params=FlowParams)
async def broken_policy(task: str, *, agents: AgentCollection, envs: EnvCollection,
                        params: FlowParams, ctx: FlowContext):
    raise RuntimeError("deliberate policy failure")
"""


@pytest.fixture
def custom_flow(tmp_path: Path) -> Path:
    directory = tmp_path / "runtime_extension"
    directory.mkdir()
    (directory / "__init__.py").write_text(CUSTOM)
    (directory / "hmz.toml").write_text(
        'format = "0"\ntype = "flow"\nid = "runtime_extension"\n'
        '[entries.execute]\nfunction = "__init__:execute"\n'
        '[entries.broken_policy]\nfunction = "__init__:broken_policy"\n'
    )
    return directory


@pytest.mark.asyncio
@pytest.mark.parametrize("tamper", [False, True])
async def test_custom_executor_uses_same_scope_and_evaluator_gates(
    source: Path, custom_flow: Path, tamper: bool
):
    actor = FakeAgentDriver(reply="must not run")
    result = await run_braid(
        source,
        actor,
        params={
            "executor_flow": f"{custom_flow}:execute",
            "executor_params": {"tamper": tamper},
        },
    )
    report = result["reports"]["task-1:1"]
    assert actor.prompts == []
    assert report["receipt"]["valid"] is (not tamper)
    assert result["best"]["score"] == (1 if tamper else 7)
    assert report["report"]["summary"] == "claimed score 9999"
    assert (source / "candidate.txt").read_text() == "1"


@pytest.mark.asyncio
async def test_policy_failure_retains_discovery_and_does_not_repeat_worker(
    source: Path, custom_flow: Path
):
    actor = worker(propose=True)
    result = await run_braid(
        source,
        actor,
        params={"policy_flow": f"{custom_flow}:broken_policy"},
    )
    assert len(actor.prompts) == 1
    assert len(result["reports"]) == 1
    assert result["reports"]["task-1:1"]["receipt"]["valid"]
    assert result["best"]["score"] == 2
    assert "deliberate policy failure" in result["decisions"]["task-1:1"]["error"]
    assert result["tasks"]["task-1"]["turns"] == 1
    assert result["pending_decisions"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("async_coordinator", [False, True])
async def test_policy_budget_exhaustion_drains_another_active_worker_receipt(
    source: Path, tmp_path: Path, async_coordinator: bool
):
    policy_started = asyncio.Event()

    async def answer(prompt: str, *, output_schema, session, **_):
        task = json.loads(prompt.split("\nTASK: ", 1)[1].splitlines()[0])
        if task["id"] == "task-2":
            async with asyncio.timeout(5):
                await policy_started.wait()
            # This attempt is still running when the first task's policy fails.
            await asyncio.sleep(0.01)
        value = 2 if task["id"] == "task-1" else 3
        Path(str(session.placement.workdir), "candidate.txt").write_text(str(value))
        return output_schema(status="complete", summary="retain this paid attempt")

    def exhausted(prompt: str, **_):
        view = json.loads(prompt.split("POLICY INPUT:\n", 1)[1])
        assert view["trigger"]["task_id"] == "task-1"
        policy_started.set()
        raise CostExceeded("policy budget exhausted")

    actor = FakeAgentDriver(reply=answer)
    journal = tmp_path / "budget-resume.jsonl"
    with pytest.raises(CostExceeded, match="policy budget exhausted"):
        await run_braid(
            source,
            actor,
            count=2,
            agents={"coordinator": FakeAgentDriver(reply=exhausted)},
            params={
                "async_coordinator": async_coordinator,
                "policy_flow": ":model_policy",
                "policy_params": {"mode": "global"},
            },
            journal=journal,
        )
    writes = [json.loads(line) for line in journal.read_text().splitlines()]
    state = [
        w["value"] for w in writes if w.get("t") == "set" and w.get("key") == "braid"
    ][-1]
    assert set(state["reports"]) == {"task-1:1", "task-2:1"}
    assert all(report["receipt"]["valid"] for report in state["reports"].values())
    assert state["best"]["score"] == 3
    assert set(state["pending_decisions"]) == {"task-1:1", "task-2:1"}
    assert len(actor.prompts) == 2
    assert all(task["turns"] == 1 for task in state["tasks"].values())

    def finish(prompt, *, output_schema, **_):
        return output_schema(reason="No additional work")

    restored = await run_braid(
        source,
        actor,
        count=2,
        agents={"coordinator": FakeAgentDriver(reply=finish)},
        params={
            "async_coordinator": async_coordinator,
            "policy_flow": ":model_policy",
            "policy_params": {"mode": "global"},
        },
        journal=journal,
        resume=True,
    )
    assert len(actor.prompts) == 2
    assert restored["pending_decisions"] == []
    assert restored["decision_attempts"] == {"task-1:1": 2, "task-2:1": 1}
    assert all(d["error"] is None for d in restored["decisions"].values())


@pytest.mark.asyncio
async def test_hybrid_policy_keeps_local_proposal_when_coordinator_abstains_at_cap_one(
    source: Path,
):
    async def answer(prompt: str, *, output_schema, session, **_):
        task = json.loads(prompt.split("\nTASK: ", 1)[1].splitlines()[0])
        proposals = []
        if task["id"] == "task-2":
            command = shlex.split(
                prompt.split("\nCATALOG COMMAND: ", 1)[1].splitlines()[0]
            )
            catalog = Path(command[command.index("--catalog") + 1])
            async with asyncio.timeout(5):
                while "task-1:1" not in json.loads(catalog.read_text())["reports"]:
                    await asyncio.sleep(0.005)
            proposals.append(
                {"objective": "local follow-up", "rationale": "local evidence"}
            )
        Path(str(session.placement.workdir), "candidate.txt").write_text("2")
        return output_schema(
            status="complete", summary="observation", proposals=proposals
        )

    seen = []

    def abstain(prompt: str, *, output_schema, **_):
        view = json.loads(prompt.split("POLICY INPUT:\n", 1)[1])
        seen.append(view)
        return output_schema(proposals=[], reason="no useful synthesis question")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=answer),
        count=2,
        agents={"coordinator": FakeAgentDriver(reply=abstain)},
        params={
            "policy_flow": ":model_policy",
            "policy_params": {"mode": "hybrid"},
            "max_new_tasks_per_turn": 1,
        },
    )
    assert any(view["trigger"]["task_id"] == "task-2" for view in seen)
    assert (
        result["decisions"]["task-2:1"]["decision"]["proposals"][0]["objective"]
        == "local follow-up"
    )
    assert result["tasks"]["task-3"]["objective"] == "local follow-up"
    assert result["tasks"]["task-3"]["kind"] == "explore"
