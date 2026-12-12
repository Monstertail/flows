"""Exercise compatible subflow contracts through the real HMZ fake runtime."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_adapters import invoke_executor, invoke_policy
from braid_state import (
    Discovery,
    Limits,
    PolicyInput,
    Task,
    TurnReport,
)
from hmz.flows import (
    Agent,
    AgentCollection,
    Budget,
    CapabilityMissing,
    Env,
    EnvCollection,
    FilesEnvMixin,
    FlowContext,
    FlowParams,
    flow,
)
from hmz.runtime.flowing.environments import local_env
from hmz.runtime.flowing.fakes import (
    FakeAgentDriver,
    run_fake,
)
from pydantic import Field, ValidationError


class Workdir(Env, FilesEnvMixin): ...


class Agents(AgentCollection):
    worker: Agent


class Envs(EnvCollection):
    left: Workdir
    right: Workdir


class Params(FlowParams):
    child: str
    child_params: dict = Field(default_factory=dict)
    concurrent: bool = False
    policy: bool = False


def policy_input() -> PolicyInput:
    task = Task(
        id="task-1",
        objective="probe",
        kind="explore",
        base="base",
        checkpoint="base",
        key="key",
        status="running",
        turns=1,
    )
    report = Discovery(
        id="task-1:1",
        task_id=task.id,
        generation=1,
        commit="candidate",
        report=TurnReport(status="complete", summary="observation"),
    )
    return PolicyInput(
        objective="root objective",
        trigger=report,
        tasks={task.id: task},
        discoveries={report.id: report},
        limits=Limits(initial_workers=1),
        catalog_path="/catalog/search.json",
    )


@flow(agents=Agents, envs=Envs, params=Params)
async def adapter_parent(
    task: str, *, agents: Agents, envs: Envs, params: Params, ctx: FlowContext
):
    if params.policy:
        payload = policy_input()
        decision = await invoke_policy(
            params.child,
            payload,
            coordinator=agents["worker"],
            workspace=envs["left"],
            params=params.child_params,
            budget=Budget(output_tokens=7),
        )
        return decision, payload

    async def execute(side: str):
        return await invoke_executor(
            params.child,
            side,
            worker=agents["worker"],
            workdir=envs[side],
            params=params.child_params,
            budget=Budget(output_tokens=7),
        )

    if params.concurrent:
        return await asyncio.gather(execute("left"), execute("right"))
    return await execute("left")


CHILD = """
import asyncio
import json

from braid_state import TurnReport
from hmz.flows import (
    Agent, AgentCollection, Env, EnvCollection, FilesEnvMixin,
    FlowContext, FlowParams, GoalCommandAgentMixin, current_env, flow,
)

class Worker(AgentCollection):
    worker: Agent

class Coordinator(AgentCollection):
    coordinator: Agent

class Workdir(Env, FilesEnvMixin): ...

class ExecutorEnvs(EnvCollection):
    workdir: Workdir

class PolicyEnvs(EnvCollection):
    workspace: Workdir

class Params(FlowParams):
    marker: str = "passed"
    output: str = "mapping"

@flow(agents=Worker, envs=ExecutorEnvs, params=Params)
async def executor(task: str, *, agents: Worker, envs: ExecutorEnvs,
                   params: Params, ctx: FlowContext):
    assert current_env().workdir == envs["workdir"].workdir
    await envs["workdir"].write("result.txt", f"{task}:{params.marker}".encode())
    await asyncio.sleep(0)
    actor = agents["worker"]
    await actor.run(task, session=await actor.spawn())
    if params.output == "text":
        return "Looks successful"
    if params.output == "invalid":
        return {"summary": "No status"}
    result = TurnReport(status="complete", summary=f"{task}:{params.marker}",
                        findings=[f"budget={ctx.budget.output_tokens}"])
    return result if params.output == "model" else result.model_dump(mode="json")

@flow(agents=Coordinator, envs=PolicyEnvs, params=Params)
async def policy(task: str, *, agents: Coordinator, envs: PolicyEnvs,
                 params: Params, ctx: FlowContext):
    assert current_env().workdir == envs["workspace"].workdir
    data = json.loads(task)
    before = data["objective"]
    data["objective"] = "mutated child copy"
    if params.output == "invalid":
        return {"status": "complete"}
    return {"proposals": [], "reason": f"{before}:{params.marker}"}

class GoalWorker(Agent, GoalCommandAgentMixin): ...

class NeedsGoal(AgentCollection):
    worker: GoalWorker

@flow(agents=NeedsGoal, envs=ExecutorEnvs, params=Params)
async def needs_goal(task: str, *, agents: NeedsGoal, envs: ExecutorEnvs,
                     params: Params, ctx: FlowContext):
    raise AssertionError("The undeclared capability must fail before executing")

class WrongEnvs(EnvCollection):
    workspace: Workdir

@flow(agents=Worker, envs=WrongEnvs, params=Params)
async def misnamed(task: str, *, agents: Worker, envs: WrongEnvs,
                  params: Params, ctx: FlowContext):
    raise AssertionError("A misnamed environment must be rejected before execution")
"""


@pytest.fixture
def child(tmp_path: Path) -> Path:
    directory = tmp_path / "adapter_child"
    directory.mkdir()
    (directory / "__init__.py").write_text(CHILD)
    (directory / "hmz.toml").write_text(
        'format = "0"\ntype = "flow"\nid = "adapter_child"\n'
        '[entries.executor]\nfunction = "__init__:executor"\n'
        '[entries.policy]\nfunction = "__init__:policy"\n'
        '[entries.needs_goal]\nfunction = "__init__:needs_goal"\n'
        '[entries.misnamed]\nfunction = "__init__:misnamed"\n'
    )
    return directory


@pytest.mark.asyncio
async def test_executor_subflows_keep_real_workdirs_and_default_context_isolated(
    child: Path, tmp_path: Path
) -> None:
    paths = [tmp_path / side for side in ("left", "right")]
    for path in paths:
        path.mkdir()
    drivers = [local_env(path) for path in paths]
    actor = FakeAgentDriver(reply="worked")
    try:
        results = await run_fake(
            adapter_parent,
            agents={"worker": actor},
            envs=dict(zip(("left", "right"), drivers, strict=True)),
            params={
                "child": f"{child}:executor",
                "child_params": {"marker": "configured"},
                "concurrent": True,
            },
        )
    finally:
        for driver in drivers:
            await driver.close()
    assert [result.summary for result in results] == [
        "left:configured",
        "right:configured",
    ]
    assert [path.joinpath("result.txt").read_text() for path in paths] == [
        "left:configured",
        "right:configured",
    ]
    assert {str(session.placement.workdir) for session in actor.sessions} == {
        str(path) for path in paths
    }
    assert all(result.findings == ["budget=7"] for result in results)
    assert actor.live == 0


@pytest.mark.asyncio
async def test_executor_accepts_child_pydantic_model(child: Path) -> None:
    result = await run_fake(
        adapter_parent,
        params={"child": f"{child}:executor", "child_params": {"output": "model"}},
    )
    assert isinstance(result, TurnReport)
    assert result.summary == "left:passed"


@pytest.mark.asyncio
async def test_executor_rejects_an_unbound_environment_role(child: Path) -> None:
    with pytest.raises(ValueError, match="environment roles"):
        await run_fake(adapter_parent, params={"child": f"{child}:misnamed"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "output,error", [("text", TypeError), ("invalid", ValidationError)]
)
async def test_executor_rejects_unstructured_or_invalid_results(
    child: Path, output: str, error: type[Exception]
) -> None:
    with pytest.raises(error):
        await run_fake(
            adapter_parent,
            params={"child": f"{child}:executor", "child_params": {"output": output}},
        )


@pytest.mark.asyncio
async def test_child_cannot_gain_an_undeclared_agent_capability(child: Path) -> None:
    actor = FakeAgentDriver(reply="must not run")
    with pytest.raises(CapabilityMissing):
        await run_fake(
            adapter_parent,
            agents={"worker": actor},
            params={"child": f"{child}:needs_goal"},
        )
    assert actor.prompts == []


@pytest.mark.asyncio
async def test_python_policy_gets_json_snapshot_and_configuration(child: Path) -> None:
    actor = FakeAgentDriver(reply="must not run")
    decision, original = await run_fake(
        adapter_parent,
        agents={"worker": actor},
        params={
            "child": f"{child}:policy",
            "policy": True,
            "child_params": {"marker": "python policy"},
        },
    )
    assert decision.reason == "root objective:python policy"
    assert original.objective == "root objective"
    assert actor.prompts == []


@pytest.mark.asyncio
async def test_policy_rejects_non_decision_output(child: Path) -> None:
    with pytest.raises(ValidationError):
        await run_fake(
            adapter_parent,
            params={
                "child": f"{child}:policy",
                "policy": True,
                "child_params": {"output": "invalid"},
            },
        )
