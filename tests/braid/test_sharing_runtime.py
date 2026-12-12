"""Shared evidence through actual HMZ flow boundaries, Git and the catalog CLI."""

from __future__ import annotations

import asyncio
import hashlib
import json
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
from hmz.flows import load
from hmz.runtime.flowing.environments import local_env
from hmz.runtime.flowing.fakes import FakeAgentDriver, run_fake

FLOW = Path(__file__).resolve().parents[2] / "braid"


def shell(directory: Path, *argv: str) -> str:
    return subprocess.run(
        argv, cwd=directory, capture_output=True, text=True, check=True
    ).stdout.strip()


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


async def run_search(
    source: Path, actor: FakeAgentDriver, *, entry=None, **params
) -> dict:
    def plan(_prompt, *, output_schema, **_):
        return output_schema(objectives=["establish a reusable packing observation"])

    workspace = local_env(source)
    config = {
        "initial_workers": 1,
        "max_workers": 1,
        "max_total_tasks": 4,
        "max_turns_per_task": 2,
        "report_context": 1,
        "context_max_bytes": 8192,
        "policy_context_bytes": 16384,
        "evaluator_command": f"{sys.executable} evaluate.py",
        "allowed_paths": ["candidate.txt"],
        "evaluation_timeout": 10,
        **params,
    }
    try:
        return await run_fake(
            entry if entry is not None else load(f"{FLOW}:braid"),
            "Improve the score while preserving the evaluator contract.",
            agents={"worker": actor, "planner": FakeAgentDriver(reply=plan)},
            params=config,
            local=workspace,
        )
    finally:
        await workspace.close()


def inputs(prompt: str) -> tuple[dict, dict, list[str], bytes]:
    task = json.loads(prompt.split("\nTASK: ", 1)[1].splitlines()[0])
    shared_text = prompt.split("\nSHARED CONTEXT: ", 1)[1].splitlines()[0]
    shared = json.loads(shared_text)
    command = shlex.split(prompt.split("\nCATALOG COMMAND: ", 1)[1].splitlines()[0])
    catalog = Path(command[command.index("--catalog") + 1])
    saved = (catalog.parent / f"context-{task['id']}-{task['turns']}.json").read_bytes()
    assert saved == shared_text.encode()
    assert len(saved) <= 8192
    return task, shared, command, saved


def candidate(session, value: int) -> None:
    Path(str(session.placement.workdir), "candidate.txt").write_text(str(value))


def proposal(objective: str, source_id: str) -> dict:
    return {
        "objective": objective,
        "rationale": "A concrete follow-up to the reported observation.",
        "sources": [source_id],
    }


@pytest.mark.asyncio
async def test_continuation_and_child_pin_evidence_after_intervening_reports(
    source: Path,
):
    seen = {}
    payloads = {}

    def answer(prompt, *, output_schema, session, **_):
        task, shared, _command, saved = inputs(prompt)
        ident = f"{task['id']}:{task['turns']}"
        seen[ident] = shared
        payloads[ident] = saved
        candidate(session, 2 + task["turns"])
        followups = []
        status = "complete"
        if ident == "task-1:1":
            followups = [
                proposal("packing alignment", ident),
                proposal("unrelated telemetry cleanup", ident),
            ]
        elif ident == "task-2:1":
            status = "continue"
            followups = [proposal("joint packing follow-up", ident)]
        return output_schema(
            status=status,
            summary=f"Observation from {ident}",
            findings=["Retain the exact experiment conditions."],
            proposals=followups,
        )

    result = await run_search(source, FakeAgentDriver(reply=answer))
    assert list(seen) == ["task-1:1", "task-2:1", "task-3:1", "task-2:2", "task-4:1"]
    # The latest global report before continuation is from task 3; before child
    # execution it is task 2's second report. The older record is still pinned.
    assert "task-2:1" in seen["task-2:2"]["discoveries"]
    assert "task-2:1" in seen["task-4:1"]["discoveries"]
    assert result["tasks"]["task-4"]["sources"] == ["task-2:1"]
    for ident, saved in payloads.items():
        record = result["context_records"][ident]
        assert record["acknowledged"]
        assert record["payload_bytes"] == len(saved)
        assert record["digest"] == hashlib.sha256(saved).hexdigest()
        assert record["report_ids"] == list(seen[ident]["discoveries"])


@pytest.mark.asyncio
async def test_worker_searches_old_negative_evidence_and_expands_it_without_mutation(
    source: Path,
):
    long_finding = "packing 条件与原始观察。" * 3000 + "LAST_OBSERVATION"
    lookup = {}

    def cli(command: list[str], *arguments: str) -> dict:
        completed = subprocess.run(
            [*command, *arguments], capture_output=True, check=True, text=True
        )
        assert len(completed.stdout.encode()) <= 8192
        return json.loads(completed.stdout)

    def answer(prompt, *, output_schema, session, **_):
        task, shared, command, _saved = inputs(prompt)
        number = int(task["id"].split("-")[-1])
        ident = f"{task['id']}:{task['turns']}"
        candidate(session, 0 if number == 1 else number + 1)
        if number == 4:
            catalog = Path(command[command.index("--catalog") + 1])
            before = catalog.read_bytes()
            all_records = json.loads(before)["reports"]
            lookup["context"] = shared
            found = cli(
                command,
                "search",
                "--query",
                "packing",
                "--scope",
                "hardware=MI355X",
                "--require-scope",
            )
            assert "task-1:1" in found["discoveries"]
            first = cli(command, "get", "task-1:1")
            assert first["excerpt"]
            assert first["discovery"]["commit"] == all_records["task-1:1"]["commit"]
            pages = []
            offset = 0
            while offset is not None:
                page = cli(
                    command,
                    "read",
                    "task-1:1",
                    "--offset",
                    str(offset),
                    "--length",
                    "4096",
                )
                pages.append(page["text"])
                offset = page["next_offset"]
            expanded = json.loads("".join(pages))
            assert expanded == all_records["task-1:1"]
            assert expanded["report"]["findings"] == [long_finding]
            assert expanded["receipt"]["score"] == 0
            assert catalog.read_bytes() == before
            lookup["old_commit"] = expanded["commit"]
            return output_schema(
                status="complete",
                summary="Used the old packing observation; let the evaluator judge this candidate.",
                used_sources=["task-1:1", "missing:99"],
                scope={"hardware": "MI355X"},
            )
        objectives = {
            1: "telemetry cleanup",
            2: "documentation housekeeping",
            3: "packing alignment experiment",
        }
        return output_schema(
            status="complete",
            summary="packing observation" if number == 1 else "unrelated housekeeping",
            findings=[long_finding] if number == 1 else [],
            proposals=[proposal(objectives[number], ident)],
            scope={"hardware": "MI355X"},
            evidence_refs=["candidate.txt"],
        )

    result = await run_search(
        source,
        FakeAgentDriver(reply=answer),
        context_scope={"hardware": "MI355X"},
        max_new_tasks_per_turn=1,
    )
    assert "task-1:1" in lookup["context"]["discoveries"]
    assert result["best"]["score"] == 5
    assert shell(source, "git", "show", f"{lookup['old_commit']}:candidate.txt") == "0"
    last = result["reports"]["task-4:1"]
    assert last["report"]["used_sources"] == ["task-1:1", "missing:99"]
    assert last["references"]["used_sources"] == ["task-1:1"]
    assert last["receipt"]["score"] == 5
    assert any(
        event["kind"] == "invalid_discovery_reference"
        and event["source"] == "missing:99"
        for event in result["events"]
    )


@pytest.mark.asyncio
async def test_failed_worker_redelivers_cards_without_acknowledging_failed_attempt(
    source: Path,
):
    offered = {}

    def answer(prompt, *, output_schema, session, **_):
        task, shared, _command, _saved = inputs(prompt)
        ident = f"{task['id']}:{task['turns']}"
        offered[ident] = set(shared["discoveries"])
        if ident == "task-2:1":
            raise RuntimeError("worker interrupted after receiving evidence")
        candidate(session, 3)
        return output_schema(
            status="complete",
            summary="bounded successful work",
            proposals=[proposal("follow-up packing", ident)]
            if task["id"] == "task-1"
            else [],
        )

    result = await run_search(source, FakeAgentDriver(reply=answer), max_total_tasks=2)
    assert offered["task-2:1"] == offered["task-2:2"] == {"task-1:1"}
    assert not result["context_records"]["task-2:1"]["acknowledged"]
    assert result["context_records"]["task-2:2"]["acknowledged"]
    assert result["delivered"]["task-2"] == ["task-1:1"]
    assert "task-2:1" not in result["reports"]
    assert result["reports"]["task-2:2"]["receipt"]["valid"]


@pytest.mark.asyncio
async def test_policy_failure_preserves_successful_delivery_and_candidate(
    source: Path,
    tmp_path: Path,
):
    custom = tmp_path / "fail_after_seed"
    custom.mkdir()
    (custom / "hmz.toml").write_text(
        'format = "0"\ntype = "flow"\nid = "fail_after_seed"\n'
        '[entries.decide]\nfunction = "__init__:decide"\n'
    )
    (custom / "__init__.py").write_text(
        "import json\n"
        "from hmz.flows import AgentCollection, EnvCollection, FlowContext, FlowParams, flow\n"
        "@flow(agents=AgentCollection, envs=EnvCollection, params=FlowParams)\n"
        "async def decide(task: str, *, agents: AgentCollection, envs: EnvCollection, "
        "params: FlowParams, ctx: FlowContext):\n"
        "    view = json.loads(task)\n"
        "    if view['trigger']['id'] != 'task-1:1':\n"
        "        raise RuntimeError('policy backend unreachable')\n"
        "    return {'proposals': view['trigger']['report']['proposals'], 'reason': 'continue seed'}\n"
    )

    def answer(prompt, *, output_schema, session, **_):
        task, _shared, _command, _saved = inputs(prompt)
        ident = f"{task['id']}:{task['turns']}"
        candidate(session, 3)
        return output_schema(
            status="complete",
            summary="completed work",
            proposals=[proposal("use shared packing evidence", ident)]
            if task["id"] == "task-1"
            else [],
        )

    actor = FakeAgentDriver(reply=answer)
    result = await run_search(
        source, actor, max_total_tasks=2, policy_flow=f"{custom}:decide"
    )
    assert len(actor.prompts) == 2
    assert result["context_records"]["task-2:1"]["acknowledged"]
    assert result["delivered"]["task-2"] == ["task-1:1"]
    assert result["reports"]["task-2:1"]["receipt"]["valid"]
    assert result["best"]["score"] == 3
    assert "policy backend unreachable" in result["decisions"]["task-2:1"]["error"]
    assert result["pending_decisions"] == []


@pytest.mark.asyncio
async def test_context_failure_blocks_one_task_without_cancelling_active_work(
    source: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    entry = load(f"{FLOW}:braid")
    namespace = entry.fn.__globals__
    original = namespace["build_context"]
    running = asyncio.Event()
    blocked = asyncio.Event()
    failures = []

    def fail_one_context(catalog, **kwargs):
        if kwargs["query"] == "unbuildable context":
            assert running.is_set()
            failures.append(kwargs["exclude_task"])
            blocked.set()
            raise ValueError("deliberate context capacity failure")
        return original(catalog, **kwargs)

    monkeypatch.setitem(namespace, "build_context", fail_one_context)

    def plan(_prompt, *, output_schema, **_):
        return output_schema(
            objectives=["retain active work", "propose a new experiment"]
        )

    async def answer(prompt, *, output_schema, session, **_):
        task, _shared, _command, _saved = inputs(prompt)
        if task["id"] == "task-1":
            running.set()
            await asyncio.wait_for(blocked.wait(), timeout=5)
            candidate(session, 7)
            return output_schema(status="complete", summary="active work survived")
        assert task["id"] == "task-2"
        await asyncio.wait_for(running.wait(), timeout=5)
        candidate(session, 3)
        return output_schema(
            status="complete",
            summary="a bounded follow-up is ready",
            proposals=[proposal("unbuildable context", "task-2:1")],
        )

    actor = FakeAgentDriver(reply=answer)
    workspace = local_env(source)
    try:
        result = await run_fake(
            entry,
            "Improve the independently evaluated score.",
            agents={"worker": actor, "planner": FakeAgentDriver(reply=plan)},
            params={
                "initial_workers": 2,
                "max_workers": 2,
                "max_total_tasks": 3,
                "max_turns_per_task": 3,
                "report_context": 1,
                "context_max_bytes": 8192,
                "evaluator_command": f"{sys.executable} evaluate.py",
                "allowed_paths": ["candidate.txt"],
                "evaluation_timeout": 10,
            },
            local=workspace,
        )
    finally:
        await workspace.close()
    assert failures == ["task-3"]
    assert len(actor.prompts) == 2
    assert result["tasks"]["task-3"]["status"] == "blocked"
    assert result["tasks"]["task-3"]["turns"] == 1
    assert "task-3:1" not in result["reports"]
    assert result["reports"]["task-1:1"]["receipt"]["valid"]
    assert result["reports"]["task-1:1"]["receipt"]["score"] == 7
    assert result["best"]["score"] == 7


@pytest.mark.asyncio
async def test_context_failure_with_no_active_worker_continues_other_queued_work(
    source: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    entry = load(f"{FLOW}:braid")
    namespace = entry.fn.__globals__
    original = namespace["build_context"]
    failures = []

    def fail_one_context(catalog, **kwargs):
        if kwargs["query"] == "unbuildable context":
            failures.append(kwargs["exclude_task"])
            raise ValueError("deliberate context capacity failure")
        return original(catalog, **kwargs)

    monkeypatch.setitem(namespace, "build_context", fail_one_context)

    def answer(prompt, *, output_schema, session, **_):
        task, _shared, _command, _saved = inputs(prompt)
        if task["id"] == "task-1":
            candidate(session, 2)
            return output_schema(
                status="complete",
                summary="two follow-up experiments",
                proposals=[
                    proposal("unbuildable context", "task-1:1"),
                    proposal("useful remaining work", "task-1:1"),
                ],
            )
        assert task["id"] == "task-3"
        candidate(session, 6)
        return output_schema(
            status="complete", summary="queued work ran after the block"
        )

    actor = FakeAgentDriver(reply=answer)
    result = await run_search(source, actor, entry=entry, max_total_tasks=3)
    assert failures == ["task-2"]
    assert len(actor.prompts) == 2
    assert result["tasks"]["task-2"]["status"] == "blocked"
    assert result["tasks"]["task-2"]["turns"] == 1
    assert result["tasks"]["task-3"]["status"] == "complete"
    assert result["reports"]["task-3:1"]["receipt"]["valid"]
    assert result["best"]["score"] == 6
    assert result["ready"] == []
