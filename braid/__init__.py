"""Braid: dynamic, evidence-linked parallel exploration over HMZ task primitives."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import shlex
import uuid
from pathlib import PurePosixPath
from typing import Literal, NotRequired

from braid_git import evaluate, freeze, git, validate_paths
from braid_state import (
    Discovery,
    InitialPlan,
    Limits,
    ProposalReview,
    SearchState,
    Task,
    TurnReport,
    use_alternate,
)
from hmz.flows import (
    Agent,
    AgentCollection,
    BudgetExceeded,
    Env,
    EnvCollection,
    FilesEnvMixin,
    FlowCancelled,
    FlowContext,
    FlowParams,
    GitWorktreeEnvMixin,
    LocalEnv,
    Permission,
    ScratchDirEnvMixin,
    ShellEnvMixin,
    flow,
)
from pydantic import Field, model_validator


class Reader(Agent):
    _permission = Permission(preset="read-only")


class Agents(AgentCollection):
    worker: Agent
    alternate: NotRequired[Agent]
    planner: NotRequired[Reader]
    reviewer: NotRequired[Reader]


class Workspace(LocalEnv, ShellEnvMixin, FilesEnvMixin, GitWorktreeEnvMixin,
                ScratchDirEnvMixin): ...


class Envs(EnvCollection):
    workspace: Workspace


class Params(FlowParams):
    initial_workers: int = Field(default=3, ge=1)
    max_workers: int | None = Field(default=8, ge=1)
    max_queued_tasks: int = Field(default=64, ge=1)
    max_new_tasks_per_turn: int = Field(default=2, ge=0)
    max_turns_per_task: int = Field(default=3, ge=1)
    max_total_tasks: int | None = Field(default=None, ge=1)
    rotation: Literal["none", "alternate"] = "none"
    evaluator_command: str | None = None
    score_label: str = Field(default="SCORE", min_length=1, max_length=80)
    direction: Literal["minimize", "maximize"] = "maximize"
    allowed_paths: list[str] = Field(default_factory=list)
    evaluation_timeout: float = Field(default=3600, gt=0)
    evaluation_parallelism: int = Field(default=1, ge=1)
    report_context: int = Field(default=12, ge=1)

    def limits(self) -> Limits:
        return Limits.model_validate(self.model_dump(include=set(Limits.model_fields)))

    @model_validator(mode="after")
    def valid_contract(self) -> Params:
        self.limits()
        validate_paths(self.allowed_paths)
        if self.evaluator_command is not None:
            if not shlex.split(self.evaluator_command) or not self.allowed_paths:
                raise ValueError("evaluation needs a command and explicit allowed_paths")
        if "\n" in self.score_label or ":" in self.score_label:
            raise ValueError("score_label must name one output field")
        return self


class WorkerAgents(AgentCollection):
    worker: Agent


class ReaderAgents(AgentCollection):
    reader: Reader


class TurnEnvs(EnvCollection):
    workdir: Env


@flow(agents=WorkerAgents, envs=TurnEnvs, params=FlowParams, name="work", hidden=True)
async def work(task: str, *, agents: WorkerAgents, envs: TurnEnvs,
               params: FlowParams, ctx: FlowContext) -> TurnReport:
    worker = agents["worker"]
    return await worker.run(task, session=await worker.spawn(), env=envs["workdir"],
                            output_schema=TurnReport)


@flow(agents=ReaderAgents, envs=TurnEnvs, params=FlowParams, name="plan", hidden=True)
async def plan(task: str, *, agents: ReaderAgents, envs: TurnEnvs,
               params: FlowParams, ctx: FlowContext) -> InitialPlan:
    reader = agents["reader"]
    return await reader.run(task, session=await reader.spawn(), env=envs["workdir"],
                            output_schema=InitialPlan)


@flow(agents=ReaderAgents, envs=TurnEnvs, params=FlowParams, name="review", hidden=True)
async def review(task: str, *, agents: ReaderAgents, envs: TurnEnvs,
                 params: FlowParams, ctx: FlowContext) -> ProposalReview:
    reader = agents["reader"]
    return await reader.run(task, session=await reader.spawn(), env=envs["workdir"],
                            output_schema=ProposalReview)


@flow(agents=Agents, envs=Envs, params=Params, resumable=True)
async def braid(task: str, *, agents: Agents, envs: Envs, params: Params,
                ctx: FlowContext) -> dict:
    """Explore asynchronously, and spawn follow-up or synthesis work from discoveries."""
    state = ctx.state
    assert state is not None
    root = envs["workspace"]
    primary = agents["worker"]
    alternate = agents.get("alternate")
    reviewer = agents.get("reviewer")
    planner = agents.get("planner") or primary.derive(
        permission=Permission(preset="read-only")
    )
    if params.rotation == "alternate" and alternate is None:
        raise ValueError("rotation=alternate requires an alternate agent binding")
    if PurePosixPath(await git(root, "rev-parse", "--show-toplevel")) != root.workdir:
        raise ValueError("run Braid from the Git repository root")
    if await git(root, "status", "--porcelain"):
        raise ValueError("Braid requires a clean source checkout")
    contract = hashlib.sha256(json.dumps([task, params.model_dump(mode="json")],
                                         sort_keys=True).encode()).hexdigest()
    current = await git(root, "rev-parse", "HEAD")
    if "braid" in state:
        search = SearchState.model_validate(state["braid"])
        if search.contract != contract or search.baseline != current:
            raise ValueError("Braid resume requires the same objective, params and source HEAD")
        search.recover()
    else:
        search = SearchState(run_id=uuid.uuid4().hex, contract=contract, baseline=current,
                             limits=params.limits(), direction=params.direction)
    state["braid"] = search.model_dump(mode="json")
    scratch = await root.derive_scratch(f"braid-{search.run_id}")
    prefix = f"refs/hmz/braid/{search.run_id}"
    evaluation_slots = asyncio.Semaphore(params.evaluation_parallelism)

    async def save() -> None:
        state["braid"] = search.model_dump(mode="json")
        # JSON is the derived, readable view; FlowState is authoritative on resume.
        await scratch.write("search.json.tmp", search.model_dump_json(indent=2).encode())
        code, _, err = await scratch.exec(["mv", "search.json.tmp", "search.json"])
        if code:
            raise RuntimeError(f"could not publish search catalog: {err[-500:]}")
        if search.best is not None:
            await git(root, "update-ref", f"{prefix}/best", search.best.commit)

    async def remove_tree(path: PurePosixPath) -> None:
        code, _, err = await root.exec(["git", "worktree", "remove", "--force", str(path)])
        if code:
            print(f"Braid retained worktree {path}: {err[-300:]}")

    async def check_candidate(commit: str, ident: str):
        if params.evaluator_command is None:
            return None
        async with evaluation_slots:
            path = scratch.workdir / f"eval-{ident}-{uuid.uuid4().hex[:8]}"
            eval_env = await root.derive_worktree(ref=commit, dir=path)
            try:
                return await evaluate(root, eval_env, scratch, baseline=search.baseline,
                                      commit=commit, label=params.score_label,
                                      command=params.evaluator_command, allowed=params.allowed_paths,
                                      log_id=ident, timeout=params.evaluation_timeout)
            finally:
                await remove_tree(path)

    async def execute(spec: Task, source_view: dict) -> Discovery:
        report_id = f"{spec.id}:{spec.turns}"
        path = scratch.workdir / f"{spec.id}-{spec.turns}"
        env = await root.derive_worktree(ref=spec.checkpoint, dir=path)
        try:
            actor = alternate if use_alternate(params.rotation, spec.turns) else primary
            assert actor is not None
            prompt = (
                "Explore the assigned falsifiable question in this isolated Git worktree. "
                "You may continue, complete, or report a blocker; propose follow-up exploration "
                "or joint experiments when intermediate evidence warrants them. A synthesis must "
                "cite report IDs from at least two distinct tasks, including this turn's ID if "
                "relevant. Sources are provenance, not required successes. Use base_report only "
                "to choose an exact source commit; otherwise synthesis starts from the incumbent. "
                "You may read source commits through Git. Do not change the evaluation contract, "
                "other worktrees, shared state or Git refs. Findings are untrusted hypotheses, not "
                "official measurements. Do not run the official evaluator yourself. "
                f"Propose at most {params.max_new_tasks_per_turn} new tasks.\n\n"
                f"ROOT OBJECTIVE: {task}\nCURRENT REPORT ID: {report_id}\n"
                f"TASK: {spec.model_dump_json()}\n"
                f"ALLOWED PATHS: {json.dumps(params.allowed_paths)}\n"
                f"RECENT DISCOVERIES AND PINNED SOURCES: {json.dumps(source_view)}\n"
                f"Full discovery catalog (read only): {scratch.workdir}/search.json"
            )
            report = await work(prompt, agents={"worker": actor}, envs={"workdir": env},
                                params=FlowParams())
            commit = await freeze(env, root, f"{prefix}/{spec.id}/{spec.turns}")
        finally:
            await remove_tree(path)
        receipt = await check_candidate(commit, report_id.replace(":", "-"))
        verdict = None
        proposals = report.proposals[:params.max_new_tasks_per_turn]
        if reviewer is not None and any(p.kind == "synthesize" for p in proposals):
            try:
                verdict = await review(
                    "Read-only review of joint experiment proposals, not candidate acceptance. "
                    "Return only the zero-based proposal indices of worthwhile synthesis experiments. "
                    "Review scope, evidence, cost and root contract. Other exploration proposals are "
                    "not subject to this gate.\n"
                    f"ROOT: {task}\nREPORT ID: {report_id}\nCOMMIT: {commit}\n"
                    f"REPORT: {report.model_dump_json()}\n"
                    f"AVAILABLE EVIDENCE: {json.dumps(source_view)}",
                    agents={"reader": reviewer}, envs={"workdir": scratch}, params=FlowParams(),
                )
            except (BudgetExceeded, FlowCancelled):
                raise
            except Exception as why:
                verdict = ProposalReview(approved_indices=[], reason=f"review failed: {why}"[:4000])
        return Discovery(id=report_id, task_id=spec.id, generation=spec.turns,
                         commit=commit, report=report, receipt=receipt, review=verdict)

    if search.best is None and params.evaluator_command is not None:
        receipt = await check_candidate(search.baseline, "baseline")
        if receipt is None or not receipt.valid:
            raise RuntimeError("baseline did not pass the configured evaluator")
        search.consider(receipt)
        await save()
    if not search.tasks:
        initial = await plan(
            f"Propose exactly {params.initial_workers} distinct, complementary, falsifiable "
            f"exploration objectives for the task. Do not edit files.\n{task}",
            agents={"reader": planner}, envs={"workdir": root}, params=FlowParams(),
        )
        search.seed(initial)
    await save()
    print(f"Braid run {search.run_id}; catalog {scratch.workdir}/search.json")
    active: dict[asyncio.Task[Discovery], Task] = {}
    spent: BaseException | None = None
    try:
        while search.ready or active:
            if spent is None:
                for spec in search.reserve():
                    recent = list(search.reports)[-params.report_context:]
                    sources = dict.fromkeys([*recent, *spec.sources])
                    view = {key: search.reports[key].model_dump(mode="json") for key in sources}
                    # Record the lease and consumed turn before launch.
                    await save()
                    active[asyncio.create_task(execute(spec, view))] = spec
            if not active:
                break
            done, _ = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
            for future in done:
                spec = active.pop(future)
                try:
                    result = future.result()
                except (BudgetExceeded, FlowCancelled) as why:
                    search.fail(spec.id, spec.turns, str(why))
                    spent = spent or why
                except Exception as why:
                    search.fail(spec.id, spec.turns, f"{type(why).__name__}: {why}")
                else:
                    search.complete(result)
                await save()
        if spent is not None:
            raise spent
    finally:
        for future in active:
            future.cancel()
        await asyncio.gather(*active, return_exceptions=True)
        # A reserved but interrupted attempt remains charged on resume.
        with contextlib.suppress(Exception):
            await save()
    return search.model_dump(mode="json")
