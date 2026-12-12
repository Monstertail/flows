"""Braid: dynamic, evidence-linked parallel exploration over HMZ task primitives."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import shlex
import sys
import uuid
from pathlib import Path, PurePosixPath
from typing import Literal, NotRequired

from braid_adapters import invoke_executor, invoke_policy
from braid_context import build_context
from braid_git import evaluate, freeze, git, validate_paths
from braid_prompt import policy_prompt
from braid_state import (
    Decision,
    DecisionRecord,
    Discovery,
    InitialPlan,
    Limits,
    PolicyInput,
    ProposalReview,
    SearchState,
    Task,
    TurnReport,
    use_alternate,
)
from hmz.flows import (
    Agent,
    AgentCollection,
    Budget,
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
from pydantic import Field, JsonValue, model_validator


class Reader(Agent):
    _permission = Permission(preset="read-only")


class Agents(AgentCollection):
    worker: Agent
    alternate: NotRequired[Agent]
    planner: NotRequired[Reader]
    reviewer: NotRequired[Reader]
    coordinator: NotRequired[Reader]


class Workspace(
    LocalEnv, ShellEnvMixin, FilesEnvMixin, GitWorktreeEnvMixin, ScratchDirEnvMixin
): ...


class Envs(EnvCollection):
    workspace: Workspace


class Params(FlowParams):
    initial_workers: int = Field(default=3, ge=1)
    max_workers: int | None = Field(default=8, ge=1)
    group_count: int = Field(default=1, ge=1)
    max_workers_per_group: int | None = Field(default=None, ge=1)
    max_turns_per_group: int | None = Field(default=None, ge=1)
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
    report_context: int = Field(default=12, ge=1, le=1000)
    context_max_bytes: int = Field(default=24576, ge=8192)
    policy_context_bytes: int = Field(default=65536, ge=8192)
    context_scope: dict[str, str] = Field(default_factory=dict, max_length=16)
    policy_flow: str | None = None
    policy_params: dict[str, JsonValue] = Field(default_factory=dict)
    policy_budget: Budget | None = None
    max_policy_attempts: int = Field(default=2, ge=1)
    executor_flow: str | None = None
    executor_params: dict[str, JsonValue] = Field(default_factory=dict)
    executor_budget: Budget | None = None

    def limits(self) -> Limits:
        return Limits.model_validate(self.model_dump(include=set(Limits.model_fields)))

    @model_validator(mode="after")
    def valid_contract(self) -> Params:
        self.limits()
        validate_paths(self.allowed_paths)
        if self.evaluator_command is not None and (
            not shlex.split(self.evaluator_command) or not self.allowed_paths
        ):
            raise ValueError("evaluation needs a command and explicit allowed_paths")
        if "\n" in self.score_label or ":" in self.score_label:
            raise ValueError("score_label must name one output field")
        if any(
            not k.strip() or len(k) > 64 or len(v) > 256
            for k, v in self.context_scope.items()
        ):
            raise ValueError(
                "context scope needs nonblank keys up to 64 and values up to 256 characters"
            )
        if self.policy_params and self.policy_flow is None:
            raise ValueError("policy_params requires policy_flow")
        if self.executor_params and self.executor_flow is None:
            raise ValueError("executor_params requires executor_flow")
        for ref in (self.policy_flow, self.executor_flow):
            if ref is not None and not ref.strip():
                raise ValueError("a custom flow reference cannot be blank")
        return self


class WorkerAgents(AgentCollection):
    worker: Agent


class ReaderAgents(AgentCollection):
    reader: Reader


class TurnEnvs(EnvCollection):
    workdir: Env


class PolicyAgents(AgentCollection):
    coordinator: Reader


class PolicyEnvs(EnvCollection):
    workspace: Env


class ModelPolicyParams(FlowParams):
    mode: Literal["global", "hybrid"] = "hybrid"


@flow(
    agents=PolicyAgents,
    envs=PolicyEnvs,
    params=ModelPolicyParams,
    name="model_policy",
    hidden=True,
)
async def model_policy(
    task: str,
    *,
    agents: PolicyAgents,
    envs: PolicyEnvs,
    params: ModelPolicyParams,
    ctx: FlowContext,
) -> Decision:
    """Reference policy for shared evidence, frontier choices and joint experiments."""
    view = PolicyInput.model_validate_json(task)
    cap = min(16, view.limits.max_new_tasks_per_turn)
    sources = {**view.discoveries, view.trigger.id: view.trigger}
    trigger_group = view.tasks[view.trigger.task_id].group_id
    local = [
        p
        for p in view.trigger.report.proposals
        if p.kind == "explore"
        and p.group_id in (None, trigger_group)
        and all(
            s in sources and sources[s].task_id == view.trigger.task_id
            for s in p.sources
        )
    ]
    kept_local = local[: cap // 2] if params.mode == "hybrid" else []
    slots = cap - len(kept_local)
    instruction = (
        "Propose only synthesis experiments using at least two distinct task histories. "
        if params.mode == "hybrid"
        else "Select, revise or replace worker proposals using the current frontier. "
    )
    actor = agents["coordinator"]
    rendered = policy_prompt(
        view.model_dump(mode="json"), max_bytes=view.prompt_max_bytes
    )
    decision = await actor.run(
        "Choose the next use of the search budget: continuing existing work, sharing a "
        "useful discovery, or admitting a new experiment. "
        "Do not edit files or assume proposed changes already work. "
        "Findings can be tentative; evaluator receipts, when present, measure candidates. "
        "Negative results can be useful sources. Abstain when there is no concrete new question. "
        + instruction
        + "Use the read-only catalog command to search historical findings and expand excerpts. "
        + "Groups share their own published reports. To make a report from another group "
        + "available, add shares with its exact source IDs and the destination group_id. "
        + "A proposal's group_id defaults to the triggering task's group. Cross-group "
        + "sources must be imported there; shares are applied before proposals. Prefer "
        + "sharing evidence with an existing task when a new task is unnecessary. "
        + "Use prioritize for ready task IDs, pause to stop future attempts, and resume "
        + "for paused tasks that still have budget. Running attempts finish normally. "
        + "Consider groups, ready tasks, concurrent workers and remaining turn budgets. "
        + "Reported scope and source attributions are hypotheses; a receipt evaluates the candidate, "
        + "not every claim in its report.\n"
        + f"Return at most {slots} proposals.\nPOLICY INPUT:\n{json.dumps(rendered)}",
        session=await actor.spawn(),
        env=envs["workspace"],
        output_schema=Decision,
    )
    proposed = [
        p
        for p in decision.proposals
        if params.mode != "hybrid" or p.kind == "synthesize"
    ]
    chosen = [*kept_local, *proposed[:slots]]
    if params.mode == "hybrid":
        # Reserving room for a possible joint experiment must not discard local
        # exploration when the coordinator abstains, including with cap=1.
        chosen.extend(local[len(kept_local) : len(kept_local) + cap - len(chosen)])
    return decision.model_copy(update={"proposals": chosen})


@flow(agents=WorkerAgents, envs=TurnEnvs, params=FlowParams, name="work", hidden=True)
async def work(
    task: str,
    *,
    agents: WorkerAgents,
    envs: TurnEnvs,
    params: FlowParams,
    ctx: FlowContext,
) -> TurnReport:
    worker = agents["worker"]
    return await worker.run(
        task,
        session=await worker.spawn(),
        env=envs["workdir"],
        output_schema=TurnReport,
    )


@flow(agents=ReaderAgents, envs=TurnEnvs, params=FlowParams, name="plan", hidden=True)
async def plan(
    task: str,
    *,
    agents: ReaderAgents,
    envs: TurnEnvs,
    params: FlowParams,
    ctx: FlowContext,
) -> InitialPlan:
    reader = agents["reader"]
    return await reader.run(
        task,
        session=await reader.spawn(),
        env=envs["workdir"],
        output_schema=InitialPlan,
    )


@flow(agents=ReaderAgents, envs=TurnEnvs, params=FlowParams, name="review", hidden=True)
async def review(
    task: str,
    *,
    agents: ReaderAgents,
    envs: TurnEnvs,
    params: FlowParams,
    ctx: FlowContext,
) -> ProposalReview:
    reader = agents["reader"]
    return await reader.run(
        task,
        session=await reader.spawn(),
        env=envs["workdir"],
        output_schema=ProposalReview,
    )


@flow(agents=Agents, envs=Envs, params=Params, resumable=True)
async def braid(
    task: str, *, agents: Agents, envs: Envs, params: Params, ctx: FlowContext
) -> dict:
    """Explore asynchronously, and spawn follow-up or synthesis work from discoveries."""
    state = ctx.state
    assert state is not None
    root = envs["workspace"]
    primary = agents["worker"]
    alternate = agents.get("alternate")
    reviewer = agents.get("reviewer")
    coordinator = agents.get("coordinator") or primary.derive(
        permission=Permission(preset="read-only")
    )
    planner = agents.get("planner") or primary.derive(
        permission=Permission(preset="read-only")
    )
    if params.rotation == "alternate" and alternate is None:
        raise ValueError("rotation=alternate requires an alternate agent binding")
    if PurePosixPath(await git(root, "rev-parse", "--show-toplevel")) != root.workdir:
        raise ValueError("run Braid from the Git repository root")
    if await git(root, "status", "--porcelain"):
        raise ValueError("Braid requires a clean source checkout")
    contract_params = params.model_dump(mode="json")
    # Default group settings preserve the contract of existing one-group runs.
    for key, default in (
        ("group_count", 1),
        ("max_workers_per_group", None),
        ("max_turns_per_group", None),
    ):
        if contract_params[key] == default:
            contract_params.pop(key)
    contract = hashlib.sha256(
        json.dumps([task, contract_params], sort_keys=True).encode()
    ).hexdigest()
    current = await git(root, "rev-parse", "HEAD")
    if "braid" in state:
        search = SearchState.model_validate(state["braid"])
        if search.contract != contract or search.baseline != current:
            raise ValueError(
                "Braid resume requires the same objective, params and source HEAD"
            )
        search.recover()
    else:
        search = SearchState(
            run_id=uuid.uuid4().hex,
            contract=contract,
            baseline=current,
            limits=params.limits(),
            direction=params.direction,
        )
    state["braid"] = search.model_dump(mode="json")
    scratch = await root.derive_scratch(f"braid-{search.run_id}")
    # Reuse the existing shell/file capabilities. The helper is self-contained,
    # read-only, and shipped with this independently installable flow directory.
    await scratch.write(
        "braid_catalog.py", Path(__file__).with_name("braid_context.py").read_bytes()
    )

    def catalog_path(group_id: str | None = None) -> PurePosixPath:
        name = "search.json" if group_id is None else f"search-{group_id}.json"
        return scratch.workdir / name

    def query_command(group_id: str | None = None) -> str:
        return shlex.join(
            [
                sys.executable,
                str(scratch.workdir / "braid_catalog.py"),
                "--catalog",
                str(catalog_path(group_id)),
                "--max-bytes",
                str(params.context_max_bytes),
            ]
        )

    catalog_command = query_command()
    prefix = f"refs/hmz/braid/{search.run_id}"
    evaluation_slots = asyncio.Semaphore(params.evaluation_parallelism)
    published_catalogs: dict[str, str] = {}

    async def save() -> None:
        state["braid"] = search.model_dump(mode="json")
        # JSON is the derived, readable view; FlowState is authoritative on resume.
        views = {"search.json": search.model_dump(mode="json")}
        views.update(
            {
                catalog_path(group_id).name: search.group_catalog(group_id)
                for group_id in search.groups
            }
        )
        for name, view in views.items():
            payload = json.dumps(view, ensure_ascii=False, indent=2).encode()
            digest = hashlib.sha256(payload).hexdigest()
            if published_catalogs.get(name) == digest:
                continue
            await scratch.write(f"{name}.tmp", payload)
            code, _, err = await scratch.exec(["mv", f"{name}.tmp", name])
            if code:
                raise RuntimeError(f"could not publish search catalog: {err[-500:]}")
            published_catalogs[name] = digest
        if search.best is not None:
            await git(root, "update-ref", f"{prefix}/best", search.best.commit)

    async def remove_tree(path: PurePosixPath) -> None:
        code, _, err = await root.exec(
            ["git", "worktree", "remove", "--force", str(path)]
        )
        if code:
            print(f"Braid retained worktree {path}: {err[-300:]}")

    async def check_candidate(commit: str, ident: str):
        if params.evaluator_command is None:
            return None
        async with evaluation_slots:
            path = scratch.workdir / f"eval-{ident}-{uuid.uuid4().hex[:8]}"
            eval_env = await root.derive_worktree(ref=commit, dir=path)
            try:
                return await evaluate(
                    root,
                    eval_env,
                    scratch,
                    baseline=search.baseline,
                    commit=commit,
                    label=params.score_label,
                    command=params.evaluator_command,
                    allowed=params.allowed_paths,
                    log_id=ident,
                    timeout=params.evaluation_timeout,
                )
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
                "Shared discovery cards may be excerpts; read the exact report before relying on "
                "missing experimental conditions. Scope mismatch means its measurement cannot be "
                "transferred directly; an idea can still motivate a new experiment. "
                "Use scope/tags for reported conditions, evidence_refs for durable artifacts, "
                "used_sources for discoveries actually used, and supersedes/contradicts for "
                "explicitly claimed corrections. Cite report IDs, not guessed scores. "
                "Keep durable evidence in the candidate's allowed paths or existing artifact "
                "references; this temporary worktree is removed after the turn. "
                "Your group can inspect its members' published discoveries and controller-imported "
                "sources. Use the assigned group catalog; do not inspect another group's catalog, "
                "private worktree or the controller's global state. Follow-up proposals remain "
                "in your group; the controller handles cross-group imports and assignments. "
                f"Propose at most {params.max_new_tasks_per_turn} new tasks.\n\n"
                f"ROOT OBJECTIVE: {task}\nCURRENT REPORT ID: {report_id}\n"
                f"GROUP: {spec.group_id}\n"
                f"TASK: {spec.model_dump_json()}\n"
                f"ALLOWED PATHS: {json.dumps(params.allowed_paths)}\n"
                f"SHARED CONTEXT: {json.dumps(source_view, ensure_ascii=False, separators=(',', ':'))}\n"
                f"CATALOG COMMAND: {query_command(spec.group_id)}\n"
                "Append `search --query TEXT` (optionally `--scope key=value`), "
                "`get REPORT_ID`, or `read REPORT_ID --offset N --length N`. "
                "Search returns excerpts; read paginates the complete report. These operations "
                "are read-only and do not acknowledge delivery.\n"
                f"Group discovery catalog (read only): {catalog_path(spec.group_id)}"
            )
            if params.executor_flow is None:
                report = await work(
                    prompt,
                    agents={"worker": actor},
                    envs={"workdir": env},
                    params=FlowParams(),
                    budget=params.executor_budget,
                )
            else:
                report = await invoke_executor(
                    params.executor_flow,
                    prompt,
                    worker=actor,
                    workdir=env,
                    params=params.executor_params,
                    budget=params.executor_budget,
                )
            commit = await freeze(env, root, f"{prefix}/{spec.id}/{spec.turns}")
        finally:
            await remove_tree(path)
        receipt = await check_candidate(commit, report_id.replace(":", "-"))
        return Discovery(
            id=report_id,
            task_id=spec.id,
            generation=spec.turns,
            commit=commit,
            report=report,
            receipt=receipt,
            origin_group_id=spec.group_id,
        )

    def decision_view(discovery: Discovery) -> PolicyInput:
        pinned = [
            discovery.id,
            *search.tasks[discovery.task_id].sources,
            *(source for p in discovery.report.proposals for source in p.sources),
        ]
        shared = build_context(
            search.model_dump(mode="json"),
            query=search.tasks[discovery.task_id].objective
            + " "
            + discovery.report.summary,
            pinned_ids=list(dict.fromkeys(k for k in pinned if k in search.reports)),
            acknowledged=search.delivered.get(discovery.task_id, []),
            exclude_task=discovery.task_id,
            scope=params.context_scope,
            limit=params.report_context,
            max_bytes=params.context_max_bytes,
        )
        return PolicyInput.model_validate_json(
            PolicyInput(
                objective=task,
                trigger=discovery,
                tasks=search.tasks,
                discoveries={k: search.reports[k] for k in shared["discoveries"]},
                limits=search.limits,
                best=search.best,
                direction=search.direction,
                catalog_path=str(scratch.workdir / "search.json"),
                shared_context=shared,
                catalog_command=catalog_command,
                prompt_max_bytes=params.policy_context_bytes,
                groups=search.groups,
                imports=search.imports,
                ready=search.ready,
            ).model_dump_json()
        )

    async def decide_pending() -> None:
        # Decision calls are separate from paid worker attempts. A failed policy
        # or context preparation cannot erase findings or repeat completed work.
        for report_id in list(search.pending_decisions):
            discovery = search.reports[report_id]
            input_hash = hashlib.sha256(
                discovery.model_dump_json().encode()
            ).hexdigest()
            policy_id = params.policy_flow or "worker"
            verdict = None
            error = None
            view = None
            if not search.reserve_decision(report_id, params.max_policy_attempts):
                error = "decision attempt limit reached after interruption"
                decision = Decision(proposals=[], reason=error)
            else:
                await save()
                try:
                    view = decision_view(discovery)
                    input_hash = hashlib.sha256(
                        view.model_dump_json().encode()
                    ).hexdigest()
                    if params.policy_flow is None:
                        decision = Decision(
                            proposals=discovery.report.proposals,
                            reason="Use the worker's follow-up proposals.",
                        )
                    else:
                        decision = await invoke_policy(
                            params.policy_flow,
                            view,
                            coordinator=coordinator,
                            workspace=scratch,
                            params=params.policy_params,
                            budget=params.policy_budget,
                        )
                except (BudgetExceeded, FlowCancelled):
                    raise
                except Exception as why:
                    error = f"policy failed: {type(why).__name__}: {why}"[:4000]
                    decision = Decision(proposals=[], reason=error)
            # Review indices refer to this exact final batch, never to the original
            # worker proposals if a policy selected or replaced them.
            decision = decision.model_copy(
                deep=True,
                update={
                    "proposals": decision.proposals[: params.max_new_tasks_per_turn]
                },
            )
            if reviewer is not None and any(
                p.kind == "synthesize" for p in decision.proposals
            ):
                try:
                    assert view is not None
                    verdict = await review(
                        "Read-only review of the FINAL proposed experiments, not candidate acceptance. "
                        "Return only the zero-based indices of worthwhile synthesis proposals in "
                        "FINAL DECISION. Review scope, evidence, cost and root contract. "
                        "Exploration proposals are not subject to this gate.\n"
                        f"FINAL DECISION: {decision.model_dump_json()}\n"
                        "The policy snapshot uses bounded excerpts; use catalog search/get/read "
                        "when exact evidence or omitted task details matter.\n"
                        f"POLICY INPUT (includes current evaluator receipt): "
                        f"{json.dumps(policy_prompt(view.model_dump(mode='json'), max_bytes=view.prompt_max_bytes))}",
                        agents={"reader": reviewer},
                        envs={"workdir": scratch},
                        params=FlowParams(),
                    )
                except (BudgetExceeded, FlowCancelled):
                    raise
                except Exception as why:
                    verdict = ProposalReview(
                        approved_indices=[], reason=f"review failed: {why}"[:4000]
                    )
            search.apply_decision(
                report_id,
                DecisionRecord(
                    decision=decision,
                    review=verdict,
                    policy=policy_id,
                    input_hash=input_hash,
                    error=error,
                ),
                global_policy=params.policy_flow is not None,
            )
            await save()

    if search.best is None and params.evaluator_command is not None:
        receipt = await check_candidate(search.baseline, "baseline")
        if receipt is None or not receipt.valid:
            raise RuntimeError("baseline did not pass the configured evaluator")
        search.consider(receipt)
        await save()
    if not search.tasks:
        initial = await plan(
            f"Propose exactly {params.initial_workers} distinct, complementary, falsifiable "
            f"exploration objectives for the task. They will be assigned round-robin to "
            f"{params.group_count} groups, whose members share discoveries. "
            f"Do not edit files.\n{task}",
            agents={"reader": planner},
            envs={"workdir": root},
            params=FlowParams(),
        )
        search.seed(initial)
    await save()
    print(f"Braid run {search.run_id}; catalog {scratch.workdir}/search.json")
    active: dict[asyncio.Task[Discovery], Task] = {}
    spent: BaseException | None = None
    try:
        while search.ready or active or search.pending_decisions:
            if spent is None:
                try:
                    await decide_pending()
                except (BudgetExceeded, FlowCancelled) as why:
                    # Stop admission but collect already-running pipelines, as
                    # when a worker hits the budget. Published results survive.
                    spent = why
            if spent is None:
                for spec in search.reserve():
                    if spent is not None:
                        search.fail(
                            spec.id, spec.turns, "budget stopped context preparation"
                        )
                        await save()
                        continue
                    try:
                        pinned = [*spec.sources]
                        if spec.last_report is not None:
                            pinned.insert(0, spec.last_report)
                        view = build_context(
                            search.group_catalog(spec.group_id),
                            query=spec.objective,
                            pinned_ids=pinned,
                            acknowledged=search.delivered.get(spec.id, []),
                            exclude_task=spec.id,
                            scope=params.context_scope,
                            limit=params.report_context,
                            max_bytes=params.context_max_bytes,
                        )
                        payload = json.dumps(
                            view, ensure_ascii=False, separators=(",", ":")
                        ).encode()
                        search.offer_context(
                            spec.id,
                            spec.turns,
                            list(view["discoveries"]),
                            hashlib.sha256(payload).hexdigest(),
                            len(payload),
                        )
                        await scratch.write(
                            f"context-{spec.id}-{spec.turns}.json", payload
                        )
                    except (BudgetExceeded, FlowCancelled) as why:
                        search.fail(spec.id, spec.turns, str(why))
                        spent = why
                        await save()
                        continue
                    except Exception as why:
                        # A permanent context/identity budget problem must not keep
                        # retrying or cancel another task's paid work.
                        search.fail(
                            spec.id,
                            spec.turns,
                            f"context preparation failed: {why}",
                            retry=False,
                        )
                        await save()
                        continue
                    # Record the lease and consumed turn before launch.
                    await save()
                    active[asyncio.create_task(execute(spec, view))] = spec
            if not active:
                if spent is None and search.ready:
                    continue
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
                    search.publish(result)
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
