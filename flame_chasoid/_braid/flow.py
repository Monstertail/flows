"""Braid is an outer search policy; its initial executor uses PFC's Git receipts."""

from __future__ import annotations

from _braid.models import JointProposal, ProposalReview
from _braid.runtime import BraidRuntime
from _parallel_flame_chase_git_pr.flow import (
    Envs,
    LaneActor,
    Orchestrator,
    TurnEnvs,
    parallel_git_pr_lane_turn,
    parallel_git_pr_plan,
)
from _parallel_flame_chase_git_pr.flow import (
    Params as GitPRParams,
)
from hmz.flows import (
    Agent,
    AgentCollection,
    FlowContext,
    FlowParams,
    Outworlder,
    Permission,
    flow,
)
from pydantic import Field


class Reviewer(Agent):
    _permission = Permission(preset="read-only")


class Agents(AgentCollection):
    orchestrator: Orchestrator
    worker_1: LaneActor
    worker_2: LaneActor
    worker_3: LaneActor
    reviewer: Reviewer | None = None
    human: Outworlder


class Params(GitPRParams):
    max_joint_missions: int = Field(
        default=4,
        ge=0,
        le=64,
        description="Maximum joint experiments in the run; zero disables proposals.",
    )
    max_joint_turns: int = Field(
        default=2,
        ge=1,
        le=20,
        description="Worker turns per joint mission, including interrupted attempts.",
    )
    proposal_interval_turns: int = Field(
        default=6,
        ge=2,
        le=1000,
        description="Completed worker turns across all lanes between new input batches.",
    )
    max_proposal_calls: int = Field(
        default=8,
        ge=0,
        le=128,
        description="Total proposal calls, including retries; reviews occur only on proposals.",
    )
    max_proposal_attempts: int = Field(
        default=2,
        ge=1,
        le=5,
        description="Attempt cap for one pinned report batch, including resume retries.",
    )


class ProposalAgents(AgentCollection):
    orchestrator: Orchestrator


class ReviewAgents(AgentCollection):
    reviewer: Reviewer


@flow(
    agents=ProposalAgents,
    envs=TurnEnvs,
    params=FlowParams,
    name="braid_propose",
    hidden=True,
)
async def braid_propose(
    task: str,
    *,
    agents: ProposalAgents,
    envs: TurnEnvs,
    params: FlowParams,
    ctx: FlowContext,
) -> JointProposal:
    """Propose one bounded experiment from a fixed report batch, or abstain."""
    reader = agents["orchestrator"].derive(permission=Permission(preset="read-only"))
    return await reader.run(
        task,
        session=await reader.spawn(),
        env=envs["workdir"],
        output_schema=JointProposal,
    )


@flow(
    agents=ReviewAgents,
    envs=TurnEnvs,
    params=FlowParams,
    name="braid_review",
    hidden=True,
)
async def braid_review(
    task: str,
    *,
    agents: ReviewAgents,
    envs: TurnEnvs,
    params: FlowParams,
    ctx: FlowContext,
) -> ProposalReview:
    """An optional independent reader checks a proposal, without writing code."""
    reader = agents["reviewer"].derive(permission=Permission(preset="read-only"))
    return await reader.run(
        task,
        session=await reader.spawn(),
        env=envs["workdir"],
        output_schema=ProposalReview,
    )


@flow(agents=Agents, envs=Envs, params=Params, name="braid", resumable=True)
async def braid(
    task: str,
    *,
    agents: Agents,
    envs: Envs,
    params: Params,
    ctx: FlowContext,
) -> None:
    """Three primary workers with bounded, evidence-linked joint experiments."""
    # PFC owns execution and publication. Giving both internal turn slots the same
    # worker reuses that path without alternating a reviewer into a coding role.
    mapped: dict[str, Agent] = {
        "orchestrator": agents["orchestrator"],
        "human": agents["human"],
    }
    for number in range(1, 4):
        for slot in "ab":
            mapped[f"lane_{number}_actor_{slot}"] = agents[f"worker_{number}"]
    await BraidRuntime(
        task,
        agents=mapped,
        envs=envs,
        params=params,
        ctx=ctx,
        plan=parallel_git_pr_plan,
        lane_turn=parallel_git_pr_lane_turn,
        propose=braid_propose,
        review=braid_review,
        reviewer=agents["reviewer"] if "reviewer" in agents else None,
    ).run()


__all__ = ["Agents", "Params", "braid", "braid_propose", "braid_review"]
