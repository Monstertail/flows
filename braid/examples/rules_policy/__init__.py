"""A pure Python proposal policy, with no model or Braid-private imports."""

import json

from hmz.flows import (
    AgentCollection,
    EnvCollection,
    FlowContext,
    FlowParams,
    flow,
)
from pydantic import Field


class Params(FlowParams):
    max_pending: int = Field(default=8, ge=0)
    allow_synthesis: bool = True


@flow(agents=AgentCollection, envs=EnvCollection, params=Params)
async def rules_policy(
    task: str,
    *,
    agents: AgentCollection,
    envs: EnvCollection,
    params: Params,
    ctx: FlowContext,
) -> dict:
    """Filter worker proposals using an explicit, reproducible queue-pressure rule."""
    view = json.loads(task)
    pending = sum(t["status"] == "ready" for t in view["tasks"].values())
    if pending >= params.max_pending:
        return {
            "proposals": [],
            "reason": "Let existing ready work run before expanding.",
        }
    proposals = view["trigger"]["report"]["proposals"]
    if not params.allow_synthesis:
        proposals = [p for p in proposals if p["kind"] == "explore"]
    cap = view["limits"]["max_new_tasks_per_turn"]
    return {
        "proposals": proposals[:cap],
        "reason": "Worker proposals selected by the configured queue and synthesis rules.",
    }
