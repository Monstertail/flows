"""Narrow contracts for calling compatible HMZ flows from Braid's outer runtime.

These helpers do not declare new capabilities or invent role bindings. An executor
declares ``worker`` and ``workdir``; a policy declares ``coordinator`` and
``workspace``. A more specialised flow needs an explicit adapter with capabilities
already granted by its caller. Neither helper interprets a child result as an
evaluation receipt or modifies the controller's state.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, ClassVar, get_origin, get_type_hints

from braid_state import Decision, PolicyInput, TurnReport
from hmz.flows import Agent, Budget, Env, Flow, load
from pydantic import BaseModel


def _result[T: BaseModel](value: object, schema: type[T]) -> T:
    """Validate a copied JSON object, including models from another loaded flow."""
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if not isinstance(value, Mapping):
        raise TypeError(f"a Braid adapter must return a {schema.__name__} JSON object")
    return schema.model_validate_json(json.dumps(dict(value), allow_nan=False))


def _params(values: dict[str, Any]) -> dict[str, Any]:
    # A child must not hold references to mutable configuration owned by the caller.
    return json.loads(json.dumps(values, allow_nan=False))


def _roles(collection: type) -> set[str]:
    return {
        name
        for name, annotation in get_type_hints(collection, include_extras=True).items()
        if not name.startswith("_") and get_origin(annotation) is not ClassVar
    }


def _bindings(child: Flow, agent_role: str, env_role: str) -> None:
    # HMZ can supply an omitted LocalEnv from the epic directory. Refuse unknown
    # roles rather than silently allowing a child to operate on the source tree.
    if _roles(child.expected_agents) - {agent_role}:
        raise ValueError(f"Braid child agent roles must be empty or {{{agent_role}}}")
    if _roles(child.expected_envs) - {env_role}:
        raise ValueError(
            f"Braid child environment roles must be empty or {{{env_role}}}"
        )
    if child.expected_pools is not None and _roles(child.expected_pools):
        raise ValueError("Braid's current subflow adapter does not bind resource pools")


async def invoke_executor(
    ref: str,
    prompt: str,
    *,
    worker: Agent,
    workdir: Env,
    params: dict[str, Any],
    budget: Budget | None = None,
) -> TurnReport:
    """Run one compatible executor attempt in its explicit isolated environment.

    Call from the outer runtime so the helper does not narrow an environment's
    granted capabilities through an intermediate flow. Child-internal fan-out and
    transparent child resume are not provided by this adapter.
    """
    child = load(ref)
    _bindings(child, "worker", "workdir")
    child_params = child.expected_params(**_params(params))
    with workdir:
        value = await child(
            prompt,
            agents={"worker": worker},
            envs={"workdir": workdir},
            params=child_params,
            budget=budget,
        )
    return _result(value, TurnReport)


async def invoke_policy(
    ref: str,
    payload: PolicyInput,
    *,
    coordinator: Agent,
    workspace: Env,
    params: dict[str, Any],
    budget: Budget | None = None,
) -> Decision:
    """Ask a Python or model-backed policy for proposals over a JSON snapshot.

    The result remains advisory: the controller applies its normal admission,
    provenance, budget and generation checks. Python-only policies may leave the
    supplied coordinator unused.
    """
    child = load(ref)
    _bindings(child, "coordinator", "workspace")
    child_params = child.expected_params(**_params(params))
    with workspace:
        value = await child(
            payload.model_dump_json(),
            agents={"coordinator": coordinator},
            envs={"workspace": workspace},
            params=child_params,
            budget=budget,
        )
    return _result(value, Decision)
