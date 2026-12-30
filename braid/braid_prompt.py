"""Bounded model-facing excerpts of the full, validated policy snapshot.

Python policies still receive the full snapshot. This formatter makes omissions visible
and preserves candidate identities and measured scores; it does not certify findings.
The byte bound uses standard ``json.dumps`` encoding, conservatively including ASCII
escaping and separators. A caller may use that encoding or a more compact equivalent.
"""

from __future__ import annotations

import copy
import json

_SELECTION_FLAGS = frozenset(
    {
        "pinned",
        "scope_conflict",
        "scope_unknown",
        "scope_match",
        "lexical_match",
        "relationship_notice",
        "unread",
        "recent",
    }
)


def _selection_reasons(value: list, *, details: bool) -> dict:
    # Applicability and dependency notices remain even at the smallest excerpt
    # level. Lexical snippets are optional prose; arbitrary reasons cannot grow
    # the prompt without a bound or hide omitted explanation.
    flags = list(dict.fromkeys(item for item in value if item in _SELECTION_FLAGS))
    terms = list(dict.fromkeys(item for item in value if item.startswith("term:")))
    selected = (
        [*flags, *[_text(item, 80)[0] for item in terms[:3]]] if details else flags
    )
    result = {"selection_reasons": selected} if selected else {}
    omitted = len(set(value)) - len(selected)
    if omitted:
        result["omitted_selection_reasons"] = omitted
    return result


def _text(value: str, limit: int) -> tuple[str, bool]:
    if len(value) <= limit:
        return value, False
    return value[:limit] + "…", True


def _receipt(value: dict | None, *, details: bool) -> dict | None:
    if value is None:
        return None
    result = copy.deepcopy(value)
    if not details and result.get("evidence"):
        del result["evidence"]
        result["excerpted_fields"] = ["evidence"]
    return result


def _report(
    value: dict, *, limit: int, findings: int, details: bool, trigger: bool
) -> dict:
    result = {}
    omitted = []
    if "status" in value:
        result["status"] = value["status"]
    if "summary" in value:
        result["summary"], clipped = _text(value["summary"], limit)
        if clipped:
            omitted.append("summary")
    found = value.get("findings", [])
    result["findings"] = [_text(item, limit)[0] for item in found[:findings]]
    if len(found) > findings or any(len(item) > limit for item in found[:findings]):
        omitted.append("findings")

    proposals = value.get("proposals", [])
    result["proposals"] = []
    if trigger or details:
        for proposal in proposals:
            item = copy.deepcopy(proposal)
            fields = []
            for key in ("objective", "rationale"):
                if key in item:
                    item[key], clipped = _text(item[key], limit)
                    if clipped:
                        fields.append(key)
            if fields:
                item["excerpted_fields"] = fields
                if "proposals" not in omitted:
                    omitted.append("proposals")
            result["proposals"].append(item)
    elif proposals:
        omitted.append("proposals")

    # Never shorten a scope value or artifact path into a plausible but false one.
    # Omitted metadata can be recovered using the enclosing discovery's exact ID.
    for key in (
        "scope",
        "tags",
        "evidence_refs",
        "used_sources",
        "supersedes",
        "contradicts",
    ):
        if key in value:
            if details:
                result[key] = copy.deepcopy(value[key])
            elif value[key]:
                omitted.append(key)
    if omitted:
        result["excerpted_fields"] = omitted
    return result


def _discovery(
    value: dict, *, limit: int, findings: int, details: bool, trigger: bool
) -> dict:
    result = {
        key: copy.deepcopy(value[key])
        for key in (
            "id",
            "task_id",
            "origin_group_id",
            "generation",
            "commit",
            "references",
        )
        if key in value
    }
    result["report"] = _report(
        value.get("report", {}),
        limit=limit,
        findings=findings,
        details=details,
        trigger=trigger,
    )
    result["receipt"] = _receipt(value.get("receipt"), details=details)
    # A source card may already be abbreviated by the worker context selector.
    prior_excerpt = bool(
        value.get("excerpt") or value.get("excerpted") or value.get("truncated")
    )
    if "identity_only" in value:
        result["identity_only"] = value["identity_only"]
    if prior_excerpt or result["report"].get("excerpted_fields") or not details:
        result["excerpted"] = True
        result["detail_report_id"] = value["id"]
    return result


def policy_prompt(view: dict, *, max_bytes: int = 65536) -> dict:
    """Return an independent, byte-bounded model excerpt with exact identities.

    Trigger proposals keep their kinds, source IDs and chosen bases. All selected
    discoveries retain their IDs, commits and receipt scores. Frontier omissions and
    text clipping are explicit, with catalog commands left intact for deeper reads.
    If those mandatory identities cannot fit, fail rather than silently discard them.
    """
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ValueError("max_bytes must be a positive integer")
    trigger = view["trigger"]
    tasks = view["tasks"]
    trigger_task = trigger["task_id"]
    if trigger_task not in tasks:
        raise ValueError("policy snapshot is missing the trigger task")
    shared = view.get("shared_context", {})
    cards = shared.get("discoveries") or view.get("discoveries", {})
    reasons = shared.get("reasons", {})
    priority = {
        "running": 0,
        "ready": 1,
        "paused": 2,
        "blocked": 3,
        "complete": 4,
        "expired": 5,
    }
    ordered_tasks = sorted(
        tasks,
        key=lambda key: (
            key != trigger_task,
            priority.get(tasks[key].get("status"), 5),
        ),
    )

    # Reduce optional prose and the frontier before touching mandatory identities.
    # The final level still includes every selected report and every trigger proposal.
    levels = (
        (4096, 64, 8, True),
        (1024, 32, 4, True),
        (512, 16, 2, False),
        (256, 8, 1, False),
        (128, 4, 0, False),
        (32, 1, 0, False),
        (0, 1, 0, False),
    )
    for limit, task_limit, findings, details in levels:
        result = {
            key: copy.deepcopy(view[key])
            for key in (
                "version",
                "limits",
                "direction",
                "catalog_path",
                "dashboard_path",
                "escalation",
                "catalog_command",
            )
            if key in view
        }
        result["objective"], clipped_objective = _text(view.get("objective", ""), limit)
        if "requested_scope" in shared:
            # Scope stays exact even when optional prose is clipped. If it cannot
            # fit, the final mandatory-data guard fails instead of changing it.
            result["requested_scope"] = copy.deepcopy(shared["requested_scope"])
        result["trigger"] = _discovery(
            trigger, limit=limit, findings=findings, details=details, trigger=True
        )
        result["trigger"].update(
            _selection_reasons(reasons.get(trigger["id"], []), details=details)
        )
        result["best"] = _receipt(view.get("best"), details=details)
        result["discoveries"] = {
            key: _discovery(
                value, limit=limit, findings=findings, details=details, trigger=False
            )
            for key, value in cards.items()
        }
        for key, value in result["discoveries"].items():
            value.update(_selection_reasons(reasons.get(key, []), details=details))
        result["tasks"] = {}
        clipped_tasks = []
        for key in ordered_tasks[:task_limit]:
            entry = copy.deepcopy(tasks[key])
            if "objective" in entry:
                entry["objective"], clipped = _text(entry["objective"], limit)
                if clipped:
                    entry["excerpted_fields"] = ["objective"]
                    clipped_tasks.append(key)
            result["tasks"][key] = entry
        result["task_count"] = len(tasks)
        groups = view.get("groups", {})
        trigger_group = tasks[trigger_task].get("group_id", "group-1")
        selected_groups = sorted(groups, key=lambda key: key != trigger_group)[
            : max(4, task_limit)
        ]
        result["groups"] = {}
        result["imports"] = {}
        omitted_imports = {}
        for key in selected_groups:
            group = copy.deepcopy(groups[key])
            if "objective" in group and group["objective"] is not None:
                group["objective"], clipped = _text(group["objective"], limit)
                if clipped:
                    group["excerpted_fields"] = ["objective"]
            members = [
                entry
                for entry in tasks.values()
                if entry.get("group_id", "group-1") == key
            ]
            group["task_count"] = len(members)
            group["running"] = sum(
                entry.get("status") == "running" for entry in members
            )
            group["ready"] = sum(entry.get("status") == "ready" for entry in members)
            result["groups"][key] = group
            imports = view.get("imports", {}).get(key, [])
            result["imports"][key] = imports[-task_limit:]
            omitted_imports[key] = max(0, len(imports) - task_limit)
        result["group_count"] = len(groups)
        ready = view.get("ready", [])
        result["ready"] = ready[:task_limit]
        result["context_excerpt"] = {
            "max_bytes": max_bytes,
            "omitted_tasks": len(tasks) - len(result["tasks"]),
            "clipped_task_ids": clipped_tasks,
            "objective_clipped": clipped_objective,
            "selected_report_count": len(cards),
            "omitted_groups": len(groups) - len(selected_groups),
            "omitted_imports": omitted_imports,
            "omitted_ready": max(0, len(ready) - task_limit),
            "details": "Use catalog search/get/read for full reports; read catalog_path for omitted tasks, groups and imports.",
        }
        if len(json.dumps(result, allow_nan=False).encode("utf-8")) <= max_bytes:
            return result
    raise ValueError(
        "policy context budget cannot fit mandatory report identities, scores, "
        "trigger proposals and task; increase policy_context_bytes"
    )
