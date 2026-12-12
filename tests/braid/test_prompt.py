"""Model context keeps exact evidence identities under a bounded JSON payload."""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_prompt import policy_prompt


def task(
    ident: str, *, status: str = "complete", objective: str = "Try another layout"
):
    return {
        "id": ident,
        "objective": objective,
        "kind": "explore",
        "sources": [],
        "base": "baseline-commit",
        "checkpoint": f"commit-{ident}",
        "key": f"key-{ident}",
        "status": status,
        "turns": 1,
        "last_report": f"{ident}:1",
    }


def discovery(ident: str, *, score: float = 3.5):
    commit = f"commit-{ident}"
    return {
        "id": f"{ident}:1",
        "task_id": ident,
        "generation": 1,
        "commit": commit,
        "report": {
            "status": "complete",
            "summary": "The layout is worth another experiment.",
            "findings": ["Observation with a preserved artifact."],
            "proposals": [],
            "scope": {"hardware": "test-device"},
            "evidence_refs": ["logs/measurement.json"],
        },
        "receipt": {
            "commit": commit,
            "valid": True,
            "score": score,
            "evidence": "logs/measurement.json",
        },
        "references": {},
    }


def snapshot():
    first = discovery("task-1")
    trigger = discovery("task-2", score=5.5)
    trigger["report"]["proposals"] = [
        {
            "objective": "Try the two layouts together",
            "rationale": "Evidence from two trajectories",
            "kind": "synthesize",
            "sources": [first["id"], trigger["id"]],
            "base_report": first["id"],
        }
    ]
    return {
        "version": 1,
        "objective": "Improve throughput under the fixed evaluator contract.",
        "trigger": trigger,
        "tasks": {"task-1": task("task-1"), "task-2": task("task-2")},
        "discoveries": {first["id"]: first, trigger["id"]: trigger},
        "limits": {"max_new_tasks_per_turn": 2, "max_workers": 4},
        "best": copy.deepcopy(trigger["receipt"]),
        "direction": "maximize",
        "catalog_path": "/scratch/run/search.json",
        "catalog_command": "python /scratch/run/catalog.py",
        "shared_context": {},
    }


def test_small_snapshot_keeps_existing_model_input_keys_and_receipts() -> None:
    view = snapshot()
    result = policy_prompt(view)

    for key in (
        "version",
        "objective",
        "limits",
        "best",
        "direction",
        "catalog_path",
        "catalog_command",
    ):
        assert result[key] == view[key]
    assert len(result["tasks"]) == result["task_count"] == 2
    assert result["trigger"]["receipt"] == view["trigger"]["receipt"]
    assert (
        result["trigger"]["report"]["proposals"]
        == view["trigger"]["report"]["proposals"]
    )
    assert set(result["discoveries"]) == set(view["discoveries"])
    assert result["context_excerpt"]["omitted_tasks"] == 0
    assert not result["context_excerpt"]["objective_clipped"]


def test_oversized_unicode_frontier_and_findings_respect_serialized_byte_limit() -> (
    None
):
    view = snapshot()
    old = discovery("task-old", score=1.25)
    old["report"]["summary"] = "历史布局证据🧵" * 3000
    old["report"]["findings"] = ["长日志与反例🔬" * 5000] * 20
    view["trigger"]["report"]["findings"] = ["实验条件🧪" * 5000] * 20
    view["trigger"]["report"]["proposals"][0]["rationale"] = "需要验证组合🧵" * 1000
    view["tasks"].update(
        {
            f"past-{index}": task(
                f"past-{index}", objective="非常长的探索历史🧵" * 2000
            )
            for index in range(200)
        }
    )
    view["shared_context"] = {"discoveries": {old["id"]: old}}

    result = policy_prompt(view, max_bytes=8192)
    assert len(json.dumps(result).encode("utf-8")) <= 8192
    assert result["task_count"] == 202
    assert "task-2" in result["tasks"]
    assert result["context_excerpt"]["omitted_tasks"] > 0
    assert result["discoveries"][old["id"]]["commit"] == old["commit"]
    assert result["discoveries"][old["id"]]["receipt"]["score"] == 1.25
    assert result["discoveries"][old["id"]]["detail_report_id"] == old["id"]
    proposal = result["trigger"]["report"]["proposals"][0]
    assert proposal["sources"] == view["trigger"]["report"]["proposals"][0]["sources"]
    assert proposal["base_report"] == "task-1:1"
    assert "rationale" in proposal["excerpted_fields"]
    assert result["trigger"]["receipt"]["valid"] is True
    assert result["trigger"]["receipt"]["score"] == 5.5


def test_frontier_prioritizes_trigger_running_and_ready_tasks() -> None:
    view = snapshot()
    for index in range(80):
        view["tasks"][f"done-{index}"] = task(f"done-{index}")
    view["tasks"]["running"] = task("running", status="running")
    view["tasks"]["ready"] = task("ready", status="ready")

    result = policy_prompt(view)
    assert list(result["tasks"])[:3] == ["task-2", "running", "ready"]
    assert len(result["tasks"]) < result["task_count"]
    assert result["context_excerpt"]["omitted_tasks"] == result["task_count"] - len(
        result["tasks"]
    )


def test_shared_context_cards_are_used_without_reintroducing_full_findings() -> None:
    view = snapshot()
    card = copy.deepcopy(view["discoveries"]["task-1:1"])
    card["report"]["summary"] = "Selected compact card"
    card["excerpted"] = True
    view["discoveries"]["task-1:1"]["report"]["summary"] = (
        "UNBOUNDED_SOURCE_BODY" * 10000
    )
    view["shared_context"] = {"discoveries": {card["id"]: card}}

    result = policy_prompt(view)
    assert list(result["discoveries"]) == ["task-1:1"]
    assert (
        result["discoveries"][card["id"]]["report"]["summary"]
        == "Selected compact card"
    )
    assert result["discoveries"][card["id"]]["excerpted"]
    assert "UNBOUNDED_SOURCE_BODY" not in json.dumps(result)


def test_all_selected_report_identities_survive_abbreviation() -> None:
    view = snapshot()
    cards = {f"source-{index}:1": discovery(f"source-{index}") for index in range(16)}
    for card in cards.values():
        card["report"]["summary"] = "证据" * 10000
        card["report"]["scope"] = {"hardware": "设备" * 120}
        card["receipt"]["evidence"] = "/logs/" + "very-long-path-" * 500
    view["shared_context"] = {"discoveries": cards}

    result = policy_prompt(view, max_bytes=16384)
    assert len(json.dumps(result).encode("utf-8")) <= 16384
    assert set(result["discoveries"]) == set(cards)
    for key, original in cards.items():
        selected = result["discoveries"][key]
        assert selected["id"] == original["id"]
        assert selected["task_id"] == original["task_id"]
        assert selected["commit"] == original["commit"]
        assert selected["receipt"]["commit"] == original["receipt"]["commit"]
        assert selected["receipt"]["valid"] == original["receipt"]["valid"]
        assert selected["receipt"]["score"] == original["receipt"]["score"]
        if "scope" in selected["report"]:
            assert selected["report"]["scope"] == original["report"]["scope"]
        else:
            assert "scope" in selected["report"]["excerpted_fields"]


def test_selector_excerpt_markers_and_applicability_notices_survive_formatting() -> (
    None
):
    view = snapshot()
    card = copy.deepcopy(view["discoveries"]["task-1:1"])
    card["excerpt"] = True
    card["identity_only"] = True
    card["report"] = {"status": "complete", "summary": "", "findings": []}
    view["shared_context"] = {
        "discoveries": {card["id"]: card},
        "requested_scope": {"hardware": "另一种设备", "batch": "128"},
        "reasons": {
            card["id"]: ["pinned", "scope_conflict", "relationship_notice", "unread"],
            view["trigger"]["id"]: ["pinned", "scope_unknown"],
        },
    }
    result = policy_prompt(view)
    selected = result["discoveries"][card["id"]]
    assert selected["excerpted"]
    assert selected["identity_only"]
    assert selected["detail_report_id"] == card["id"]
    assert selected["selection_reasons"] == [
        "pinned",
        "scope_conflict",
        "relationship_notice",
        "unread",
    ]
    assert result["trigger"]["selection_reasons"] == ["pinned", "scope_unknown"]
    assert result["requested_scope"] == view["shared_context"]["requested_scope"]


def test_reason_prose_is_bounded_without_losing_scope_or_relationship_flags() -> None:
    view = snapshot()
    card = copy.deepcopy(view["discoveries"]["task-1:1"])
    card["report"]["summary"] = "巨大内容" * 10000
    view["shared_context"] = {
        "discoveries": {card["id"]: card},
        "reasons": {
            card["id"]: [
                "scope_conflict",
                "relationship_notice",
                *["term:" + str(index) + "很长的搜索词" * 1000 for index in range(100)],
                "unknown_extension_reason" * 1000,
            ]
        },
    }
    result = policy_prompt(view, max_bytes=8192)
    assert len(json.dumps(result).encode("utf-8")) <= 8192
    selected = result["discoveries"][card["id"]]
    assert "scope_conflict" in selected["selection_reasons"]
    assert "relationship_notice" in selected["selection_reasons"]
    assert len(selected["selection_reasons"]) <= 5
    assert selected["omitted_selection_reasons"] > 0


def test_output_and_input_do_not_share_mutable_records() -> None:
    view = snapshot()
    before = copy.deepcopy(view)
    result = policy_prompt(view)
    assert view == before
    result["trigger"]["receipt"]["score"] = 999
    result["trigger"]["report"]["proposals"][0]["sources"].clear()
    result["tasks"]["task-1"]["sources"].append("invented")
    result["limits"]["max_workers"] = 1000
    assert view == before


@pytest.mark.parametrize("budget", [0, -1, True, 12.5, "8192"])
def test_invalid_budget_is_explicit(budget) -> None:
    with pytest.raises(ValueError, match="positive integer"):
        policy_prompt(snapshot(), max_bytes=budget)


def test_insufficient_budget_fails_instead_of_dropping_identities() -> None:
    view = snapshot()
    view["trigger"]["commit"] = "x" * 10000
    with pytest.raises(ValueError, match="mandatory report identities"):
        policy_prompt(view, max_bytes=8192)


def test_missing_trigger_task_is_explicit() -> None:
    view = snapshot()
    del view["tasks"]["task-2"]
    with pytest.raises(ValueError, match="trigger task"):
        policy_prompt(view)


def test_group_frontier_is_bounded_without_changing_origin_or_destination_ids():
    view = snapshot()
    for index, item in enumerate(view["tasks"].values(), 1):
        item["group_id"] = f"group-{index}"
    view["trigger"]["origin_group_id"] = "group-2"
    view["trigger"]["report"]["proposals"][0]["group_id"] = "group-1"
    view["groups"] = {
        f"group-{index}": {
            "id": f"group-{index}",
            "turns": index,
            "objective": "An independent hypothesis with a long history " * 1000,
        }
        for index in range(1, 101)
    }
    view["imports"] = {
        key: [f"report-{index}:1" for index in range(100)] for key in view["groups"]
    }
    view["ready"] = [f"ready-{index}" for index in range(100)]
    result = policy_prompt(view, max_bytes=8192)
    assert len(json.dumps(result).encode()) <= 8192
    assert result["trigger"]["origin_group_id"] == "group-2"
    assert result["trigger"]["report"]["proposals"][0]["group_id"] == "group-1"
    assert result["group_count"] == 100
    assert result["context_excerpt"]["omitted_groups"] > 0
    assert result["context_excerpt"]["omitted_ready"] > 0
    assert result["context_excerpt"]["omitted_imports"]["group-2"] > 0
    for key, group in result["groups"].items():
        assert group["id"] == key
        assert group["turns"] == view["groups"][key]["turns"]
        assert set(result["imports"][key]) <= set(view["imports"][key])
