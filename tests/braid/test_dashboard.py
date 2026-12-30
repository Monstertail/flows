"""Operator roll-ups and group views follow the same durable Braid state."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_dashboard import dashboard_views
from braid_state import (
    Discovery,
    InitialPlan,
    Limits,
    PeerMessage,
    Receipt,
    SearchState,
    TurnReport,
)


def test_shared_board_is_derived_even_before_the_first_worker():
    state = SearchState(run_id="run", contract="demo", baseline="base", limits=Limits())
    views = dashboard_views(state)
    assert set(views) == {"dashboard.html", "dashboard.json", "dashboard-group-1.json"}
    group = json.loads(views["dashboard-group-1.json"])
    assert group["component"] == "default"
    assert not group["tasks"]
    assert json.loads(views["dashboard.json"])["best"] is None


@pytest.mark.parametrize(("direction", "winner"), [("maximize", 2), ("minimize", 1)])
def test_component_scores_use_valid_local_receipts_and_never_widen_visibility(
    direction, winner
):
    state = SearchState(
        run_id="run",
        baseline="base",
        contract="demo",
        direction=direction,
        limits=Limits(initial_workers=4, group_count=3),
    )
    state.seed(InitialPlan(objectives=["<img src=x>", "sibling", "unrelated", "later"]))
    state.consider(Receipt(commit="base", valid=True, score=0))
    a, b, c, d = state.reserve()
    state.send_peer(a.id, 1, "test", PeerMessage(to_task=d.id, text="private note"))
    for index, task in enumerate((a, b, c), 1):
        state.publish(
            Discovery(
                id=f"{task.id}:1",
                task_id=task.id,
                generation=1,
                commit=task.id,
                report=TurnReport(
                    status="blocked" if index == 2 else "complete",
                    summary=f"<script>{index}</script>",
                ),
                receipt=Receipt(
                    commit=task.id,
                    valid=index < 3,
                    score=index if index < 3 else float("nan"),
                    evidence="Do not include raw evaluator output",
                ),
            )
        )
    for group in ("group-1", "group-2"):
        state.groups[group].component = "A&B"
    views = dashboard_views(state)
    global_view = json.loads(views["dashboard.json"])
    component = global_view["components"]["A&B"]
    assert component["counts"]["running"] == 1
    assert component["counts"]["blocked"] == 1
    assert component["counts"]["reports"] == 2
    assert component["best"] == {"report": f"task-{winner}:1", "score": winner}
    assert global_view["components"]["default"]["best"] is None
    assert global_view["best"]["score"] == (2 if direction == "maximize" else 0)
    assert global_view["pending_decisions"] == 3
    local = views["dashboard-group-1.json"]
    assert set(json.loads(local)["tasks"]) == {"task-1", "task-4"}
    assert "task-2" not in local and "sibling" not in local
    assert "task-3" not in local
    assert "<script>" not in views["dashboard.html"]
    assert "&lt;script&gt;" in views["dashboard.html"]
    assert "<img" not in views["dashboard.html"]
    assert "A&amp;B" in views["dashboard.html"]
    assert all("raw evaluator output" not in text for text in views.values())
    assert all("private note" not in text for text in views.values())

    state.imports["group-1"] = ["task-2:1"]
    snapshot = state.model_dump_json()
    views = dashboard_views(state)
    assert json.loads(views["dashboard-group-1.json"])["imports"] == ["task-2:1"]
    assert "sibling" not in views["dashboard-group-1.json"]
    assert 'id="task-2:1"' in views["dashboard.html"]
    assert 'href="#task-2:1"' in views["dashboard.html"]
    assert state.model_dump_json() == snapshot
    assert dashboard_views(SearchState.model_validate_json(snapshot)) == views
