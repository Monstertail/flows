"""The optional global view is a directory of leads, never a report import."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_context import byte_size, digest_page, encode
from braid_dashboard import dashboard_views
from braid_requests import GroupRequest, RequestResult
from braid_state import (
    Discovery,
    InitialPlan,
    Limits,
    PeerMessage,
    Receipt,
    SearchState,
    TurnReport,
)


def test_digest_exposes_only_current_opt_in_notes_and_local_valid_scores():
    state = SearchState(
        run_id="demo",
        contract="demo",
        baseline="private-baseline",
        direction="minimize",
        limits=Limits(initial_workers=4, group_count=2, group_requests=True),
    )
    state.groups["group-2"].component = "compute"
    state.seed(InitialPlan(objectives=[f"private task {i}" for i in range(4)]))
    state.consider(Receipt(commit=state.baseline, valid=True, score=1))
    a, owner, b, other = state.reserve()
    request = GroupRequest(
        to_group=owner.group_id, key="private-key", text="private question"
    )
    rid = state.post_request(a.id, 1, request)
    state.claim_request(owner.id, 1, rid)
    state.send_peer(
        owner.id, 1, "test", PeerMessage(to_task=other.id, text="private hint")
    )

    def publish(task, score, **details):
        state.publish(
            Discovery(
                id=f"{task.id}:1",
                task_id=task.id,
                generation=1,
                commit="private-commit",
                receipt=Receipt(
                    commit="private-commit",
                    score=score,
                    valid=score is not None,
                    evidence="private evidence",
                ),
                report=TurnReport(
                    status="complete" if score is not None else "blocked",
                    summary="private summary",
                    findings=["private observations"],
                    tags=["private tags"],
                    **details,
                ),
            )
        )

    # Publication order differs from task order. The latest note must not
    # silently become the note for the local winner or vice versa.
    publish(b, 3, global_note="outdated")
    publish(a, 4, global_note="Check TP2", contradicts=["task-3:1", "missing"])
    publish(
        owner,
        None,
        request_results=[RequestResult(request_id=rid, text="private reply")],
    )
    snapshot = state.model_dump_json()
    views = dashboard_views(state, global_digest=True)
    raw = views.pop("dashboard-global.json")
    assert views == dashboard_views(state)
    assert "private" not in raw and "outdated" not in raw and rid not in raw
    digest = json.loads(raw)
    assert digest["direction"] == "minimize"
    assert digest["best_score"] == 1
    assert digest["pending_decisions"] == 3
    assert digest["request_counts"] == {"open": 0, "claimed": 0, "resolved": 1}
    assert digest["groups"]["group-1"] == {
        "component": "default",
        "counts": {"complete": 2, "turns": 2, "reports": 2},
        "best": {"report": "task-3:1", "score": 3},
        "latest": "task-1:1",
        "global_note": "Check TP2",
        "contradictions": 1,
    }
    assert digest["groups"]["group-2"] == {
        "component": "compute",
        "counts": {"blocked": 1, "running": 1, "turns": 2, "reports": 1},
        "best": None,
        "latest": "task-2:1",
        "contradictions": 0,
    }
    assert state.visible_report_ids("group-2") == ["task-2:1"]
    assert state.model_dump_json() == snapshot
    restored = SearchState.model_validate_json(snapshot)
    assert dashboard_views(restored, global_digest=True)["dashboard-global.json"] == raw

    publish(other, 0)
    new = json.loads(
        dashboard_views(state, global_digest=True)["dashboard-global.json"]
    )
    assert new["best_score"] == 0
    assert new["groups"]["group-2"]["best"] == {"report": "task-4:1", "score": 0}


def test_digest_paging_before_any_reports():
    state = SearchState(
        run_id="demo",
        contract="demo",
        baseline="base",
        limits=Limits(initial_workers=10, group_count=10),
    )
    digest = json.loads(
        dashboard_views(state, global_digest=True)["dashboard-global.json"]
    )
    assert "request_counts" not in digest
    assert digest["best_score"] is None
    first = digest_page(digest)
    assert first["groups"]["group-1"]["latest"] is None
    assert first["next_offset"] == len(first["groups"]) == 8
    last = digest_page(digest, first["next_offset"])
    assert last["next_offset"] is None
    assert list(first["groups"]) + list(last["groups"]) == list(state.groups)
    assert digest_page(digest, 100)["groups"] == {}
    with pytest.raises(ValueError, match="offset"):
        digest_page(digest, -1)


def test_dashboard_command_pages_only_the_sibling_digest_within_utf8_budget(tmp_path):
    # Exercise the exact single-file helper shipped to the HMZ scratch directory.
    source = Path(__file__).resolve().parents[2] / "braid" / "braid_context.py"
    helper = tmp_path / "braid_catalog.py"
    helper.write_bytes(source.read_bytes())
    catalog = tmp_path / "search-group-1.json"
    catalog.write_text("not a JSON document")
    (tmp_path / "dashboard.json").write_text('{"commit":"private"}')

    def read(offset=0, budget=1024, expected=0):
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                str(helper),
                "--catalog",
                str(catalog),
                "--max-bytes",
                str(budget),
                "dashboard",
                "--offset",
                str(offset),
            ],
            capture_output=True,
        )
        assert result.returncode == expected, result
        assert len(result.stdout) <= budget
        assert b"private" not in result.stdout
        return json.loads(result.stdout)

    assert "unavailable" in read(expected=2)["error"]
    target = tmp_path / "dashboard-global.json"
    target.write_text("[]")
    assert "invalid" in read(expected=2)["error"]
    note = "布局🧶" * 40
    digest = {
        "best_score": None,
        "groups": {f"group-{n}": {"global_note": note} for n in range(1, 6)},
    }
    target.write_text(encode(digest), encoding="utf-8")
    expected_page = digest_page(digest, max_bytes=1024)
    assert expected_page["next_offset"] == 2
    assert read() == expected_page
    assert read(budget=byte_size(expected_page)) == expected_page
    assert read(budget=byte_size(expected_page) - 1)["next_offset"] == 1
    second = read(expected_page["next_offset"])
    assert list(second["groups"]) == ["group-3", "group-4"]
    last = read(second["next_offset"])
    assert last["next_offset"] is None
    assert last["groups"] == {"group-5": {"global_note": note}}
    assert "offset" in read(-1, expected=2)["error"]
    assert "max_bytes" in read(budget=256, expected=2)["error"]
