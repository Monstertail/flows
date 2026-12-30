"""A request links task and report IDs without exporting the conversation."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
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


def test_request_dashboard_is_opt_in():
    state = SearchState(
        run_id="run", contract="demo", baseline="base", limits=Limits(group_count=2)
    )
    views = dashboard_views(state)
    assert "request_counts" not in json.loads(views["dashboard.json"])
    assert "requests" not in json.loads(views["dashboard-group-1.json"])
    assert "Cross-group requests" not in views["dashboard.html"]


def test_request_dashboard_tracks_shared_claim_without_spreading_private_data():
    state = SearchState(
        run_id="run",
        contract="demo",
        baseline="base",
        limits=Limits(initial_workers=4, group_count=4, group_requests=True),
    )
    state.seed(InitialPlan(objectives=["one", "two", "three", "four"]))
    a, owner, b, other = state.reserve()
    request = GroupRequest(
        to_group=owner.group_id, key="private-key", text="private request"
    )
    rid = state.post_request(a.id, 1, request)
    assert state.post_request(b.id, 1, request) == rid

    def check_views(status, **counts):
        snapshot = state.model_dump_json()
        views = dashboard_views(state)
        assert state.model_dump_json() == snapshot
        assert dashboard_views(SearchState.model_validate_json(snapshot)) == views
        assert json.loads(views["dashboard.json"])["request_counts"] == counts
        for view in views.values():
            assert "private" not in view
        card = {
            "to_group": owner.group_id,
            "owner": None if status == "open" else owner.id,
            "status": status,
            "report_id": "task-2:1" if status == "resolved" else None,
        }
        for task in (a, b, owner):
            group = json.loads(views[f"dashboard-{task.group_id}.json"])
            assert group["requests"] == {rid: card}
            assert not group["imports"]
        for sender, sibling in ((a, b), (b, a)):
            local = views[f"dashboard-{sender.group_id}.json"]
            assert sibling.id not in local
            assert "owner summary" not in local
        unrelated = views[f"dashboard-{other.group_id}.json"]
        assert rid not in unrelated
        assert owner.id not in unrelated
        assert json.loads(unrelated)["requests"] == {}
        html = views["dashboard.html"]
        for ident in (rid, a.id, b.id):
            assert f'id="{ident}"' in html
            assert f'href="#{ident}"' in html
        return html

    check_views("open", open=1, claimed=0, resolved=0)
    state.claim_request(owner.id, 1, rid)
    html = check_views("claimed", open=0, claimed=1, resolved=0)
    assert f'href="#{owner.id}"' in html
    state.send_peer(
        owner.id,
        1,
        "tip",
        PeerMessage(to_task=a.id, text="private hint", request_id=rid),
    )
    # One requester finishes before the result arrives. Its board still links
    # the answer even though it will receive no further worker prompts.
    state.publish(
        Discovery(
            id=f"{b.id}:1",
            task_id=b.id,
            generation=1,
            commit="peer",
            report=TurnReport(status="complete", summary="done"),
        )
    )
    state.publish(
        Discovery(
            id="task-2:1",
            task_id=owner.id,
            generation=1,
            commit="candidate",
            report=TurnReport(
                status="complete",
                summary="owner summary",
                request_results=[RequestResult(request_id=rid, text="private reply")],
            ),
            receipt=Receipt(commit="candidate", valid=False, evidence="private log"),
        )
    )
    html = check_views("resolved", open=0, claimed=0, resolved=1)
    assert 'href="#task-2:1"' in html
    assert 'id="task-2:1"' in html
