"""Controller invariants for group requests, independent of models or storage."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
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


def team(count=6, **changes):
    settings = dict(initial_workers=count, group_count=3, group_requests=True)
    settings.update(changes)
    state = SearchState(
        run_id="test", contract="same", baseline="base", limits=Limits(**settings)
    )
    state.seed(InitialPlan(objectives=[f"work {i}" for i in range(count)]))
    return state, state.reserve()


def request(key="weights.v1", to="group-2", text="private layout request"):
    return GroupRequest(to_group=to, key=key, text=text)


def answer(rid):
    return RequestResult(request_id=rid, text="private outcome")


def publish(state, task, *, status="continue", receipt=None, **report):
    d = Discovery(
        id=f"{task.id}:{task.turns}",
        task_id=task.id,
        generation=task.turns,
        commit="fixed",
        report=TurnReport(status=status, summary="experiment", **report),
        receipt=receipt,
    )
    state.publish(d)
    return d


def restored(state):
    return SearchState.model_validate_json(state.model_dump_json())


def test_default_contract_and_no_bypass_via_worker_fields():
    for off in ({"peer_scope": "off"}, {"group_count": 1}):
        with pytest.raises(ValueError, match="group_requests"):
            team(**off)
    state, (a, *_) = team(group_requests=False)
    assert "group_requests" not in state.limits.model_dump()
    assert "requests" not in state.public_catalog()
    with pytest.raises(ValueError, match="disabled"):
        state.post_request(a.id, 1, request())
    publish(state, a, requests=[request()])
    assert not state.requests
    assert "private" not in state.model_dump_json()
    assert "requests" not in restored(state).public_catalog()


def test_single_claim_dedup_isolated_routes_and_explicit_handoff():
    state, (a, b, c, d, e, f) = team()
    rid = state.post_request(a.id, 1, request())
    assert state.post_request(a.id, 1, request()) == rid
    assert state.post_request(c.id, 1, request()) == rid
    assert state.requests[rid].requesters == [a.id, c.id]
    with pytest.raises(ValueError, match="different"):
        state.post_request(d.id, 1, request(text="other question"))
    with pytest.raises(ValueError, match="another"):
        state.post_request(b.id, 1, request())
    with pytest.raises(ValueError, match="another"):
        state.post_request(a.id, 1, request(to="group-9"))
    assert state.request_view(f.id, 1) == []
    assert state.request_view(d.id, 1) == []
    assert state.request_view(b.id, 1)[0]["requesters"] == []
    assert state.request_view(a.id, 1)[0]["requesters"] == [a.id]
    with pytest.raises(ValueError, match="unavailable"):
        state.claim_request(a.id, 1, rid)

    def send(src, dst, ident=rid, client="hint", reply_to=None):
        return state.send_peer(
            src.id,
            1,
            client,
            PeerMessage(
                to_task=dst.id, text="private note", request_id=ident, reply_to=reply_to
            ),
        )

    with pytest.raises(ValueError, match="disallowed"):
        send(a, b)
    state.claim_request(b.id, 1, rid)
    state.claim_request(b.id, 1, rid)
    assert state.request_view(b.id, 1)[0]["requesters"] == [a.id, c.id]
    assert state.request_view(e.id, 1) == []
    with pytest.raises(ValueError, match="already claimed"):
        state.claim_request(e.id, 1, rid)
    with pytest.raises(ValueError, match="not held"):
        state.release_request(e.id, 1, rid)
    for src, dst in [(a, e), (a, c), (f, b), (e, a), (b, d)]:
        with pytest.raises(ValueError, match="disallowed"):
            send(src, dst)
    with pytest.raises(ValueError, match="disallowed"):
        send(a, b, None)
    first = send(a, b)
    assert first == send(a, b)
    with pytest.raises(ValueError, match="reused"):
        send(a, b, None)
    state.offer_peers(b.id, 1, [first])
    send(b, a, reply_to=first)
    state.release_request(b.id, 1, rid)
    with pytest.raises(ValueError, match="disallowed"):
        send(b, a, client="released")
    state.claim_request(e.id, 1, rid)
    assert state.peer_inbox(e.id, 1) == []
    state = restored(state)
    send(e, c)
    assert state.request_view(a.id, 1)[0]["owner"] == e.id
    assert state.request_view(c.id, 1)[0]["owner"] == e.id
    publish(state, b, request_results=[answer(rid)])
    assert state.requests[rid].result is None
    publish(state, e, request_results=[answer(rid)])
    assert state.requests[rid].result.report_id == e.id + ":1"
    with pytest.raises(ValueError, match="disallowed"):
        send(a, e, client="late")
    assert restored(state).requests[rid].status == "resolved"
    assert not any(state.imports.values())


@pytest.mark.parametrize(
    ("receipt", "valid", "score"),
    [
        (None, None, None),
        (
            Receipt(commit="fixed", valid=False, score=999, evidence="raw failure"),
            False,
            None,
        ),
        (
            Receipt(commit="fixed", valid=True, score=1.8, evidence="raw success"),
            True,
            1.8,
        ),
    ],
)
def test_return_independent_of_mail_capacity_reoffered_until_publish(
    receipt, valid, score
):
    state, (a, b, c, d, _, f) = team(peer_inbox_limit=1, max_turns_per_task=4)
    rid = state.post_request(a.id, 1, request())
    state.post_request(c.id, 1, request())
    state.claim_request(b.id, 1, rid)
    state.send_peer(d.id, 1, "full", PeerMessage(to_task=a.id, text="private peer"))
    dsc = publish(
        state, b, status="complete", receipt=receipt, request_results=[answer(rid)]
    )
    assert (
        dsc.report.request_results and not state.reports[dsc.id].report.request_results
    )
    assert len(state.peer_inbox(a.id, 1)) == 1
    assert state.post_request(f.id, 1, request()) == rid
    assert state.request_view(d.id, 1) == []
    expected = dict(
        text="private outcome",
        report_id=dsc.id,
        commit="fixed",
        valid=valid,
        score=score,
    )
    for who in (a, c, f):
        (card,) = state.request_view(who.id, 1, offer=True)
        assert card["result"] == expected
        assert card["requesters"] == [who.id]
        assert not state.visible_report_ids(who.group_id)
        assert "raw" not in json.dumps(card)
    assert "private" not in json.dumps(state.public_catalog())
    assert "private" not in json.dumps(state.group_catalog(b.group_id))
    state.fail(c.id, 1, "retry")
    publish(state, a)
    state = restored(state)
    state.reserve()
    assert not state.request_view(a.id, 2, offer=True)
    assert state.request_view(a.id, 2)[0]["result"] == expected
    assert state.request_view(c.id, 2, offer=True)[0]["result"] == expected
    assert not any(state.imports.values())


def test_report_claim_and_result_need_distinct_attempts_and_valid_commit():
    state, (a, b, _, _, e, _) = team()
    publish(state, a, requests=[request()])
    (rid,) = state.requests
    for actor in (b, e):
        publish(state, actor, claim_requests=[rid], request_results=[answer(rid)])
    assert state.requests[rid].owner == b.id
    assert not state.requests[rid].result
    old = [state.reports[key].report for key in state.reports]
    assert all(not (r.requests or r.claim_requests or r.request_results) for r in old)
    state.reserve()
    state = restored(state)
    owner = state.tasks[b.id]
    with pytest.raises(ValueError, match="different commit"):
        publish(
            state,
            owner,
            receipt=Receipt(commit="wrong", valid=False),
            request_results=[answer(rid)],
        )
    assert not state.requests[rid].result
    publish(state, owner, status="blocked", request_results=[answer(rid)])
    assert state.requests[rid].result.report_id == f"{b.id}:2"


@pytest.mark.parametrize(
    "reason",
    [
        "blocked",
        "pause",
        "pause_ready",
        "expired",
        "failed",
        "interrupted",
        "complete",
        "release",
    ],
)
def test_unfinished_claim_returns_to_group(reason):
    state, (a, b, _, _, e, _) = team(max_turns_per_task=1 if reason == "expired" else 3)
    rid = state.post_request(a.id, 1, request())
    state.claim_request(b.id, 1, rid)
    if reason == "interrupted":
        state = restored(state)
        state.recover()
        state.reserve()
    elif reason == "failed":
        state.fail(b.id, 1, "retry")
    elif reason == "pause":
        state._pause(state.tasks[b.id])
        publish(state, b)
    elif reason == "pause_ready":
        publish(state, b)
        state._pause(state.tasks[b.id])
    elif reason == "release":
        publish(state, b, release_requests=[rid])
    else:
        publish(state, b, status="continue" if reason == "expired" else reason)
    state = restored(state)
    assert state.requests[rid].status == "open"
    with pytest.raises(ValueError, match="stale"):
        state.claim_request(b.id, 1, rid)
    state.claim_request(e.id, state.tasks[e.id].turns, rid)
    assert state.requests[rid].owner == e.id


def test_bounded_queue_paging_and_independent_target_keys():
    state, tasks = team(count=16, max_workers=16)
    a, b, c = tasks[:3]
    rid = state.post_request(b.id, 1, request(to="group-1"))
    assert state.post_request(a.id, 1, request(to="group-3")) != rid
    for actor in [task for task in tasks if task.group_id != "group-2" and task != a][
        :8
    ]:
        for idx in range(4):
            state.post_request(actor.id, 1, request(f"{actor.id}:{idx}"))
    with pytest.raises(ValueError, match="outstanding"):
        state.post_request(c.id, 1, request("extra"))
    with pytest.raises(ValueError, match="queue full"):
        state.post_request(a.id, 1, request("extra"))
    assert len(state.request_view(b.id, 1)) == 8
    first = state.request_view(b.id, 1)[1]["id"]
    second = state.request_view(b.id, 1, offset=8)[0]["id"]
    state.claim_request(b.id, 1, second)
    with pytest.raises(ValueError, match="current claim"):
        state.claim_request(b.id, 1, first)
    assert len(restored(state).requests) == 34


def test_restoring_invalid_ticket_or_private_report_is_rejected():
    state, (a, b, *_) = team()
    rid = state.post_request(a.id, 1, request())
    state.claim_request(b.id, 1, rid)
    publish(state, a)
    publish(state, b, status="complete", request_results=[answer(rid)])
    for patch in [
        {"to_group": a.group_id},
        {"requesters": [a.id, a.id]},
        {"owner": a.id, "claimants": [a.id]},
        {"result": {"report_id": a.id + ":1", "text": "forged"}},
        {"offered": {a.id: b.id + ":1"}},
    ]:
        raw = state.model_dump(mode="json")
        raw["requests"][rid].update(patch)
        with pytest.raises(ValueError):
            SearchState.model_validate(raw)
    raw = state.model_dump(mode="json")
    raw["reports"][a.id + ":1"]["report"]["requests"] = [request().model_dump()]
    with pytest.raises(ValueError, match="private requests"):
        SearchState.model_validate(raw)


@pytest.mark.parametrize("resolve", [True, False])
def test_closed_channel_withdraws_stale_hints_and_frees_capacity(resolve):
    state, (a, b, _, d, e, _) = team(peer_inbox_limit=1)
    rid = state.post_request(a.id, 1, request())
    state.claim_request(b.id, 1, rid)
    for sender, target in ((a, b), (b, a)):
        note = PeerMessage(to_task=target.id, request_id=rid, text="old owner only")
        ident = state.send_peer(sender.id, 1, "inflight", note)
        state.offer_peers(target.id, 1, [ident])
    if resolve:
        publish(state, b, request_results=[answer(rid)])
    else:
        state.release_request(b.id, 1, rid)
        state.claim_request(e.id, 1, rid)
        assert not state.peer_inbox(e.id, 1)
        assert not state.peer_inbox(b.id, 1)
        publish(state, b)
    state = restored(state)
    assert not state.peer_inbox(a.id, 1)
    state.send_peer(d.id, 1, "new", PeerMessage(to_task=a.id, text="new note"))
    publish(state, a)
    assert len(restored(state)._inboxes[a.id]) == 1


def test_owner_sees_claim_even_with_a_full_page_of_results():
    state, (a, b, c, *_) = team(count=6, max_turns_per_task=10)
    for i in range(8):
        rid = state.post_request(a.id, 1, request(str(i)))
        owner = state.tasks[b.id]
        state.claim_request(owner.id, owner.turns, rid)
        publish(state, owner, request_results=[answer(rid)])
        state.reserve()
    rid = state.post_request(c.id, 1, request("other", to=a.group_id))
    state.claim_request(a.id, 1, rid)
    cards = state.request_view(a.id, 1, offer=True)
    assert len(cards) == 8 and cards[0]["id"] == rid and cards[0]["owner"] == a.id
    publish(state, a)
    state.reserve()
    assert len(state.request_view(a.id, 2, offer=True)) == 2
