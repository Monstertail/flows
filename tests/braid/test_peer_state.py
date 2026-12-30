"""Task-scoped messaging, publication and delayed coordinator controls."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_context import build_context
from braid_state import (
    Decision,
    DecisionRecord,
    Discovery,
    InitialPlan,
    Limits,
    PeerMessage,
    Proposal,
    Receipt,
    SearchState,
    Task,
    TurnReport,
)


def frontier(**limits) -> tuple[SearchState, list[Task]]:
    state = SearchState(
        run_id="peer-run", contract="same", baseline="base", limits=Limits(**limits)
    )
    state.seed(InitialPlan(objectives=["one", "two", "three"]))
    return state, state.reserve()


def result(sender: Task, *messages: PeerMessage, status: str = "continue") -> Discovery:
    return Discovery(
        id=f"{sender.id}:{sender.turns}",
        task_id=sender.id,
        generation=sender.turns,
        commit="candidate",
        report=TurnReport(
            status=status, summary="public finding", messages=list(messages)
        ),
    )


def test_report_routes_only_unicast_even_when_source_and_target_share_catalog() -> None:
    state, (sender, target, other) = frontier()
    note = PeerMessage(to_task=target.id, text="private observation")
    report = result(sender, note)
    state.publish(report)

    assert report.report.messages == [note]  # caller's original object
    assert not state.reports[report.id].report.messages
    assert state.peer_inbox(other.id, 1) == []
    before = state.model_dump_json()
    inbox = state.peer_inbox(target.id, 1)
    assert inbox == [
        {
            "id": next(iter(state.peer_messages)),
            "from_task": sender.id,
            "from_attempt": report.id,
            "to_task": target.id,
            "text": note.text,
            "reply_to": None,
        }
    ]
    inbox[0]["text"] = "mutated"
    assert state.model_dump_json() == before
    assert note.text in before
    group = state.group_catalog(target.group_id)
    assert "messages" not in group["reports"][report.id]["report"]
    for view in (group, state.public_catalog(), build_context(group, query="public")):
        assert note.text not in json.dumps(view)


def test_scope_directory_and_messages_never_import_reports() -> None:
    state, (sender, remote, local) = frontier(group_count=2)
    assert state.peer_directory(sender.id) == [
        {"task_id": local.id, "group_id": local.group_id, "status": "running"}
    ]
    note = PeerMessage(to_task=remote.id, text="private")
    with pytest.raises(ValueError, match="disallowed"):
        state.send_peer(sender.id, 1, "ask", note)
    state.publish(result(sender, note, PeerMessage(to_task=local.id, text="ok")))
    assert state.peer_inbox(remote.id, 1) == []
    assert len(state.peer_inbox(local.id, 1)) == 1
    assert sum(e["kind"] == "peer_rejected" for e in state.events) == 2

    state, (sender, remote, local) = frontier(group_count=2, peer_scope="global")
    assert state.peer_directory(sender.id, offset=1)[0]["task_id"] == local.id
    report = result(sender, note)
    state.publish(report)
    assert state.peer_inbox(remote.id, 1)[0]["text"] == note.text
    assert not state.visible_report_ids(remote.group_id)
    assert report.id not in state.group_catalog(remote.group_id)["reports"]
    assert not state.imports[remote.group_id]
    assert not state.delivered


def test_live_retries_reply_routing_and_exact_acknowledgement() -> None:
    state, (sender, target, other) = frontier()
    first = PeerMessage(to_task=target.id, text="first")
    ident = state.send_peer(sender.id, 1, "ask", first)
    assert state.send_peer(sender.id, 1, "ask", first) == ident
    assert len(state.peer_messages) == 1
    with pytest.raises(ValueError, match="reused"):
        state.send_peer(
            sender.id, 1, "ask", PeerMessage(to_task=other.id, text="change")
        )
    with pytest.raises(ValueError, match="invalid peer message offer"):
        state.offer_peers(other.id, 1, [ident])
    reply = PeerMessage(to_task=sender.id, text="got it", reply_to=ident)
    with pytest.raises(ValueError, match="received"):
        state.send_peer(target.id, 1, "answer", reply)
    assert state.offer_peers(target.id, 1, [ident, ident])
    assert not state.offer_peers(target.id, 1, [ident])
    with pytest.raises(ValueError, match="received"):
        state.send_peer(other.id, 1, "answer", reply)
    state.send_peer(target.id, 1, "answer", reply)
    assert state.peer_inbox(sender.id, 1)[0]["reply_to"] == ident
    second = state.send_peer(other.id, 1, "ask", first)
    assert state.offer_peers(target.id, 1, [ident, second])
    late = state.send_peer(sender.id, 1, "followup", first)
    assert [note["id"] for note in state.peer_inbox(target.id, 1)] == [
        ident,
        second,
        late,
    ]
    assert all(note.acknowledged_by is None for note in state.peer_messages.values())
    report = result(target)
    state.publish(report)
    assert state.peer_offers[report.id] == [ident, second]
    assert state.peer_messages[ident].acknowledged_by == report.id
    assert state.peer_messages[second].acknowledged_by == report.id
    assert not state.peer_messages[late].acknowledged_by
    assert not state.delivered
    state = SearchState.model_validate_json(state.model_dump_json())
    (retry,) = state.reserve()
    assert [note["id"] for note in state.peer_inbox(retry.id, 2)] == [late]
    with pytest.raises(ValueError, match="stale"):
        state.send_peer(target.id, 1, "old", reply)


def test_failed_publication_and_interruption_do_not_ack_or_send_report_notes() -> None:
    state, (sender, target, _) = frontier()
    note = PeerMessage(to_task=target.id, text="private")
    ident = state.send_peer(sender.id, 1, "ask", note)
    state.offer_peers(target.id, 1, [ident])
    report = result(target, PeerMessage(to_task=sender.id, text="not sent"))
    report.receipt = Receipt(commit="wrong", valid=False)
    before = state.model_dump_json()
    with pytest.raises(ValueError, match="different commit"):
        state.publish(report)
    assert state.model_dump_json() == before
    state = SearchState.model_validate_json(before)
    assert state.send_peer(sender.id, 1, "ask", note) == ident
    state.recover()
    _, retry, _ = state.reserve()
    assert retry.id == target.id and retry.turns == 2
    assert state.peer_inbox(retry.id, 2)[0]["id"] == ident
    assert not state.peer_messages[ident].acknowledged_by
    state.offer_peers(retry.id, 2, [ident])
    state.publish(result(retry))
    assert state.peer_messages[ident].acknowledged_by == f"{retry.id}:2"
    assert SearchState.model_validate_json(state.model_dump_json()) == state


@pytest.mark.parametrize("terminal", ["complete", "blocked", "failed", "expired"])
def test_unseen_mail_expires_only_when_recipient_finishes(terminal: str) -> None:
    state, (sender, target, _) = frontier(max_turns_per_task=1)
    note = PeerMessage(to_task=target.id, text="private")
    ident = state.send_peer(sender.id, 1, "ask", note)
    if terminal == "failed":
        state.fail(target.id, 1, "error", retry=False)
    else:
        state.publish(
            result(target, status="continue" if terminal == "expired" else terminal)
        )
    assert state.peer_messages[ident].expired
    assert state.peer_messages[ident].acknowledged_by is None
    assert any(e["kind"] == "peer_expired" for e in state.events)
    assert state.send_peer(sender.id, 1, "ask", note) == ident
    with pytest.raises(ValueError, match="closed"):
        state.send_peer(sender.id, 1, "new", note)


def test_live_and_report_sends_share_limits_and_rejections_redact_payloads() -> None:
    state, (sender, target, other) = frontier(
        peer_inbox_limit=1, max_peer_messages_per_turn=1
    )
    note = PeerMessage(to_task=target.id, text="private")
    state.send_peer(sender.id, 1, "ask", note)
    with pytest.raises(ValueError, match="inbox full"):
        state.send_peer(other.id, 1, "ask", note)
    with pytest.raises(ValueError, match="client ID"):
        state.send_peer(sender.id, 1, "bad key", note)
    state.publish(result(sender, PeerMessage(to_task=other.id, text="private")))
    assert len(state.peer_messages) == 1
    assert any(e.get("reason") == "peer send budget exhausted" for e in state.events)
    assert "private" not in json.dumps(state.public_catalog())

    state, (sender, target, _) = frontier(peer_scope="off")
    assert not state.peer_directory(sender.id)
    state.publish(result(sender, note))
    assert not state.peer_messages
    assert not state.peer_inbox(target.id, 1)
    assert "private" not in state.model_dump_json()


def test_invalid_messages_and_corrupt_restores_are_rejected() -> None:
    state, (sender, target, other) = frontier()
    for text in ("", "   ", "x" * 513):
        with pytest.raises(ValueError):
            PeerMessage(to_task=target.id, text=text)
    note = PeerMessage(to_task=target.id, text="ok")
    with pytest.raises(ValueError):
        result(sender, *([note] * 17))
    with pytest.raises(ValueError, match="disallowed"):
        state.send_peer(target.id, 1, "self", note)
    invalid = note.model_copy(update={"text": "private" * 100})
    with pytest.raises(ValueError, match="invalid peer message"):
        state.send_peer(sender.id, 1, "bad", invalid)
    assert "private" not in json.dumps(state.public_catalog())
    ident = state.send_peer(sender.id, 1, "send", note)
    packed = state.model_dump(mode="json")
    packed["peer_offers"][f"{other.id}:1"] = [ident]
    with pytest.raises(ValueError, match="invalid peer offer"):
        SearchState.model_validate(packed)
    packed["peer_offers"] = {}
    packed["peer_messages"][ident]["from_attempt"] = f"{sender.id}:99"
    with pytest.raises(ValueError, match="invalid peer attempt"):
        SearchState.model_validate(packed)


def test_legacy_resume_and_queued_recipient_expiry() -> None:
    state, (sender,) = frontier(max_workers=1, max_turns_per_group=2)
    original = state.public_catalog()
    for key in ("peer_scope", "peer_inbox_limit", "max_peer_messages_per_turn"):
        original["limits"].pop(key)
    state = SearchState.model_validate(original)
    assert state.limits.peer_scope == "group"
    ident = state.send_peer(
        sender.id, 1, "queue", PeerMessage(to_task="task-3", text="try")
    )
    state.publish(result(sender, status="complete"))
    (last,) = state.reserve()
    assert last.id == "task-2"
    assert state.tasks["task-3"].status == "expired"
    assert state.peer_messages[ident].expired


def test_delayed_coordinator_filters_only_stale_controls_and_retains_audit_record() -> (
    None
):
    state, (sender, changed, same) = frontier()
    report = result(sender)
    state.publish(report)
    observed = state.model_copy(deep=True).tasks
    state.publish(result(changed))
    record = DecisionRecord(
        decision=Decision(
            pause=[changed.id, same.id],
            resume=[changed.id],
            prioritize=[changed.id, "task-4"],
            proposals=[Proposal(objective="followup", rationale="try this")],
            reason="manage frontier",
        ),
        policy="coordinator",
        input_hash="hash",
    )
    state.apply_decision(report.id, record, global_policy=True, observed_tasks=observed)
    assert state.decisions[report.id] == record
    assert state.tasks[same.id].pause_requested
    assert state.ready == [sender.id, changed.id, "task-4"]
    rejected = [e for e in state.events if e["kind"] == "control_not_applied"]
    assert len(rejected) == 4
    assert all(e["reason"].startswith("stale") for e in rejected)
