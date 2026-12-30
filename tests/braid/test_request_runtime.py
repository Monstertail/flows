"""Exercise cross-group requests through HMZ's real role, CLI and worktree paths."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from hmz.flows import CostExceeded, load
from hmz.runtime.flowing.fakes import FakeAgentDriver
from test_groups_runtime import assigned, write_candidate
from test_peer_runtime import line, peer
from test_runtime import FLOW, run_braid
from test_runtime import source as source

ASK = {"to_group": "group-2", "key": "layout.v1", "text": "Try a packed layout on h3."}
HINT = "Use the two-head reader."
ANSWER = "Packing worked for h3."


async def test_live_group_claim_opens_only_one_route_and_returns_checked_result(
    source, tmp_path
):
    posted = asyncio.Event()
    sent = asyncio.Event()
    replied = asyncio.Event()
    received = {}
    journal = tmp_path / "live.jsonl"

    async def worker(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        token = line(prompt, "PEER LEASE")
        groups = json.loads(line(prompt, "GROUP DIRECTORY"))
        assert groups == await peer(session, token, "groups")
        assert task["group_id"] not in groups
        write_candidate(session, 7 if task["id"] == "task-2" else 2)
        if task["id"] == "task-1":
            assert groups["group-2"] == "packing"
            receipt = await peer(session, token, "request", **ASK)
            assert receipt == await peer(session, token, "request", **ASK)
            posted.set()
            await sent.wait()
            (hint,) = await peer(session, token, "inbox")
            assert hint["request_id"] == receipt["id"] and hint["text"] == HINT
            await peer(
                session,
                token,
                "send",
                client_id="reply",
                to_task="task-2",
                request_id=receipt["id"],
                reply_to=hint["id"],
                text="Confirmed for h3.",
            )
            replied.set()
            # An independent pipeline freezes and evaluates the other task.
            while True:
                (card,) = await peer(session, token, "requests")
                if card["status"] == "resolved":
                    received.update(card["result"])
                    break
                await asyncio.sleep(0.02)
        elif task["id"] == "task-2":
            await posted.wait()
            (card,) = await peer(session, token, "requests")
            rid = card["id"]
            assert card["text"] == ASK["text"] and card["status"] == "open"
            assert await peer(session, token, "requests", offset="8") == []
            await peer(session, token, "claim", request_id=rid)
            await peer(session, token, "release", request_id=rid)
            claim = await peer(session, token, "claim", request_id=rid)
            assert claim["owner"] == task["id"]
            await peer(
                session,
                token,
                "send",
                client_id="hint",
                to_task="task-1",
                text=HINT,
                request_id=rid,
            )
            sent.set()
            await replied.wait()
            (reply,) = await peer(session, token, "inbox")
            assert reply["request_id"] == rid and reply["text"] == "Confirmed for h3."
            return output_schema(
                status="complete",
                summary="Shared layout tested",
                request_results=[{"request_id": rid, "text": ANSWER}],
            )
        else:
            await sent.wait()
            assert ASK["text"] not in prompt and HINT not in prompt
            assert await peer(session, token, "requests") == []
            assert await peer(session, token, "inbox") == []
        return output_schema(status="complete", summary="Independent check")

    async with asyncio.timeout(40):
        result = await run_braid(
            source,
            FakeAgentDriver(reply=worker),
            count=3,
            params={
                "group_requests": True,
                "group_count": 3,
                "max_workers": 3,
                "components": {"group-2": "packing"},
            },
            journal=journal,
        )
    assert set(result["reports"]) == {"task-1:1", "task-2:1", "task-3:1"}
    assert received["text"] == ANSWER and received["report_id"] == "task-2:1"
    assert received["commit"] == result["reports"]["task-2:1"]["commit"]
    assert received["valid"] and received["score"] == 7
    assert not any(result["imports"].values())
    assert all(t not in json.dumps(result) for t in (ASK["text"], ANSWER, HINT))
    states = [
        row["value"]
        for row in map(json.loads, journal.read_text().splitlines())
        if row.get("t") == "set" and row.get("key") == "braid"
    ]
    # A claim was durable while the claimant was still running.
    assert any(
        ticket["owner"] == "task-2" and "task-2:1" not in state["reports"]
        for state in states
        for ticket in state.get("requests", {}).values()
    )


async def test_report_only_workers_claim_then_receive_once_without_policy_leaks(source):
    delivered = []
    policy = FakeAgentDriver(
        reply=lambda prompt, *, output_schema, **_: output_schema(
            reason="continue locally"
        )
    )

    def worker(prompt, *, output_schema, **_):
        task, _, command = assigned(prompt)
        assert "PEER LEASE" not in prompt
        inbox = json.loads(line(prompt, "PEER INBOX"))
        cards = json.loads(line(prompt, "GROUP REQUESTS"))
        attempt = task["turns"]
        if task["id"] == "task-1":
            if attempt == 1:
                assert cards == []
                return output_schema(
                    status="continue", summary="Need help", requests=[ASK]
                )
            if attempt == 2:
                (ticket,) = cards
                assert ticket["status"] == "claimed" and ticket["owner"] == "task-2"
                return output_schema(
                    status="continue",
                    summary="Check consumer",
                    messages=[
                        {"to_task": "task-2", "request_id": ticket["id"], "text": HINT}
                    ],
                )
            if attempt == 3:
                (ticket,) = cards
                assert ticket["result"]["text"] == ANSWER
                delivered.append(ticket["result"]["report_id"])
                scratch = Path(command[command.index("--catalog") + 1]).parent
                for path in scratch.glob("*.json"):
                    assert all(
                        t not in path.read_text() for t in (HINT, ANSWER, ASK["text"])
                    )
                return output_schema(status="continue", summary="Retest")
            assert attempt == 4 and not cards
            return output_schema(status="complete", summary="Done")
        (ticket,) = cards
        assert ticket["text"] == ASK["text"]
        if attempt == 1:
            return output_schema(
                status="continue", summary="Will check", claim_requests=[ticket["id"]]
            )
        assert ticket["owner"] == task["id"] and inbox[0]["text"] == HINT
        return output_schema(
            status="complete",
            summary="Independent report",
            request_results=[{"request_id": ticket["id"], "text": ANSWER}],
        )

    result = await run_braid(
        source,
        FakeAgentDriver(harness="litellm", reply=worker),
        count=2,
        agents={"coordinator": policy},
        params={
            "group_count": 2,
            "group_requests": True,
            "max_workers": 1,
            "max_turns_per_task": 4,
            "async_coordinator": True,
            "policy_flow": ":model_policy",
        },
    )
    assert len(result["reports"]) == 6, result["events"]
    assert delivered == ["task-2:2"]
    assert len(policy.prompts) == 6
    assert all(not item["error"] for item in result["decisions"].values())
    for private in (ASK["text"], ANSWER, HINT):
        assert private not in json.dumps(result)
        assert all(private not in prompt for prompt in policy.prompts)


async def test_group_commands_absent_by_default(source):
    def worker(prompt, *, output_schema, session, **_):
        assert "GROUP REQUESTS:" not in prompt and "GROUP DIRECTORY:" not in prompt
        cli = next(cli for cli in session.shelved if cli.name == "braid-peer")
        assert {cmd.name for cmd in cli.commands} == {"send", "peers", "inbox"}
        return output_schema(status="complete", summary="Opted out")

    result = await run_braid(
        source,
        FakeAgentDriver(reply=worker),
        count=2,
        params={"group_count": 2},
    )
    assert len(result["reports"]) == 2, result["events"]


@pytest.mark.parametrize(
    "params", [{"group_count": 1}, {"group_count": 2, "peer_scope": "off"}]
)
def test_invalid_request_options_fail_before_launch(params):
    with pytest.raises(ValueError):
        load(f"{FLOW}:braid").expected_params(group_requests=True, **params)


async def test_two_requesters_and_two_competing_claimants_get_one_owner(source):
    phase = asyncio.Barrier(4)
    request_ids = {}
    attempts = {}
    owners_seen = {}

    async def worker(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        ident = task["id"]
        token = line(prompt, "PEER LEASE")
        if task["group_id"] == "group-1":
            request_ids[ident] = (await peer(session, token, "request", **ASK))["id"]
        await phase.wait()
        (card,) = await peer(session, token, "requests")
        assert card["status"] == "open"
        # A claim removes the card from the other group member's queue.
        await phase.wait()
        route = ["--lease", token, "--request-id", card["id"]]
        if task["group_id"] == "group-2":
            code, _, _ = await session.run_cli(["braid-peer", "claim", *route])
            attempts[ident] = code
        await phase.wait()
        if ident in request_ids:
            (card,) = await peer(session, token, "requests")
            owners_seen[ident] = card["owner"]
        elif attempts[ident] != 0:
            code, _, _ = await session.run_cli(
                [
                    "braid-peer",
                    "send",
                    *route,
                    "--client-id",
                    "intrude",
                    "--to-task",
                    "task-1",
                    "--text",
                    HINT,
                ]
            )
            assert code != 0
        # Check routes while the claim is still live.
        await phase.wait()
        if attempts.get(ident) == 0:
            return output_schema(
                status="complete",
                summary="Tested once",
                request_results=[{"request_id": card["id"], "text": ANSWER}],
            )
        return output_schema(status="complete", summary="Other work")

    async with asyncio.timeout(40):
        result = await run_braid(
            source,
            FakeAgentDriver(reply=worker),
            count=4,
            params={
                "max_total_tasks": 4,
                "max_workers": 4,
                "group_count": 2,
                "group_requests": True,
            },
        )
    assert len(result["reports"]) == 4, result["events"]
    assert len(attempts) == 2
    (winner,) = [ident for ident, code in attempts.items() if code == 0]
    (ticket,) = result["requests"].values()
    assert set(request_ids.values()) == set(result["requests"])
    assert set(ticket["requesters"]) == set(owners_seen) == {"task-1", "task-3"}
    assert set(owners_seen.values()) == {winner}
    assert ticket["owner"] == winner and ticket["report_id"] == f"{winner}:1"
    assert [
        e["recipients"] for e in result["events"] if e["kind"] == "request_resolved"
    ] == [2]


async def test_budget_resume_reassigns_unfinished_claim_without_replaying_sender(
    source, tmp_path
):
    stale = []

    async def worker(prompt, *, output_schema, session, **_):
        task, _, _ = assigned(prompt)
        token = line(prompt, "PEER LEASE")
        cards = json.loads(line(prompt, "GROUP REQUESTS"))
        if task["id"] == "task-1":
            if task["turns"] == 1:
                return output_schema(status="continue", summary="Filed", requests=[ASK])
            assert cards[0]["result"]["report_id"] == "task-4:1"
        elif task["group_id"] == "group-2" and task["turns"] == 1:
            (card,) = cards
            assert card["status"] == "open"
            if stale:
                code, _, _ = await session.run_cli(
                    ["braid-peer", "requests", "--lease", stale[0]]
                )
                assert code != 0
            await peer(session, token, "claim", request_id=card["id"])
            if task["id"] == "task-2":
                stale.append(token)
                raise CostExceeded("interrupted claimant")
            return output_schema(
                status="complete",
                summary="Reassigned",
                request_results=[{"request_id": card["id"], "text": ANSWER}],
            )
        else:
            assert not cards
        return output_schema(status="complete", summary="Done")

    args = {
        "count": 4,
        "journal": tmp_path / "resume.jsonl",
        "params": {
            "group_requests": True,
            "group_count": 2,
            "max_total_tasks": 4,
            "max_workers": 1,
            "max_turns_per_task": 2,
        },
    }
    actor = FakeAgentDriver(reply=worker)
    with pytest.raises(CostExceeded, match="interrupted claimant"):
        await run_braid(source, actor, **args)
    restored = await run_braid(source, actor, resume=True, **args)
    assert len(actor.prompts) == 6
    assert set(restored["reports"]) == {
        "task-1:1",
        "task-3:1",
        "task-4:1",
        "task-1:2",
        "task-2:2",
    }
    (ticket,) = restored["requests"].values()
    assert ticket["status"] == "resolved" and ticket["owner"] == "task-4"
