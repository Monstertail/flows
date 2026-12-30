"""Check targeted mail through HMZ's actual CLI bindings and Git worktrees."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from hmz.runtime.flowing.fakes import FakeAgentDriver
from test_groups_runtime import assigned, write_candidate
from test_runtime import run_braid
from test_runtime import source as source


def line(prompt: str, label: str) -> str:
    return prompt.split(f"\n{label}: ", 1)[1].splitlines()[0]


async def peer(session, lease: str, command: str, **options: str):
    argv = ["braid-peer", command, "--lease", lease]
    for name, value in options.items():
        argv.extend([f"--{name.replace('_', '-')}", value])
    code, out, err = await session.run_cli(argv)
    assert code == 0, err
    return json.loads(out)


def check_public_views(command: list[str], private_text: str) -> None:
    scratch = Path(command[command.index("--catalog") + 1]).parent
    for name in (
        "search.json",
        "search-group-1.json",
        "dashboard.json",
        "dashboard-group-1.json",
        "dashboard.html",
    ):
        assert private_text not in (scratch / name).read_text(), name


@pytest.mark.asyncio
async def test_live_peer_reaches_only_the_addressed_worker_before_sender_finishes(
    source,
):
    started = asyncio.Barrier(3)
    sent = asyncio.Event()
    answered = asyncio.Event()
    leases = {}
    inboxes = {}
    note = "private live measurement tip"
    reply = "private reply"
    delivery = {}

    async def worker(prompt, *, output_schema, session, **_):
        task, _, command = assigned(prompt)
        ident = task["id"]
        assert line(prompt, "PEER COMMAND") == "braid-peer"
        token = line(prompt, "PEER LEASE")
        if task["turns"] == 1:
            leases[ident] = token
            await started.wait()
        if task["turns"] == 2:
            assert ident == "task-2"
            assert token != leases[ident]
            code, _, _ = await session.run_cli(
                ["braid-peer", "inbox", "--lease", leases[ident]]
            )
            assert code != 0
            assert await peer(session, token, "inbox") == []
            assert note not in prompt
            check_public_views(command, note)
            check_public_views(command, reply)
        elif ident == "task-1":
            peers = await peer(session, token, "peers")
            assert {p["task_id"] for p in peers} == {"task-2", "task-3"}
            delivery.update(
                await peer(
                    session,
                    token,
                    "send",
                    client_id="hint",
                    to_task="task-2",
                    text=note,
                )
            )
            sent.set()
            await answered.wait()
            inboxes[ident] = await peer(session, token, "inbox")
        else:
            await sent.wait()
            inboxes[ident] = await peer(session, token, "inbox")
            if ident == "task-2":
                await peer(
                    session,
                    token,
                    "send",
                    client_id="answer",
                    to_task="task-1",
                    text=reply,
                    reply_to=inboxes[ident][0]["id"],
                )
                answered.set()
        write_candidate(session, task["turns"] + 1)
        return output_schema(
            status="continue"
            if ident == "task-2" and task["turns"] == 1
            else "complete",
            summary="Checked local candidate",
        )

    async with asyncio.timeout(15):
        result = await run_braid(
            source,
            FakeAgentDriver(reply=worker),
            count=3,
            params={"max_workers": 3, "max_turns_per_task": 2},
        )
    expected = {"task-1:1", "task-2:1", "task-3:1", "task-2:2"}
    assert set(result["reports"]) == expected, result["events"]
    assert note not in json.dumps(result) and reply not in json.dumps(result)
    assert len(set(leases.values())) == 3
    assert inboxes["task-3"] == []
    (message,) = inboxes["task-2"]
    assert message["id"] == delivery["id"]
    assert message["from_task"] == "task-1"
    assert message["text"] == note
    (response,) = inboxes["task-1"]
    assert response["from_task"] == "task-2"
    assert response["reply_to"] == delivery["id"]
    assert response["text"] == reply


@pytest.mark.asyncio
async def test_report_mail_reaches_next_dispatch_once_without_entering_catalogs(source):
    note = "private deferred measurement tip"
    received = {}

    def worker(prompt, *, output_schema, **_):
        task, _, command = assigned(prompt)
        assert "PEER COMMAND:" not in prompt and "PEER LEASE:" not in prompt
        if task["id"] == "task-1":
            (recipient,) = json.loads(line(prompt, "PEER DIRECTORY"))
            assert recipient["task_id"] == "task-2"
            return output_schema(
                status="complete",
                summary="Sender finished",
                messages=[{"to_task": recipient["task_id"], "text": note}],
            )
        check_public_views(command, note)
        if task["turns"] == 1:
            (message,) = json.loads(line(prompt, "PEER INBOX"))
            received.update(message)
        else:
            assert note not in prompt
        return output_schema(
            status="continue" if task["turns"] == 1 else "complete",
            summary="Receiver worked",
        )

    result = await run_braid(
        source,
        FakeAgentDriver(harness="litellm", reply=worker),
        count=2,
        params={"max_workers": 1, "max_turns_per_task": 2},
    )
    expected = {"task-1:1", "task-2:1", "task-2:2"}
    assert set(result["reports"]) == expected, result["events"]
    assert received["from_task"] == "task-1"
    assert received["text"] == note
    assert note not in json.dumps(result)


@pytest.mark.asyncio
async def test_disabled_peer_scope_offers_no_command_or_inbox(source):
    def worker(prompt, *, output_schema, session, **_):
        assert not any(cli.name == "braid-peer" for cli in session.shelved)
        for label in ("PEER COMMAND:", "PEER LEASE:", "PEER INBOX:", "PEER DIRECTORY:"):
            assert label not in prompt
        write_candidate(session)
        return output_schema(status="complete", summary="Worked independently")

    result = await run_braid(
        source, FakeAgentDriver(reply=worker), count=2, params={"peer_scope": "off"}
    )
    assert len(result["reports"]) == 2
