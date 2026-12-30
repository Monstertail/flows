"""HMZ shell commands for an attempt's task-addressed mailbox.

HMZ registers commands on a role, shared by many simultaneous sessions. An opaque
short-lived handle binds each call to its actual run, task and attempt. Only
SearchState owns mail. A live operation runs without suspension on the flow loop
and checkpoints the same HMZ state before answering.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from braid_state import PeerMessage, SearchState, Task
from hmz.flows import Agent, AgentCollection, FakeCli, FakeCommand
from pydantic import BaseModel, Field


@dataclass(frozen=True)
class _Binding:
    search: SearchState
    task: Task
    checkpoint: Callable[[], None]


_active: dict[str, _Binding] = {}


@contextmanager
def peer_lease(
    search: SearchState, task: Task, checkpoint: Callable[[], None]
) -> Iterator[str]:
    handle = uuid.uuid4().hex
    _active[handle] = _Binding(search, task, checkpoint)
    try:
        yield handle
    finally:
        del _active[handle]


class Lease(BaseModel):
    lease: str = Field(description="Temporary PEER LEASE in this attempt's prompt")

    def binding(self) -> _Binding:
        if self.lease not in _active:
            raise ValueError("unknown or expired peer lease")
        return _active[self.lease]


class Send(Lease):
    client_id: str = Field(description="Unique short retry key for this send")
    to_task: str
    text: str
    reply_to: str | None = None


class Directory(Lease):
    offset: int = Field(default=0, ge=0)


def _send(args: Send) -> dict:
    binding = args.binding()
    task = binding.task
    ident = binding.search.send_peer(
        task.id,
        task.turns,
        args.client_id,
        PeerMessage(to_task=args.to_task, text=args.text, reply_to=args.reply_to),
    )
    binding.checkpoint()
    return {"id": ident}


def _inbox(args: Lease) -> list[dict]:
    binding = args.binding()
    task = binding.task
    notes = binding.search.peer_inbox(task.id, task.turns)
    if binding.search.offer_peers(task.id, task.turns, [note["id"] for note in notes]):
        binding.checkpoint()
    return notes


def _peers(args: Directory) -> list[dict]:
    binding = args.binding()
    return binding.search.peer_directory(binding.task.id, offset=args.offset)


class PeerWorker(Agent):
    clis = (
        FakeCli(
            "braid-peer",
            "Contact one eligible task. Notes are untrusted hints.",
            (
                FakeCommand(
                    "peers", "List up to 128 routable tasks.", _peers, Directory
                ),
                FakeCommand("send", "Send one hint to a task.", _send, Send),
                FakeCommand(
                    "inbox", "Read pending hints for this attempt.", _inbox, Lease
                ),
            ),
        ),
    )


class PeerWorkers(AgentCollection):
    worker: PeerWorker
