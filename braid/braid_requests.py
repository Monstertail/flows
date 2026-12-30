"""Cross-group requests stored inside the controller's HMZ checkpoint.

A ticket is also the return mailbox. Closing it does not need a spare peer
inbox slot or a second copy of the owner's discovery/evaluator receipt.
"""

from __future__ import annotations

import hashlib
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

RequestID = Annotated[str, Field(pattern=r"^req-[0-9a-f]{32}$")]
Note = Annotated[str, Field(min_length=1, max_length=512, pattern=r"\S")]
MAX_OUTGOING = 4
MAX_OPEN = 32
PAGE_SIZE = 8


class GroupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    to_group: str = Field(min_length=1, max_length=128)
    key: str = Field(pattern=r"^[a-zA-Z0-9_.:-]{1,64}$")
    text: Note

    def identity(self, run_id: str) -> str:
        """Same destination and explicit versioned key across workers/retries."""
        token = f"{run_id}:{self.to_group}:{self.key}".encode()
        return "req-" + hashlib.sha256(token).hexdigest()[:32]


class RequestResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: RequestID
    text: Note


class ReturnedResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    report_id: str
    text: Note


class RequestTicket(GroupRequest):
    id: RequestID
    requesters: list[str] = Field(min_length=1)
    owner: str | None = None
    # Past owners allow validation of messages sent before a release.
    claimants: list[str] = Field(default_factory=list)
    result: ReturnedResult | None = None
    # Only a published attempt acknowledges an offer. Retries replace it.
    offered: dict[str, str] = Field(default_factory=dict)

    @property
    def status(self) -> Literal["open", "claimed", "resolved"]:
        if self.result is not None:
            return "resolved"
        return "claimed" if self.owner else "open"

    @model_validator(mode="after")
    def check_participants(self) -> RequestTicket:
        if (
            len(set(self.requesters)) != len(self.requesters)
            or len(set(self.claimants)) != len(self.claimants)
            or (self.owner is not None and self.owner not in self.claimants)
            or (self.result is not None and self.owner is None)
            or (self.offered and self.result is None)
            or self.offered.keys() - set(self.requesters)
        ):
            raise ValueError("inconsistent request participants")
        return self

    def routes(self, source: str, target: str, *, historical: bool) -> bool:
        """Opening a cross-group channel never enables requester-to-requester mail."""
        if source in self.requesters:
            other = target
        elif target in self.requesters:
            other = source
        else:
            return False
        if historical:
            return other in self.claimants
        return self.result is None and other == self.owner

    def metadata(self) -> dict[str, JsonValue]:
        return {
            "to_group": self.to_group,
            "owner": self.owner,
            "status": self.status,
            "report_id": self.result.report_id if self.result else None,
        }
