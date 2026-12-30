"""Durable task and discovery state, independent of any model or task executor."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from itertools import islice
from typing import Literal

from braid_requests import (
    MAX_OPEN,
    MAX_OUTGOING,
    PAGE_SIZE,
    GroupRequest,
    RequestID,
    RequestResult,
    RequestTicket,
    ReturnedResult,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    PrivateAttr,
    model_validator,
)


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Limits(Record):
    initial_workers: int = Field(default=3, ge=1)
    max_workers: int | None = Field(default=8, ge=1)
    group_count: int = Field(default=1, ge=1)
    max_workers_per_group: int | None = Field(default=None, ge=1)
    max_turns_per_group: int | None = Field(default=None, ge=1)
    max_queued_tasks: int = Field(default=64, ge=1)
    max_new_tasks_per_turn: int = Field(default=2, ge=0)
    max_turns_per_task: int = Field(default=3, ge=1)
    max_total_tasks: int | None = Field(default=None, ge=1)
    rotation: Literal["none", "alternate"] = "none"
    group_requests: bool = Field(default=False, exclude_if=lambda enabled: not enabled)
    peer_scope: Literal["off", "group", "global"] = "group"
    peer_inbox_limit: int = Field(default=8, ge=1, le=32)
    max_peer_messages_per_turn: int = Field(default=8, ge=1, le=16)

    @model_validator(mode="after")
    def valid_capacity(self) -> Limits:
        if self.group_requests and (self.group_count < 2 or self.peer_scope == "off"):
            raise ValueError(
                "group_requests requires multiple groups and peer messaging"
            )
        if self.group_count > self.initial_workers:
            raise ValueError("group_count exceeds initial_workers")
        if self.initial_workers > self.max_queued_tasks:
            raise ValueError("initial_workers exceeds max_queued_tasks")
        if (
            self.max_total_tasks is not None
            and self.initial_workers > self.max_total_tasks
        ):
            raise ValueError("initial_workers exceeds max_total_tasks")
        return self


class Proposal(Record):
    objective: str = Field(min_length=1, max_length=8000)
    rationale: str = Field(min_length=1, max_length=4000)
    kind: Literal["explore", "synthesize"] = "explore"
    sources: list[str] = Field(default_factory=list, max_length=16)
    base_report: str | None = None
    group_id: str | None = None
    escalation: Literal["high_cost", "major_conflict"] | None = Field(
        default=None, exclude_if=lambda reason: reason is None
    )


class InitialPlan(Record):
    objectives: list[str] = Field(min_length=1)


class PeerMessage(Record):
    """A short note addressed to one durable task, independent of session/model."""

    to_task: str = Field(min_length=1, max_length=128)
    text: str = Field(min_length=1, max_length=512)
    request_id: RequestID | None = Field(default=None, exclude_if=lambda id: id is None)
    reply_to: str | None = Field(default=None, min_length=1, max_length=128)

    @model_validator(mode="after")
    def nonblank(self) -> PeerMessage:
        if not self.text.strip():
            raise ValueError("blank peer message")
        return self


class PeerDelivery(PeerMessage):
    id: str
    from_task: str
    # A live sender can fail before it publishes. This is a lease, not evidence.
    from_attempt: str
    acknowledged_by: str | None = None
    expired: bool = False


class TurnReport(Record):
    status: Literal["continue", "complete", "blocked"]
    summary: str = Field(min_length=1, max_length=8000)
    global_note: str | None = Field(
        default=None, min_length=1, max_length=160, exclude_if=lambda note: note is None
    )
    digest_offset: int | None = Field(
        default=None, ge=0, strict=True, exclude_if=lambda offset: offset is None
    )
    findings: list[str] = Field(default_factory=list, max_length=20)
    proposals: list[Proposal] = Field(default_factory=list, max_length=16)
    messages: list[PeerMessage] = Field(
        default_factory=list, max_length=16, exclude_if=lambda notes: not notes
    )
    requests: list[GroupRequest] = Field(
        default_factory=list,
        max_length=MAX_OUTGOING,
        exclude_if=lambda items: not items,
    )
    claim_requests: list[RequestID] = Field(
        default_factory=list, max_length=1, exclude_if=lambda items: not items
    )
    release_requests: list[RequestID] = Field(
        default_factory=list, max_length=1, exclude_if=lambda items: not items
    )
    request_results: list[RequestResult] = Field(
        default_factory=list, max_length=1, exclude_if=lambda items: not items
    )
    # Reported conditions and attributions, not evaluator-certified facts.
    scope: dict[str, str] = Field(default_factory=dict, max_length=16)
    tags: list[str] = Field(default_factory=list, max_length=16)
    evidence_refs: list[str] = Field(default_factory=list, max_length=16)
    used_sources: list[str] = Field(default_factory=list, max_length=32)
    supersedes: list[str] = Field(default_factory=list, max_length=16)
    contradicts: list[str] = Field(default_factory=list, max_length=16)

    @model_validator(mode="after")
    def bounded_metadata(self) -> TurnReport:
        if any(
            not k.strip() or len(k) > 64 or len(v) > 256 for k, v in self.scope.items()
        ):
            raise ValueError(
                "scope needs nonblank keys up to 64 and values up to 256 characters"
            )
        if any(len(tag) > 128 for tag in self.tags):
            raise ValueError("a discovery tag exceeds 128 characters")
        if any(len(ref) > 4096 for ref in self.evidence_refs):
            raise ValueError("an evidence reference exceeds 4096 characters")
        for refs in (self.used_sources, self.supersedes, self.contradicts):
            if any(not ref.strip() or len(ref) > 128 for ref in refs):
                raise ValueError(
                    "discovery references must be nonblank IDs up to 128 characters"
                )
        return self


class ProposalReview(Record):
    approved_indices: list[int] = Field(default_factory=list, max_length=16)
    reason: str = Field(min_length=1, max_length=4000)


class Receipt(Record):
    commit: str
    valid: bool
    score: float | None = None
    evidence: str = ""

    @model_validator(mode="after")
    def valid_score(self) -> Receipt:
        if self.valid and (self.score is None or not math.isfinite(self.score)):
            raise ValueError("a valid evaluation requires a finite score")
        return self


class Task(Record):
    id: str
    objective: str
    kind: Literal["explore", "synthesize"]
    sources: list[str] = Field(default_factory=list)
    base: str
    checkpoint: str
    key: str
    group_id: str = "group-1"
    local_synthesis: bool = Field(default=False, exclude_if=lambda local: not local)
    status: Literal["ready", "running", "paused", "complete", "blocked", "expired"] = (
        "ready"
    )
    pause_requested: bool = False
    turns: int = 0
    last_report: str | None = None


class Discovery(Record):
    id: str
    task_id: str
    generation: int
    commit: str
    report: TurnReport
    origin_group_id: str = "group-1"
    receipt: Receipt | None = None
    review: ProposalReview | None = None
    # The controller checks that these IDs existed when the result was published.
    # The relation's meaning remains the worker's claim.
    references: dict[str, list[str]] = Field(default_factory=dict)


class ContextRecord(Record):
    """Cards offered to one charged attempt; acknowledgement is not proof of use."""

    task_id: str
    generation: int = Field(ge=1)
    report_ids: list[str] = Field(default_factory=list)
    digest: str = Field(min_length=1)
    payload_bytes: int = Field(ge=0)
    acknowledged: bool = False


class GroupRecord(Record):
    id: str
    objective: str | None = None
    component: str = "default"
    first_writer: Literal["worker", "alternate"] = "worker"
    # Charged at reservation, including failed and interrupted attempts.
    turns: int = Field(default=0, ge=0)


class Share(Record):
    group_id: str
    sources: list[str] = Field(min_length=1, max_length=32)


class Decision(Record):
    """A policy proposes experiments; only the controller can admit them."""

    proposals: list[Proposal] = Field(default_factory=list, max_length=16)
    shares: list[Share] = Field(default_factory=list, max_length=32)
    prioritize: list[str] = Field(default_factory=list, max_length=64)
    pause: list[str] = Field(default_factory=list, max_length=64)
    resume: list[str] = Field(default_factory=list, max_length=64)
    reason: str = Field(min_length=1, max_length=4000)


class DecisionRecord(Record):
    decision: Decision
    review: ProposalReview | None = None
    policy: str = Field(min_length=1)
    input_hash: str = Field(min_length=1)
    error: str | None = None


class Escalation(Record):
    """Indices refer to the original published report, including after resume."""

    reasons: list[Literal["cross_group", "high_cost", "major_conflict"]] = Field(
        min_length=1
    )
    local_indices: list[int]
    global_indices: list[int]


class PolicyInput(Record):
    """Serializable policy snapshot, separate from the controller's live state."""

    version: Literal[1] = 1
    objective: str
    trigger: Discovery
    tasks: dict[str, Task]
    discoveries: dict[str, Discovery]
    limits: Limits
    groups: dict[str, GroupRecord] = Field(default_factory=dict)
    imports: dict[str, list[str]] = Field(default_factory=dict)
    ready: list[str] = Field(default_factory=list)
    best: Receipt | None = None
    direction: Literal["minimize", "maximize"] = "maximize"
    catalog_path: str
    dashboard_path: str = ""
    escalation: Escalation | None = Field(
        default=None, exclude_if=lambda route: route is None
    )
    shared_context: dict[str, JsonValue] = Field(default_factory=dict)
    catalog_command: str = ""
    prompt_max_bytes: int = Field(default=65536, ge=8192)


class SearchState(Record):
    version: Literal[1] = 1
    run_id: str
    contract: str
    baseline: str
    limits: Limits
    direction: Literal["minimize", "maximize"] = "maximize"
    best: Receipt | None = None
    baseline_receipt: Receipt | None = None
    groups: dict[str, GroupRecord] = Field(default_factory=dict)
    imports: dict[str, list[str]] = Field(default_factory=dict)
    tasks: dict[str, Task] = Field(default_factory=dict)
    reports: dict[str, Discovery] = Field(default_factory=dict)
    ready: list[str] = Field(default_factory=list)
    pending_decisions: list[str] = Field(default_factory=list)
    escalations: dict[str, Escalation] = Field(
        default_factory=dict, exclude_if=lambda routes: not routes
    )
    decisions: dict[str, DecisionRecord] = Field(default_factory=dict)
    decision_attempts: dict[str, int] = Field(default_factory=dict)
    context_records: dict[str, ContextRecord] = Field(default_factory=dict)
    delivered: dict[str, list[str]] = Field(default_factory=dict)
    requests: dict[str, RequestTicket] = Field(
        default_factory=dict, exclude_if=lambda tickets: not tickets
    )
    peer_messages: dict[str, PeerDelivery] = Field(default_factory=dict)
    peer_offers: dict[str, list[str]] = Field(default_factory=dict)
    events: list[dict[str, str | int]] = Field(default_factory=list)
    # Indexes rebuilt on restore. Polling a short inbox need not scan run history.
    _inboxes: dict[str, list[str]] = PrivateAttr(default_factory=dict)
    _sent: Counter[str] = PrivateAttr(default_factory=Counter)

    @model_validator(mode="after")
    def restore_groups(self) -> SearchState:
        """Old runs are one group; resuming never refunds charged attempts."""
        if self.baseline_receipt is not None:
            if (
                self.baseline_receipt.commit != self.baseline
                or not self.baseline_receipt.valid
            ):
                raise ValueError("baseline receipt must evaluate the baseline commit")
        elif self.best is not None and self.best.commit == self.baseline:
            self.baseline_receipt = self.best.model_copy(deep=True)
        expected = [f"group-{index + 1}" for index in range(self.limits.group_count)]
        if set(self.groups) - set(expected) or set(self.imports) - set(expected):
            raise ValueError("unknown group in search state")
        for group_id in expected:
            group = self.groups.setdefault(group_id, GroupRecord(id=group_id))
            if group.id != group_id:
                raise ValueError("invalid group identity")
            self.imports.setdefault(group_id, [])
        charged = dict.fromkeys(expected, 0)
        for task in self.tasks.values():
            if task.group_id not in self.groups:
                raise ValueError("task belongs to an unknown group")
            charged[task.group_id] += task.turns
            # Migrate pre-group dedup keys without changing any task IDs.
            task.key = self._task_key(
                task.objective, task.kind, task.sources, task.base, task.group_id
            )
        for group_id, turns in charged.items():
            self.groups[group_id].turns = max(self.groups[group_id].turns, turns)
        for discovery in self.reports.values():
            task = self.tasks.get(discovery.task_id)
            if task is None or discovery.origin_group_id != task.group_id:
                raise ValueError("discovery origin does not match its task group")
            if any(
                (
                    discovery.report.requests,
                    discovery.report.claim_requests,
                    discovery.report.release_requests,
                    discovery.report.request_results,
                )
            ):
                raise ValueError("private requests cannot be published in a discovery")
            if discovery.report.messages:
                raise ValueError("peer messages cannot be published in a discovery")
        for sources in self.imports.values():
            if len(set(sources)) != len(sources) or any(
                source not in self.reports for source in sources
            ):
                raise ValueError("unknown or duplicate imported report")
        for ident, route in self.escalations.items():
            if ident not in self.reports:
                raise ValueError("unknown escalation report")
            count = min(
                self.limits.max_new_tasks_per_turn,
                len(self.reports[ident].report.proposals),
            )
            if sorted(route.local_indices + route.global_indices) != list(range(count)):
                raise ValueError("invalid escalation indices")
        return self

    @model_validator(mode="after")
    def restore_requests(self) -> SearchState:
        if self.requests and not self.limits.group_requests:
            raise ValueError("requests are disabled")
        owners: set[str] = set()
        open_by_group: Counter[str] = Counter()
        outgoing: Counter[str] = Counter()
        for ident, ticket in self.requests.items():
            group = ticket.to_group
            if (
                ident != ticket.id
                or ident != ticket.identity(self.run_id)
                or group not in self.groups
                or any(
                    i not in self.tasks or self.tasks[i].group_id == group
                    for i in ticket.requesters
                )
                or any(
                    i not in self.tasks or self.tasks[i].group_id != group
                    for i in ticket.claimants
                )
            ):
                raise ValueError("invalid request route")
            if ticket.result is not None:
                report = self.reports.get(ticket.result.report_id)
                if report is None or report.task_id != ticket.owner:
                    raise ValueError("invalid request result")
                for requester, attempt in ticket.offered.items():
                    if self._peer_attempt_owner(attempt) != requester:
                        raise ValueError("invalid result offer")
            else:
                open_by_group[group] += 1
                outgoing.update(ticket.requesters)
                if ticket.owner:
                    task = self.tasks[ticket.owner]
                    if task.status not in ("ready", "running") or task.id in owners:
                        raise ValueError("invalid request owner")
                    owners.add(task.id)
        if (
            max(open_by_group.values(), default=0) > MAX_OPEN
            or max(outgoing.values(), default=0) > MAX_OUTGOING
        ):
            raise ValueError("too many outstanding requests")
        return self

    def _request_actor(self, task_id: str, generation: int) -> Task:
        task = self._check_lease(task_id, generation)
        if not self.limits.group_requests:
            raise ValueError("group requests disabled")
        return task

    def post_request(self, task_id: str, generation: int, request: GroupRequest) -> str:
        """One write per target/key. A retry or a late join reuses the same result."""
        task = self._request_actor(task_id, generation)
        if request.to_group not in self.groups or request.to_group == task.group_id:
            raise ValueError("expected another configured group")
        ident = request.identity(self.run_id)
        ticket = self.requests.get(ident)
        if ticket:
            if ticket.text != request.text:
                raise ValueError("request key reused for a different question")
            if task_id in ticket.requesters:
                return ident
        if (not ticket or not ticket.result) and sum(
            task_id in t.requesters and not t.result for t in self.requests.values()
        ) >= MAX_OUTGOING:
            raise ValueError("too many outstanding requests")
        if ticket:
            ticket.requesters.append(task_id)
            action = "request_joined"
        else:
            if (
                sum(
                    t.to_group == request.to_group and not t.result
                    for t in self.requests.values()
                )
                >= MAX_OPEN
            ):
                raise ValueError("target request queue full")
            self.requests[ident] = RequestTicket(
                id=ident, requesters=[task_id], **request.model_dump()
            )
            action = "request_posted"
        self.event(action, request=ident, task=task_id, group=request.to_group)
        return ident

    def _owned_request(self, task_id: str) -> RequestTicket | None:
        return next(
            (t for t in self.requests.values() if t.owner == task_id and not t.result),
            None,
        )

    def claim_request(self, task_id: str, generation: int, request_id: str) -> None:
        """Controller callbacks never suspend between checking and taking a claim."""
        task = self._request_actor(task_id, generation)
        ticket = self.requests.get(request_id)
        if not ticket or ticket.to_group != task.group_id or ticket.result:
            raise ValueError("request unavailable")
        if ticket.owner == task_id:
            return
        if ticket.owner:
            raise ValueError("request already claimed")
        if self._owned_request(task_id):
            raise ValueError("release or resolve the current claim first")
        ticket.owner = task_id
        if task_id not in ticket.claimants:
            ticket.claimants.append(task_id)
        self.event("request_claimed", request=request_id, task=task_id)

    def release_request(self, task_id: str, generation: int, request_id: str) -> None:
        self._request_actor(task_id, generation)
        ticket = self._owned_request(task_id)
        if not ticket or ticket.id != request_id:
            raise ValueError("request not held by this task")
        self._release_claim(task_id)

    def _release_claim(self, task_id: str) -> None:
        if self.limits.group_requests and (ticket := self._owned_request(task_id)):
            self._close_request_route(ticket)
            ticket.owner = None
            self.event("request_released", request=ticket.id, task=task_id)

    def _close_request_route(self, ticket: RequestTicket) -> None:
        """Withdraw unacknowledged hints when a claim ends, including on recovery."""
        assert ticket.owner is not None
        for recipient in (ticket.owner, *ticket.requesters):
            inbox = self._inboxes.get(recipient)
            if not inbox:
                continue
            task = self.tasks[recipient]
            offered = self.peer_offers.get(f"{task.id}:{task.turns}", [])
            for ident in inbox.copy():
                note = self.peer_messages[ident]
                if note.request_id != ticket.id:
                    continue
                note.expired = True
                inbox.remove(ident)
                if ident in offered:
                    offered.remove(ident)
                self.event("peer_expired", task=recipient, message=ident)
            if not inbox:
                del self._inboxes[recipient]

    def request_view(
        self, task_id: str, generation: int, *, offset: int = 0, offer: bool = False
    ) -> list[dict[str, JsonValue]]:
        """Scoped private view. Re-offer a result until a recipient publishes."""
        task = self._request_actor(task_id, generation)
        if offset < 0:
            raise ValueError("negative request offset")
        owned, outgoing, results, incoming, archive = [], [], [], [], []
        for ticket in self.requests.values():
            if ticket.result:
                if task_id not in ticket.requesters:
                    continue
                if ticket.offered.get(task_id) in self.reports:
                    if not offer:
                        archive.append(ticket)
                else:
                    results.append(ticket)
            elif ticket.owner == task_id:
                owned.append(ticket)
            elif task_id in ticket.requesters:
                outgoing.append(ticket)
            elif ticket.to_group == task.group_id and ticket.owner is None:
                incoming.append(ticket)
        rows = []
        cards = owned + outgoing + results + incoming + archive
        for ticket in cards[offset : offset + PAGE_SIZE]:
            owner = ticket.owner == task_id
            row = {
                "id": ticket.id,
                "key": ticket.key,
                "text": ticket.text,
                **ticket.metadata(),
                "requesters": list(ticket.requesters)
                if owner
                else ([task_id] if task_id in ticket.requesters else []),
                "result": None,
            }
            if ticket.result:
                report = self.reports[ticket.result.report_id]
                receipt = report.receipt
                row["result"] = {
                    "report_id": report.id,
                    "commit": report.commit,
                    "text": ticket.result.text,
                    "valid": receipt.valid if receipt else None,
                    "score": receipt.score if receipt and receipt.valid else None,
                }
                if offer:
                    ticket.offered[task_id] = f"{task_id}:{generation}"
            rows.append(row)
        return rows

    def _publish_requests(self, task: Task, discovery: Discovery) -> None:
        """Process private report fields on the controller, before routing notes.

        A report-only worker must see its successful claim on a later turn
        before publishing a result. A failed claim never loses the discovery.
        """
        report = discovery.report
        for reply in report.request_results:
            ticket = self._owned_request(task.id)
            if not ticket or ticket.id != reply.request_id:
                self.event("request_rejected", attempt=discovery.id, action="result")
                continue
            self._close_request_route(ticket)
            ticket.result = ReturnedResult(report_id=discovery.id, text=reply.text)
            self.event(
                "request_resolved",
                request=ticket.id,
                report=discovery.id,
                recipients=len(ticket.requesters),
            )
        # The structured path and the live CLI use the same lease and limits.
        for action, method, items in (
            ("post", self.post_request, report.requests),
            ("release", self.release_request, report.release_requests),
            ("claim", self.claim_request, report.claim_requests),
        ):
            for item in items:
                try:
                    method(task.id, task.turns, item)
                except ValueError as why:
                    self.event(
                        "request_rejected",
                        attempt=discovery.id,
                        action=action,
                        reason=str(why),
                    )
        report.requests = []
        report.claim_requests = []
        report.release_requests = []
        report.request_results = []

    @model_validator(mode="after")
    def restore_peers(self) -> SearchState:
        """Rebuild bounded routing indexes and verify durable delivery records."""
        self._inboxes.clear()
        self._sent.clear()
        for ident, note in self.peer_messages.items():
            source, target = (
                self.tasks.get(note.from_task),
                self.tasks.get(note.to_task),
            )
            if (
                source is None
                or target is None
                or ident != note.id
                or not self._peer_visible(
                    source,
                    target,
                    note.request_id,
                    historical=note.expired or note.acknowledged_by is not None,
                )
                or self._peer_attempt_owner(note.from_attempt) != source.id
            ):
                raise ValueError("invalid peer delivery")
            if note.acknowledged_by is not None and (
                note.expired
                or note.acknowledged_by not in self.reports
                or ident not in self.peer_offers.get(note.acknowledged_by, [])
            ):
                raise ValueError("invalid peer acknowledgement")
            if note.reply_to is not None:
                parent = self.peer_messages.get(note.reply_to)
                if (
                    parent is None
                    or parent.request_id != note.request_id
                    or parent.to_task != note.from_task
                    or parent.from_task != note.to_task
                ):
                    raise ValueError("invalid peer reply")
            self._index_peer(note)
            if (
                self._sent[note.from_attempt] > self.limits.max_peer_messages_per_turn
                or len(self._inboxes.get(note.to_task, []))
                > self.limits.peer_inbox_limit
            ):
                raise ValueError("peer delivery exceeds configured limits")
        for attempt, offered in self.peer_offers.items():
            recipient = self._peer_attempt_owner(attempt)
            task = self.tasks[recipient]
            active = task.status == "running" and attempt == f"{task.id}:{task.turns}"
            if len(set(offered)) != len(offered) or any(
                ident not in self.peer_messages
                or recipient != self.peer_messages[ident].to_task
                or (active and ident not in self._inboxes.get(recipient, []))
                or (
                    attempt in self.reports
                    and self.peer_messages[ident].acknowledged_by != attempt
                )
                for ident in offered
            ):
                raise ValueError("invalid peer offer")
        return self

    def _peer_attempt_owner(self, attempt: str) -> str:
        owner, _, generation = attempt.rpartition(":")
        if (
            owner not in self.tasks
            or not re.fullmatch("[1-9][0-9]*", generation)
            or not (1 <= int(generation) <= self.tasks[owner].turns)
        ):
            raise ValueError("invalid peer attempt")
        return owner

    def _index_peer(self, note: PeerDelivery) -> None:
        self._sent[note.from_attempt] += 1
        if not note.expired and note.acknowledged_by is None:
            self._inboxes.setdefault(note.to_task, []).append(note.id)

    def event(self, kind: str, **fields: str | int) -> None:
        self.events.append({"kind": kind, **fields})

    def public_catalog(self) -> dict[str, JsonValue]:
        """Global policy/operator catalog. Only HMZ state retains private mail."""
        catalog = self.model_dump(
            mode="json", exclude={"peer_messages", "peer_offers", "requests"}
        )
        if self.limits.group_requests:
            catalog["requests"] = {
                ident: {**ticket.metadata(), "requesters": list(ticket.requesters)}
                for ident, ticket in self.requests.items()
            }
        return catalog

    def _peer_visible(
        self,
        source: Task,
        target: Task,
        request_id: str | None = None,
        *,
        historical: bool = False,
    ) -> bool:
        if request_id is not None:
            ticket = self.requests.get(request_id)
            return bool(
                ticket and ticket.routes(source.id, target.id, historical=historical)
            )
        return source.id != target.id and (
            self.limits.peer_scope == "global"
            or (
                self.limits.peer_scope == "group" and source.group_id == target.group_id
            )
        )

    def peer_directory(self, task_id: str, *, offset: int = 0) -> list[dict[str, str]]:
        """Expose routable addresses without importing peer reports or objectives."""
        source = self.tasks[task_id]
        addresses = (
            {"task_id": task.id, "group_id": task.group_id, "status": task.status}
            for task in self.tasks.values()
            if task.status in ("running", "ready", "paused")
            and self._peer_visible(source, task)
        )
        return list(islice(addresses, offset, offset + 128))

    def send_peer(
        self, task_id: str, generation: int, client_id: str, message: PeerMessage
    ) -> str:
        """The controller supplies the lease. One live send can be retried safely."""
        source = self._check_lease(task_id, generation)
        try:
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", client_id):
                raise ValueError("invalid peer client ID")
            return self._route_peer(source, "live:" + client_id, message)
        except ValueError as why:
            self.event(
                "peer_rejected", sender=f"{task_id}:{generation}", reason=str(why)
            )
            raise

    def _route_peer(self, source: Task, nonce: str, message: PeerMessage) -> str:
        attempt = f"{source.id}:{source.turns}"
        ident = (
            "msg-"
            + hashlib.sha256(f"{self.run_id}:{attempt}:{nonce}".encode()).hexdigest()
        )
        previous = self.peer_messages.get(ident)
        if previous is not None:
            if (
                previous.to_task,
                previous.text,
                previous.reply_to,
                previous.request_id,
            ) != (
                message.to_task,
                message.text,
                message.reply_to,
                message.request_id,
            ):
                raise ValueError("peer client ID reused for a different message")
            return ident
        target = self.tasks.get(message.to_task)
        if target is None or not self._peer_visible(source, target, message.request_id):
            raise ValueError("unknown or disallowed peer")
        if target.status not in ("running", "ready", "paused"):
            raise ValueError("peer task is closed")
        if message.reply_to is not None:
            parent = self.peer_messages.get(message.reply_to)
            if (
                parent is None
                or parent.request_id != message.request_id
                or parent.from_task != target.id
                or parent.to_task != source.id
                or parent.expired
                or (
                    parent.acknowledged_by is None
                    and parent.id not in self.peer_offers.get(attempt, [])
                )
            ):
                raise ValueError("reply must address a received peer message")
        if self._sent[attempt] >= self.limits.max_peer_messages_per_turn:
            raise ValueError("peer send budget exhausted")
        if len(self._inboxes.get(target.id, [])) >= self.limits.peer_inbox_limit:
            raise ValueError("peer inbox full")
        try:
            self.peer_messages[ident] = PeerDelivery(
                id=ident,
                from_task=source.id,
                from_attempt=attempt,
                to_task=target.id,
                text=message.text,
                reply_to=message.reply_to,
                request_id=message.request_id,
            )
        except ValueError as why:
            # Validation errors can include raw input. Keep diagnostics shareable.
            raise ValueError("invalid peer message") from why
        self._index_peer(self.peer_messages[ident])
        self.event("peer_queued", message=ident, sender=attempt, task=target.id)
        return ident

    def peer_inbox(self, task_id: str, generation: int) -> list[dict[str, str | None]]:
        """Preview the bounded inbox without consuming or offering anything."""
        self._check_lease(task_id, generation)
        return [
            self.peer_messages[ident].model_dump(
                mode="json", exclude={"acknowledged_by", "expired"}
            )
            for ident in self._inboxes.get(task_id, [])
        ]

    def offer_peers(self, task_id: str, generation: int, ids: list[str]) -> bool:
        """Record exact IDs returned at dispatch or by a live poll, idempotently."""
        self._check_lease(task_id, generation)
        if not set(ids).issubset(self._inboxes.get(task_id, [])):
            raise ValueError("invalid peer message offer")
        attempt = f"{task_id}:{generation}"
        prior = self.peer_offers.get(attempt, [])
        offered = list(dict.fromkeys([*prior, *ids]))
        if offered == prior:
            return False
        self.peer_offers[attempt] = offered
        self.event("peer_offered", attempt=attempt, count=len(offered))
        return True

    def _expire_peers(self, task: Task) -> None:
        self._release_claim(task.id)
        for ident in self._inboxes.pop(task.id, []):
            self.peer_messages[ident].expired = True
            self.event("peer_expired", task=task.id, message=ident)

    @staticmethod
    def _task_key(
        objective: str,
        kind: Literal["explore", "synthesize"],
        sources: list[str],
        base: str,
        group_id: str,
    ) -> str:
        return hashlib.sha256(
            json.dumps(
                [group_id, kind, base, sorted(sources), " ".join(objective.split())]
            ).encode()
        ).hexdigest()

    def visible_report_ids(self, group_id: str) -> list[str]:
        """Local publications plus exact, controller-approved imports."""
        if group_id not in self.groups:
            raise ValueError("unknown group")
        imported = set(self.imports.get(group_id, []))
        return [
            ident
            for ident, report in self.reports.items()
            if report.origin_group_id == group_id or ident in imported
        ]

    def _visible_best(
        self, group_id: str, *, local_only: bool = False
    ) -> Receipt | None:
        candidates = (
            [self.baseline_receipt] if self.baseline_receipt is not None else []
        )
        for ident in self.visible_report_ids(group_id):
            if local_only and self.reports[ident].origin_group_id != group_id:
                continue
            receipt = self.reports[ident].receipt
            if receipt is not None and receipt.valid:
                candidates.append(receipt)
        if not candidates:
            return None
        choose = max if self.direction == "maximize" else min
        return choose(candidates, key=lambda receipt: receipt.score)

    def group_catalog(self, group_id: str) -> dict[str, JsonValue]:
        """A derived read view, never a second mutable source of search state."""
        visible = set(self.visible_report_ids(group_id))
        local_tasks = {
            ident: task
            for ident, task in self.tasks.items()
            if task.group_id == group_id
        }
        best = self._visible_best(group_id)
        return {
            "version": self.version,
            "run_id": self.run_id,
            "contract": self.contract,
            "baseline": self.baseline,
            "direction": self.direction,
            "limits": self.limits.model_dump(mode="json"),
            "group_id": group_id,
            "groups": {group_id: self.groups[group_id].model_dump(mode="json")},
            "imports": {group_id: list(self.imports.get(group_id, []))},
            "best": best.model_dump(mode="json") if best else None,
            "tasks": {
                ident: task.model_dump(mode="json")
                for ident, task in local_tasks.items()
            },
            "reports": {
                ident: report.model_dump(mode="json")
                for ident, report in self.reports.items()
                if ident in visible
            },
            "ready": [ident for ident in self.ready if ident in local_tasks],
            "delivered": {
                ident: [source for source in sources if source in visible]
                for ident, sources in self.delivered.items()
                if ident in local_tasks
            },
            "context_records": {
                ident: record.model_dump(mode="json")
                for ident, record in self.context_records.items()
                if record.task_id in local_tasks
            },
        }

    def _group_budget_available(self, group_id: str) -> bool:
        limit = self.limits.max_turns_per_group
        return limit is None or self.groups[group_id].turns < limit

    def _new_task(
        self,
        objective: str,
        kind: Literal["explore", "synthesize"],
        sources: list[str],
        base: str,
        group_id: str = "group-1",
    ) -> Task | None:
        if not objective.strip():
            raise ValueError("blank task objective")
        if group_id not in self.groups:
            raise ValueError("unknown target group")
        if not self._group_budget_available(group_id):
            return None
        key = self._task_key(objective, kind, sources, base, group_id)
        if any(task.key == key for task in self.tasks.values()):
            return None
        queued = len(self.ready) + sum(
            task.status == "paused" for task in self.tasks.values()
        )
        if queued >= self.limits.max_queued_tasks:
            return None
        if (
            self.limits.max_total_tasks is not None
            and len(self.tasks) >= self.limits.max_total_tasks
        ):
            return None
        task_id = f"task-{len(self.tasks) + 1}"
        task = Task(
            id=task_id,
            objective=objective,
            kind=kind,
            sources=sources,
            base=base,
            checkpoint=base,
            key=key,
            group_id=group_id,
        )
        self.tasks[task_id] = task
        self.ready.append(task_id)
        self.event("task_created", task=task_id, task_kind=kind, group=group_id)
        return task

    def seed(self, plan: InitialPlan) -> None:
        if self.tasks:
            raise ValueError("run already seeded")
        objectives = [" ".join(x.split()) for x in plan.objectives]
        if (
            len(objectives) != self.limits.initial_workers
            or len(set(objectives)) != len(objectives)
            or not all(objectives)
        ):
            raise ValueError(
                "initial plan must contain the requested distinct objectives"
            )
        for index, objective in enumerate(objectives):
            self._new_task(
                objective,
                "explore",
                [],
                self.baseline,
                f"group-{index % self.limits.group_count + 1}",
            )

    def reserve(self) -> list[Task]:
        running = sum(task.status == "running" for task in self.tasks.values())
        group_running = dict.fromkeys(self.groups, 0)
        for task in self.tasks.values():
            if task.status == "running":
                group_running[task.group_id] += 1
        cap = self.limits.max_workers
        group_cap = self.limits.max_workers_per_group
        selected = []
        remaining = []
        for task_id in self.ready:
            task = self.tasks[task_id]
            assert task.status == "ready"
            if task.turns >= self.limits.max_turns_per_task or not (
                self._group_budget_available(task.group_id)
            ):
                task.status = "expired"
                task.pause_requested = False
                self.event("task_expired", task=task_id, reason="turn budget")
                self._expire_peers(task)
                continue
            if task.pause_requested:
                self._release_claim(task.id)
                task.status = "paused"
                continue
            if (cap is not None and running >= cap) or (
                group_cap is not None and group_running[task.group_id] >= group_cap
            ):
                remaining.append(task_id)
                continue
            task.turns += 1
            task.status = "running"
            self.groups[task.group_id].turns += 1
            group_running[task.group_id] += 1
            running += 1
            selected.append(task_id)
            self.event(
                "turn_reserved",
                task=task_id,
                generation=task.turns,
                group=task.group_id,
            )
        self.ready = remaining
        return [self.tasks[task_id].model_copy(deep=True) for task_id in selected]

    def _continue(self, task: Task) -> None:
        if task.turns >= self.limits.max_turns_per_task or not (
            self._group_budget_available(task.group_id)
        ):
            task.status = "expired"
            task.pause_requested = False
            self._expire_peers(task)
        elif task.pause_requested:
            self._release_claim(task.id)
            task.status = "paused"
        else:
            task.status = "ready"
            self.ready.append(task.id)

    def recover(self) -> None:
        """Interrupted attempts remain charged; only unfinished tasks are requeued."""
        for task in self.tasks.values():
            if task.status == "running":
                self.fail(task.id, task.turns, "interrupted attempt")

    def _check_lease(self, task_id: str, generation: int) -> Task:
        task = self.tasks[task_id]
        if task.status != "running" or generation != task.turns:
            raise ValueError("stale or duplicate worker result")
        return task

    def fail(
        self, task_id: str, generation: int, reason: str, *, retry: bool = True
    ) -> None:
        task = self._check_lease(task_id, generation)
        if retry:
            self._release_claim(task.id)
            self._continue(task)
        else:
            task.status = "blocked"
            task.pause_requested = False
            self._expire_peers(task)
        self.event(
            "turn_failed", task=task_id, generation=generation, reason=reason[:1000]
        )

    def offer_context(
        self,
        task_id: str,
        generation: int,
        report_ids: list[str],
        digest: str,
        payload_bytes: int,
    ) -> bool:
        """Record the exact dispatch snapshot without acknowledging any delivery."""
        task = self._check_lease(task_id, generation)
        visible = set(self.visible_report_ids(task.group_id))
        if len(set(report_ids)) != len(report_ids) or any(
            ident not in visible for ident in report_ids
        ):
            raise ValueError(
                "context contains invisible, unknown or duplicate discovery IDs"
            )
        record = ContextRecord(
            task_id=task_id,
            generation=generation,
            report_ids=list(report_ids),
            digest=digest,
            payload_bytes=payload_bytes,
        )
        attempt = f"{task_id}:{generation}"
        previous = self.context_records.get(attempt)
        if previous is not None:
            if previous != record:
                raise ValueError("an offered context snapshot cannot be replaced")
            return False
        self.context_records[attempt] = record
        self.event(
            "context_offered",
            task=task_id,
            generation=generation,
            reports=len(report_ids),
        )
        return True

    def consider(self, receipt: Receipt) -> bool:
        """Promotion is separate from task completion and model judgments."""
        if not receipt.valid or receipt.score is None:
            return False
        if receipt.commit == self.baseline:
            self.baseline_receipt = receipt.model_copy(deep=True)
        if self.best is not None:
            assert self.best.score is not None
            improved = (
                receipt.score > self.best.score
                if self.direction == "maximize"
                else receipt.score < self.best.score
            )
            if not improved:
                return False
        self.best = receipt
        self.event("best_changed", commit=receipt.commit)
        return True

    def _admit(
        self,
        proposal: Proposal,
        parent: Discovery,
        *,
        global_policy: bool = False,
        autonomous: bool = False,
    ) -> None:
        group_id = proposal.group_id or parent.origin_group_id
        if group_id not in self.groups:
            raise ValueError("unknown target group")
        if not global_policy and group_id != parent.origin_group_id:
            raise ValueError("worker proposals must stay in their own group")
        sources = proposal.sources or [parent.id]
        if len(set(sources)) != len(sources) or any(
            x not in self.reports for x in sources
        ):
            raise ValueError("unknown or duplicate source report")
        visible = set(self.visible_report_ids(group_id))
        if any(source not in visible for source in sources):
            raise ValueError("source report is not visible to the target group")
        if (
            proposal.kind == "synthesize"
            and len({self.reports[x].task_id for x in sources}) < 2
        ):
            raise ValueError("synthesis needs discoveries from distinct tasks")
        if proposal.base_report is not None:
            if proposal.base_report not in sources:
                raise ValueError("base_report must be a source")
            base = self.reports[proposal.base_report].commit
        elif proposal.kind == "synthesize":
            # An imported winner must not silently turn a local combination into
            # a cross-group experiment. Explicit foreign bases are escalated.
            best = self._visible_best(group_id, local_only=autonomous)
            base = best.commit if best else self.baseline
        else:
            if parent.id not in visible:
                raise ValueError(
                    "default base report is not visible to the target group"
                )
            base = parent.commit
        created = self._new_task(
            proposal.objective, proposal.kind, sources, base, group_id
        )
        if created is not None and autonomous and proposal.kind == "synthesize":
            created.local_synthesis = True
        if created is None:
            self.event(
                "proposal_not_admitted",
                report=parent.id,
                reason="duplicate, capacity or group budget",
            )

    def _share(self, share: Share, parent: Discovery, *, global_policy: bool) -> None:
        if not global_policy:
            raise ValueError("only the global policy may import reports")
        if share.group_id not in self.groups:
            raise ValueError("unknown target group")
        if len(set(share.sources)) != len(share.sources) or any(
            source not in self.reports for source in share.sources
        ):
            raise ValueError("unknown or duplicate source report")
        imported = self.imports.setdefault(share.group_id, [])
        for source in share.sources:
            if (
                self.reports[source].origin_group_id != share.group_id
                and source not in imported
            ):
                imported.append(source)
                self.event(
                    "report_imported",
                    report=parent.id,
                    group=share.group_id,
                    source=source,
                )

    def _controlled_task(
        self, task_id: str, parent: Discovery, *, global_policy: bool
    ) -> Task:
        task = self.tasks.get(task_id)
        if task is None:
            raise ValueError("unknown task")
        if not global_policy and task_id != parent.task_id:
            raise ValueError("worker task controls apply only to their own task")
        return task

    def _pause(self, task: Task) -> None:
        if task.status == "paused" or task.pause_requested:
            return
        if task.status not in ("ready", "running"):
            raise ValueError("only ready or running tasks can be paused")
        task.pause_requested = True
        if task.status == "ready":
            self.ready.remove(task.id)
            self._release_claim(task.id)
            task.status = "paused"
        self.event("task_pause_requested", task=task.id, status=task.status)

    def _resume(self, task: Task) -> None:
        if task.status == "running" and task.pause_requested:
            task.pause_requested = False
        elif task.status == "paused":
            task.pause_requested = False
            self._continue(task)
        else:
            raise ValueError("only paused or pause-requested tasks can be resumed")
        self.event("task_resumed", task=task.id, status=task.status)

    def _control_tasks(
        self, decision: Decision, parent: Discovery, *, global_policy: bool
    ) -> None:
        for action in ("pause", "resume"):
            for task_id in dict.fromkeys(getattr(decision, action)):
                try:
                    task = self._controlled_task(
                        task_id, parent, global_policy=global_policy
                    )
                    if action == "pause":
                        self._pause(task)
                    else:
                        self._resume(task)
                except ValueError as why:
                    self.event(
                        "control_not_applied",
                        report=parent.id,
                        task=task_id,
                        action=action,
                        reason=str(why),
                    )

    def _prioritize(
        self, task_ids: list[str], parent: Discovery, *, global_policy: bool
    ) -> None:
        selected = []
        for task_id in dict.fromkeys(task_ids):
            try:
                task = self._controlled_task(
                    task_id, parent, global_policy=global_policy
                )
                if task.status != "ready":
                    raise ValueError("only ready tasks can be prioritized")
                selected.append(task_id)
            except ValueError as why:
                self.event(
                    "control_not_applied",
                    report=parent.id,
                    task=task_id,
                    action="prioritize",
                    reason=str(why),
                )
        if selected:
            selected_set = set(selected)
            self.ready = selected + [
                task_id for task_id in self.ready if task_id not in selected_set
            ]
            for task_id in selected:
                self.event("task_prioritized", task=task_id, report=parent.id)

    def publish(self, discovery: Discovery, *, hierarchical: bool = False) -> None:
        """Retain a completed turn before any fallible decision-policy work."""
        task = self._check_lease(discovery.task_id, discovery.generation)
        if discovery.id != f"{task.id}:{task.turns}" or discovery.id in self.reports:
            raise ValueError("invalid report identity")
        if (
            discovery.receipt is not None
            and discovery.receipt.commit != discovery.commit
        ):
            raise ValueError("receipt is for a different commit")
        context = self.context_records.get(discovery.id)
        if context is not None and (
            context.task_id != task.id or context.generation != task.turns
        ):
            raise ValueError("context is for a different attempt")
        # Keep the published report independent of objects retained by the caller.
        discovery = discovery.model_copy(deep=True)
        discovery.origin_group_id = task.group_id
        discovery.references = {}
        # Reports are shareable. Route notes separately and never publish payloads,
        # even if an intended recipient has already finished or is out of scope.
        self._publish_requests(task, discovery)
        for index, note in enumerate(discovery.report.messages):
            try:
                self._route_peer(task, f"report:{index}", note)
            except ValueError as why:
                self.event(
                    "peer_rejected", sender=discovery.id, index=index, reason=str(why)
                )
        discovery.report.messages = []
        visible = set(self.visible_report_ids(task.group_id))
        for relation in ("used_sources", "supersedes", "contradicts"):
            known = []
            for ident in dict.fromkeys(getattr(discovery.report, relation)):
                if ident in visible:
                    known.append(ident)
                else:
                    self.event(
                        "invalid_discovery_reference",
                        report=discovery.id,
                        relation=relation,
                        source=ident,
                    )
            discovery.references[relation] = known
        self.reports[discovery.id] = discovery
        if offered := self.peer_offers.get(discovery.id):
            inbox = self._inboxes[task.id]
            for ident in offered:
                inbox.remove(ident)
                self.peer_messages[ident].acknowledged_by = discovery.id
                self.event("peer_acknowledged", message=ident, attempt=discovery.id)
            if not inbox:
                del self._inboxes[task.id]
        if context is not None:
            # A noncontiguous relevance selection must never consume skipped IDs.
            acknowledged = dict.fromkeys(self.delivered.get(task.id, []))
            acknowledged.update(dict.fromkeys(context.report_ids))
            self.delivered[task.id] = list(acknowledged)
            context.acknowledged = True
            self.event(
                "context_acknowledged",
                task=task.id,
                generation=task.turns,
                reports=len(context.report_ids),
            )
        task.last_report = discovery.id
        task.checkpoint = discovery.commit
        if discovery.receipt is not None:
            self.consider(discovery.receipt)
        if discovery.report.status == "continue":
            self._continue(task)
        else:
            task.status = discovery.report.status
            task.pause_requested = False
            self._expire_peers(task)
        self.pending_decisions.append(discovery.id)
        self.event(
            "turn_finished", task=task.id, generation=task.turns, status=task.status
        )
        if hierarchical:
            self._route_hierarchical(discovery)

    def _route_hierarchical(self, parent: Discovery) -> None:
        """Split once at publication, before waiting for a policy slot.

        A checkpoint contains either the entire split or none of it. Retrying
        a pending decision therefore never replays its already handled siblings.
        """
        report = parent.report
        batch = report.proposals[: self.limits.max_new_tasks_per_turn]
        flags = {"cross_group", "high_cost", "major_conflict"}.intersection(report.tags)
        reasons = set(flags)
        local, escalated = [], []
        for index, proposal in enumerate(batch):
            triggers = set(flags)
            if proposal.escalation:
                triggers.add(proposal.escalation)
            if (
                proposal.group_id is not None
                and proposal.group_id != parent.origin_group_id
            ):
                triggers.add("cross_group")
            sources = set(proposal.sources)
            for ident in sources:
                source = self.reports.get(ident)
                if source is None:
                    continue  # Unknown IDs fail the ordinary admission check.
                if source.origin_group_id != parent.origin_group_id:
                    triggers.add("cross_group")
                if proposal.kind == "synthesize" and sources.intersection(
                    source.references.get("contradicts", [])
                ):
                    triggers.add("major_conflict")
            if triggers:
                reasons.update(triggers)
                escalated.append(index)
            else:
                local.append(index)

        if not reasons:
            self.apply_decision(
                parent.id,
                DecisionRecord(
                    decision=Decision(proposals=batch, reason="Local group decision."),
                    policy="worker",
                    input_hash=hashlib.sha256(
                        parent.model_dump_json().encode()
                    ).hexdigest(),
                ),
                autonomous=True,
            )
            return
        self.escalations[parent.id] = Escalation(
            reasons=sorted(reasons), local_indices=local, global_indices=escalated
        )
        self._admit_batch(parent, [batch[i] for i in local], autonomous=True)
        self.event(
            "decision_escalated",
            report=parent.id,
            reasons=",".join(sorted(reasons)),
            local_count=len(local),
            global_count=len(escalated),
        )

    def policy_slots(self, report_id: str) -> int:
        route = self.escalations.get(report_id)
        return self.limits.max_new_tasks_per_turn - (
            len(route.local_indices) if route else 0
        )

    def reserve_decision(self, report_id: str, max_attempts: int) -> bool:
        """Charge a policy attempt before dispatch; interruption never refunds it."""
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if report_id in self.decisions:
            return False
        if report_id not in self.reports or report_id not in self.pending_decisions:
            raise ValueError("decision requires a pending published report")
        attempts = self.decision_attempts.get(report_id, 0)
        if attempts >= max_attempts:
            return False
        self.decision_attempts[report_id] = attempts + 1
        self.event("decision_reserved", report=report_id, attempt=attempts + 1)
        return True

    def apply_decision(
        self,
        report_id: str,
        record: DecisionRecord,
        *,
        global_policy: bool = False,
        autonomous: bool = False,
        observed_tasks: dict[str, Task] | None = None,
    ) -> bool:
        """Admit a final, reviewed proposal batch once, without changing its sources."""
        if report_id in self.decisions:
            return False
        if report_id not in self.reports or report_id not in self.pending_decisions:
            raise ValueError("decision requires a pending published report")
        if report_id in self.escalations and not global_policy:
            raise ValueError("escalated work requires a global policy")
        record = record.model_copy(deep=True)
        discovery = self.reports[report_id]
        # An asynchronous policy can finish after workers advance. Validate all
        # controls against the same pre-application snapshot, so a single decision
        # can still resume and then prioritize a task. Preserve the original record.
        controls = record.decision
        if observed_tasks is not None:
            applicable: dict[str, list[str]] = {}
            for action in ("pause", "resume", "prioritize"):
                applicable[action] = []
                for task_id in dict.fromkeys(getattr(controls, action)):
                    observed = observed_tasks.get(task_id)
                    if observed is not None and observed == self.tasks.get(task_id):
                        applicable[action].append(task_id)
                    else:
                        self.event(
                            "control_not_applied",
                            report=report_id,
                            task=task_id,
                            action=action,
                            reason="stale task snapshot",
                        )
            controls = controls.model_copy(update=applicable)
        for share in record.decision.shares:
            try:
                self._share(share, discovery, global_policy=global_policy)
            except ValueError as why:
                self.event(
                    "share_not_applied",
                    report=discovery.id,
                    group=share.group_id,
                    reason=str(why),
                )
        self._control_tasks(controls, discovery, global_policy=global_policy)
        proposals = record.decision.proposals[: self.policy_slots(report_id)]
        self._admit_batch(
            discovery,
            proposals,
            global_policy=global_policy,
            autonomous=autonomous,
            review=record.review,
        )
        self._prioritize(controls.prioritize, discovery, global_policy=global_policy)
        self.decisions[report_id] = record
        self.pending_decisions.remove(report_id)
        if record.error is not None:
            self.event("decision_failed", report=report_id, reason=record.error[:1000])
        self.event(
            "decision_applied",
            report=report_id,
            policy=record.policy,
            proposal_count=len(proposals),
            global_policy=int(global_policy),
        )
        return True

    def _admit_batch(
        self,
        discovery: Discovery,
        proposals: list[Proposal],
        *,
        global_policy: bool = False,
        autonomous: bool = False,
        review: ProposalReview | None = None,
    ) -> None:
        for i, proposal in enumerate(proposals):
            if (
                proposal.kind == "synthesize"
                and review is not None
                and i not in review.approved_indices
            ):
                self.event(
                    "proposal_not_admitted",
                    report=discovery.id,
                    reason="review rejected",
                )
                continue
            try:
                self._admit(
                    proposal,
                    discovery,
                    global_policy=global_policy,
                    autonomous=autonomous,
                )
            except ValueError as why:
                self.event(
                    "proposal_not_admitted", report=discovery.id, reason=str(why)
                )

    def complete(self, discovery: Discovery) -> None:
        """Compatibility wrapper for the default worker-proposed search policy."""
        self.publish(discovery)
        self.apply_decision(
            discovery.id,
            DecisionRecord(
                decision=Decision(
                    proposals=discovery.report.proposals,
                    reason="Use the worker's proposed experiments.",
                ),
                review=discovery.review,
                policy="worker",
                input_hash=hashlib.sha256(
                    discovery.model_dump_json().encode()
                ).hexdigest(),
            ),
        )


def use_alternate(rotation: Literal["none", "alternate"], generation: int) -> bool:
    return rotation == "alternate" and generation % 2 == 0
