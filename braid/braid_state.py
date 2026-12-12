"""Durable task and discovery state, independent of any model or task executor."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Limits(Record):
    initial_workers: int = Field(default=3, ge=1)
    max_workers: int | None = Field(default=8, ge=1)
    max_queued_tasks: int = Field(default=64, ge=1)
    max_new_tasks_per_turn: int = Field(default=2, ge=0)
    max_turns_per_task: int = Field(default=3, ge=1)
    max_total_tasks: int | None = Field(default=None, ge=1)
    rotation: Literal["none", "alternate"] = "none"

    @model_validator(mode="after")
    def valid_capacity(self) -> Limits:
        if self.max_workers is not None and self.initial_workers > self.max_workers:
            raise ValueError("initial_workers exceeds max_workers")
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


class InitialPlan(Record):
    objectives: list[str] = Field(min_length=1)


class TurnReport(Record):
    status: Literal["continue", "complete", "blocked"]
    summary: str = Field(min_length=1, max_length=8000)
    findings: list[str] = Field(default_factory=list, max_length=20)
    proposals: list[Proposal] = Field(default_factory=list, max_length=16)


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
    status: Literal["ready", "running", "complete", "blocked", "expired"] = "ready"
    turns: int = 0
    last_report: str | None = None


class Discovery(Record):
    id: str
    task_id: str
    generation: int
    commit: str
    report: TurnReport
    receipt: Receipt | None = None
    review: ProposalReview | None = None


class Decision(Record):
    """A policy proposes experiments; only the controller can admit them."""

    proposals: list[Proposal] = Field(default_factory=list, max_length=16)
    reason: str = Field(min_length=1, max_length=4000)


class DecisionRecord(Record):
    decision: Decision
    review: ProposalReview | None = None
    policy: str = Field(min_length=1)
    input_hash: str = Field(min_length=1)
    error: str | None = None


class PolicyInput(Record):
    """Serializable policy snapshot, separate from the controller's live state."""

    version: Literal[1] = 1
    objective: str
    trigger: Discovery
    tasks: dict[str, Task]
    discoveries: dict[str, Discovery]
    limits: Limits
    best: Receipt | None = None
    direction: Literal["minimize", "maximize"] = "maximize"
    catalog_path: str


class SearchState(Record):
    version: Literal[1] = 1
    run_id: str
    contract: str
    baseline: str
    limits: Limits
    direction: Literal["minimize", "maximize"] = "maximize"
    best: Receipt | None = None
    tasks: dict[str, Task] = Field(default_factory=dict)
    reports: dict[str, Discovery] = Field(default_factory=dict)
    ready: list[str] = Field(default_factory=list)
    pending_decisions: list[str] = Field(default_factory=list)
    decisions: dict[str, DecisionRecord] = Field(default_factory=dict)
    decision_attempts: dict[str, int] = Field(default_factory=dict)
    events: list[dict[str, str | int]] = Field(default_factory=list)

    def event(self, kind: str, **fields: str | int) -> None:
        self.events.append({"kind": kind, **fields})

    def _new_task(
        self,
        objective: str,
        kind: Literal["explore", "synthesize"],
        sources: list[str],
        base: str,
    ) -> Task | None:
        if not objective.strip():
            raise ValueError("blank task objective")
        key = hashlib.sha256(
            json.dumps(
                [kind, base, sorted(sources), " ".join(objective.split())]
            ).encode()
        ).hexdigest()
        if any(task.key == key for task in self.tasks.values()):
            return None
        if len(self.ready) >= self.limits.max_queued_tasks:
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
        )
        self.tasks[task_id] = task
        self.ready.append(task_id)
        self.event("task_created", task=task_id, task_kind=kind)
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
        for objective in objectives:
            self._new_task(objective, "explore", [], self.baseline)

    def reserve(self) -> list[Task]:
        running = sum(task.status == "running" for task in self.tasks.values())
        cap = self.limits.max_workers
        count = (
            len(self.ready)
            if cap is None
            else min(len(self.ready), max(0, cap - running))
        )
        selected = self.ready[:count]
        del self.ready[:count]
        for task_id in selected:
            task = self.tasks[task_id]
            assert (
                task.status == "ready" and task.turns < self.limits.max_turns_per_task
            )
            task.turns += 1
            task.status = "running"
            self.event("turn_reserved", task=task_id, generation=task.turns)
        return [self.tasks[task_id].model_copy(deep=True) for task_id in selected]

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

    def fail(self, task_id: str, generation: int, reason: str) -> None:
        task = self._check_lease(task_id, generation)
        task.status = (
            "expired" if task.turns >= self.limits.max_turns_per_task else "ready"
        )
        if task.status == "ready":
            self.ready.append(task.id)
        self.event(
            "turn_failed", task=task_id, generation=generation, reason=reason[:1000]
        )

    def consider(self, receipt: Receipt) -> bool:
        """Promotion is separate from task completion and model judgments."""
        if not receipt.valid or receipt.score is None:
            return False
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

    def _admit(self, proposal: Proposal, parent: Discovery) -> None:
        sources = proposal.sources or [parent.id]
        if len(set(sources)) != len(sources) or any(
            x not in self.reports for x in sources
        ):
            raise ValueError("unknown or duplicate source report")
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
            base = self.best.commit if self.best else self.baseline
        else:
            base = parent.commit
        created = self._new_task(proposal.objective, proposal.kind, sources, base)
        if created is None:
            self.event(
                "proposal_not_admitted",
                report=parent.id,
                reason="duplicate or capacity",
            )

    def publish(self, discovery: Discovery) -> None:
        """Retain a completed turn before any fallible decision-policy work."""
        task = self._check_lease(discovery.task_id, discovery.generation)
        if discovery.id != f"{task.id}:{task.turns}" or discovery.id in self.reports:
            raise ValueError("invalid report identity")
        if (
            discovery.receipt is not None
            and discovery.receipt.commit != discovery.commit
        ):
            raise ValueError("receipt is for a different commit")
        # Keep the published report independent of objects retained by the caller.
        discovery = discovery.model_copy(deep=True)
        self.reports[discovery.id] = discovery
        task.last_report = discovery.id
        task.checkpoint = discovery.commit
        if discovery.receipt is not None:
            self.consider(discovery.receipt)
        if discovery.report.status == "continue":
            task.status = (
                "expired" if task.turns >= self.limits.max_turns_per_task else "ready"
            )
            if task.status == "ready":
                self.ready.append(task.id)
        else:
            task.status = discovery.report.status
        self.pending_decisions.append(discovery.id)
        self.event(
            "turn_finished", task=task.id, generation=task.turns, status=task.status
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

    def apply_decision(self, report_id: str, record: DecisionRecord) -> bool:
        """Admit a final, reviewed proposal batch once, without changing its sources."""
        if report_id in self.decisions:
            return False
        if report_id not in self.reports or report_id not in self.pending_decisions:
            raise ValueError("decision requires a pending published report")
        record = record.model_copy(deep=True)
        discovery = self.reports[report_id]
        proposals = record.decision.proposals[: self.limits.max_new_tasks_per_turn]
        for i, proposal in enumerate(proposals):
            if (
                proposal.kind == "synthesize"
                and record.review is not None
                and i not in record.review.approved_indices
            ):
                self.event(
                    "proposal_not_admitted",
                    report=discovery.id,
                    reason="review rejected",
                )
                continue
            try:
                self._admit(proposal, discovery)
            except ValueError as why:
                self.event(
                    "proposal_not_admitted", report=discovery.id, reason=str(why)
                )
        self.decisions[report_id] = record
        self.pending_decisions.remove(report_id)
        if record.error is not None:
            self.event("decision_failed", report=report_id, reason=record.error[:1000])
        self.event(
            "decision_applied",
            report=report_id,
            policy=record.policy,
            proposal_count=len(proposals),
        )
        return True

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
