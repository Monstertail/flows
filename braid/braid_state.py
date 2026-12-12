"""Durable task and discovery state, independent of any model or task executor."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator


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

    @model_validator(mode="after")
    def valid_capacity(self) -> Limits:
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


class InitialPlan(Record):
    objectives: list[str] = Field(min_length=1)


class TurnReport(Record):
    status: Literal["continue", "complete", "blocked"]
    summary: str = Field(min_length=1, max_length=8000)
    findings: list[str] = Field(default_factory=list, max_length=20)
    proposals: list[Proposal] = Field(default_factory=list, max_length=16)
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
    decisions: dict[str, DecisionRecord] = Field(default_factory=dict)
    decision_attempts: dict[str, int] = Field(default_factory=dict)
    context_records: dict[str, ContextRecord] = Field(default_factory=dict)
    delivered: dict[str, list[str]] = Field(default_factory=dict)
    events: list[dict[str, str | int]] = Field(default_factory=list)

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
        for sources in self.imports.values():
            if len(set(sources)) != len(sources) or any(
                source not in self.reports for source in sources
            ):
                raise ValueError("unknown or duplicate imported report")
        return self

    def event(self, kind: str, **fields: str | int) -> None:
        self.events.append({"kind": kind, **fields})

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

    def _visible_best(self, group_id: str) -> Receipt | None:
        candidates = (
            [self.baseline_receipt] if self.baseline_receipt is not None else []
        )
        for ident in self.visible_report_ids(group_id):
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
                continue
            if task.pause_requested:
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
        elif task.pause_requested:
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
            self._continue(task)
        else:
            task.status = "blocked"
            task.pause_requested = False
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
        self, proposal: Proposal, parent: Discovery, *, global_policy: bool = False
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
            best = self._visible_best(group_id)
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
        context = self.context_records.get(discovery.id)
        if context is not None and (
            context.task_id != task.id or context.generation != task.turns
        ):
            raise ValueError("context is for a different attempt")
        # Keep the published report independent of objects retained by the caller.
        discovery = discovery.model_copy(deep=True)
        discovery.origin_group_id = task.group_id
        discovery.references = {}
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

    def apply_decision(
        self,
        report_id: str,
        record: DecisionRecord,
        *,
        global_policy: bool = False,
    ) -> bool:
        """Admit a final, reviewed proposal batch once, without changing its sources."""
        if report_id in self.decisions:
            return False
        if report_id not in self.reports or report_id not in self.pending_decisions:
            raise ValueError("decision requires a pending published report")
        record = record.model_copy(deep=True)
        discovery = self.reports[report_id]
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
        self._control_tasks(record.decision, discovery, global_policy=global_policy)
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
                self._admit(proposal, discovery, global_policy=global_policy)
            except ValueError as why:
                self.event(
                    "proposal_not_admitted", report=discovery.id, reason=str(why)
                )
        self._prioritize(
            record.decision.prioritize, discovery, global_policy=global_policy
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
            global_policy=int(global_policy),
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
