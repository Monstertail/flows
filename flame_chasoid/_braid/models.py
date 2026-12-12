"""Braid's proposal and durable task state; source edges are provenance, not joins."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Literal

from _parallel_flame_chase_git_pr.models import LaneName, MissionSpec, StrictModel
from pydantic import BaseModel, ConfigDict, Field, model_validator


class JointProposal(StrictModel):
    should_synthesize: bool
    rationale: str = Field(min_length=1, max_length=4000)
    source_report_ids: list[str] = Field(default_factory=list, max_length=3)
    mission: MissionSpec | None = None
    max_turns: int = Field(default=2, ge=1, le=20)

    @model_validator(mode="after")
    def complete_proposal(self) -> JointProposal:
        if self.should_synthesize:
            if self.mission is None or len(set(self.source_report_ids)) < 2:
                raise ValueError("a joint experiment needs a mission and two reports")
            if len(set(self.source_report_ids)) != len(self.source_report_ids):
                raise ValueError("source report ids must be distinct")
        elif self.mission is not None or self.source_report_ids:
            raise ValueError("a skipped proposal must have no mission or sources")
        return self


class ProposalReview(StrictModel):
    approved: bool
    reason: str = Field(min_length=1, max_length=4000)


class DurableModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ProposalBatch(DurableModel):
    id: str
    base_ref: str
    sources: list[dict[str, Any]] = Field(min_length=2, max_length=3)
    attempts: int = Field(default=0, ge=0)


class JointMission(DurableModel):
    id: str
    key: str
    proposal: JointProposal
    sources: list[dict[str, Any]]
    base_ref: str
    status: Literal["queued", "running", "completed", "failed", "expired"] = "queued"
    owner: LaneName | None = None
    turns_used: int = Field(default=0, ge=0)
    max_turns: int = Field(ge=1, le=20)
    deadline: float | None = None
    outcome: str = ""
    prior_blocked: bool = False


class BraidState(DurableModel):
    version: Literal[1] = 1
    run_id: str = ""
    objective_fingerprint: str = ""
    missions: list[JointMission] = Field(default_factory=list)
    pending: ProposalBatch | None = None
    proposal_calls: int = Field(default=0, ge=0)
    last_proposal_turn: int = Field(default=0, ge=0)
    lane_generations: dict[str, int] = Field(default_factory=dict)

    def active_for(self, lane: str) -> JointMission | None:
        return next(
            (
                mission
                for mission in self.missions
                if mission.status == "running" and mission.owner == lane
            ),
            None,
        )

    def enqueue(
        self,
        proposal: JointProposal,
        batch: ProposalBatch,
        *,
        max_missions: int,
        max_turns: int,
    ) -> JointMission | None:
        """Admit referenced observations without requiring a winning candidate.

        This deliberately does not use MissionSpec.dependencies as a scheduler gate:
        source reports can describe failures and hypotheses. Every new code candidate
        still needs the inherited official evaluator before publication.
        """
        if not proposal.should_synthesize:
            return None
        source_map = {str(source["report_id"]): source for source in batch.sources}
        if any(ref not in source_map for ref in proposal.source_report_ids):
            raise ValueError(
                "joint proposal references a report outside its input batch"
            )
        sources = [source_map[ref] for ref in proposal.source_report_ids]
        if len({source["lane"] for source in sources}) < 2:
            raise ValueError("joint proposal must use at least two exploration lanes")
        if proposal.mission is None:
            raise ValueError("joint proposal has no mission")
        key = hashlib.sha256(
            json.dumps(
                [
                    batch.base_ref,
                    sorted(proposal.source_report_ids),
                    " ".join(proposal.mission.objective.split()),
                ],
                ensure_ascii=False,
            ).encode()
        ).hexdigest()
        if any(mission.key == key for mission in self.missions):
            return None
        if len(self.missions) >= max_missions:
            return None
        mission = JointMission(
            id=f"joint-{len(self.missions) + 1}",
            key=key,
            proposal=proposal.model_copy(deep=True),
            sources=json.loads(json.dumps(sources)),
            base_ref=batch.base_ref,
            max_turns=min(proposal.max_turns, max_turns),
        )
        self.missions.append(mission)
        return mission
