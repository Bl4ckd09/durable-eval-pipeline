"""Shared data contracts for the workflow, activities, and clients."""

from __future__ import annotations

from dataclasses import dataclass, field


TASK_QUEUE = "durable-eval-pipeline"


@dataclass
class PipelineInput:
    """Configuration for one evaluation and promotion run."""

    candidates: list[str]
    promotion_threshold: float
    flakiness_rate: float
    previous_best: str = "stable-v1"
    approval_timeout_seconds: int = 300
    activity_delay_seconds: float = 3.0
    max_activity_attempts: int = 6


@dataclass
class ScoreRequest:
    candidate: str
    flakiness_rate: float
    delay_seconds: float


@dataclass
class CandidateScore:
    candidate: str
    score: float
    attempt: int


@dataclass
class PromotionRequest:
    candidate: str
    score: float


@dataclass
class RollbackRequest:
    previous_best: str
    reason: str


@dataclass
class PipelineState:
    phase: str = "created"
    total_candidates: int = 0
    completed_scores: list[CandidateScore] = field(default_factory=list)
    best_candidate: str | None = None
    best_score: float | None = None
    promotion_threshold: float | None = None
    approval: bool | None = None
    decision: str | None = None


@dataclass
class PipelineResult:
    action: str
    checkpoint: str
    best_candidate: str | None
    best_score: float | None
    reason: str
    scores: list[CandidateScore] = field(default_factory=list)

