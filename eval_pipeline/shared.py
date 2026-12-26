"""Shared data contracts for the workflow, activities, and clients."""

from __future__ import annotations

from dataclasses import dataclass, field

TASK_QUEUE = "durable-eval-pipeline"
BATCH_SIZE = 10
BASELINE = "baseline"
SPLITS = ("dev", "test")


@dataclass
class PipelineInput:
    """Configuration for one evaluation and promotion run."""

    prompts: dict[str, str]
    dataset_hash: str
    example_ids: dict[str, list[str]]
    min_gain: float = 0.05
    approval_timeout_seconds: int = 300
    model: str = "local"


@dataclass
class ScoreRequest:
    prompt: str
    split: str
    example_ids: list[str]
    dataset_hash: str
    model: str = "local"


@dataclass
class BatchScore:
    correct: int
    predictions: dict[str, str | None]
    model: str


@dataclass
class PromptScore:
    prompt: str
    split: str
    correct: int
    total: int
    predictions: dict[str, str | None]
    model: str

    @property
    def accuracy(self) -> float:
        return self.correct / self.total


@dataclass
class PromotionRequest:
    name: str
    prompt: str
    scores: list[PromptScore]
    model: str
    dataset_hash: str
    workflow_id: str
    run_id: str


@dataclass
class RollbackRequest:
    reason: str


@dataclass
class PipelineState:
    phase: str = "created"
    total_candidates: int = 0
    completed_scores: list[PromptScore] = field(default_factory=list)
    best_candidate: str | None = None
    best_score: float | None = None
    min_gain: float | None = None
    review_id: str | None = None
    approval: bool | None = None
    decision: str | None = None


@dataclass
class PipelineResult:
    action: str
    checkpoint: str
    best_candidate: str | None
    best_score: float | None
    reason: str
    scores: list[PromptScore] = field(default_factory=list)
