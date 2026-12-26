"""The deterministic evaluation and promotion workflow."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from datetime import timedelta
from fractions import Fraction

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from .activities import promote_checkpoint, rollback, score_batch
    from .shared import (
        BASELINE,
        BATCH_SIZE,
        SPLITS,
        PipelineInput,
        PipelineResult,
        PipelineState,
        PromotionRequest,
        PromptScore,
        RollbackRequest,
        ScoreRequest,
    )


@workflow.defn
class EvalPromotionWorkflow:
    """Score candidates, enforce the gate, and apply a human decision."""

    def __init__(self) -> None:
        self._state = PipelineState()

    @workflow.run
    async def run(self, pipeline_input: PipelineInput) -> PipelineResult:
        self._validate(pipeline_input)
        self._state = PipelineState(
            phase="scoring",
            total_candidates=len(pipeline_input.prompts),
            min_gain=pipeline_input.min_gain,
        )

        for name in sorted(pipeline_input.prompts):
            await self._score(pipeline_input, name, "dev")
        best = max(
            (
                score
                for score in self._state.completed_scores
                if score.prompt != BASELINE
            ),
            key=lambda score: (score.correct, score.prompt),
        )
        self._state.best_candidate = best.prompt

        baseline_test = await self._score(pipeline_input, BASELINE, "test")
        candidate_test = await self._score(pipeline_input, best.prompt, "test")
        self._state.best_score = candidate_test.accuracy
        gain = candidate_test.correct - baseline_test.correct
        if (
            gain <= 0
            or gain < Fraction(str(pipeline_input.min_gain)) * candidate_test.total
        ):
            return await self._roll_back("score gate failed")

        # A copied approval command must not apply to a later run of the same ID.
        review = {
            "run": workflow.info().run_id,
            "candidate": best.prompt,
            "prompt": pipeline_input.prompts[best.prompt],
            "dataset": pipeline_input.dataset_hash,
            "scores": [asdict(score) for score in self._state.completed_scores],
        }
        self._state.review_id = hashlib.sha256(
            json.dumps(review, sort_keys=True).encode()
        ).hexdigest()
        self._state.phase = "awaiting_approval"
        try:
            await workflow.wait_condition(
                lambda: self._state.approval is not None,
                timeout=timedelta(seconds=pipeline_input.approval_timeout_seconds),
            )
        except TimeoutError:
            return await self._roll_back("approval timed out")

        finally:
            self._state.review_id = None

        if self._state.approval is not True:
            return await self._roll_back("human rejected promotion")

        self._state.phase = "promoting"
        checkpoint = await workflow.execute_activity(
            promote_checkpoint,
            PromotionRequest(
                name=best.prompt,
                prompt=pipeline_input.prompts[best.prompt],
                scores=self._state.completed_scores,
                model=candidate_test.model,
                dataset_hash=pipeline_input.dataset_hash,
                workflow_id=workflow.info().workflow_id,
                run_id=workflow.info().run_id,
            ),
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        return self._finish(
            "promoted", checkpoint, "score gate passed and a human approved promotion"
        )

    async def _score(
        self, pipeline_input: PipelineInput, name: str, split: str
    ) -> PromptScore:
        ids = pipeline_input.example_ids[split]
        correct = 0
        predictions = {}
        scores = self._state.completed_scores
        model = scores[0].model if scores else ""
        for start in range(0, len(ids), BATCH_SIZE):
            batch = await workflow.execute_activity(
                score_batch,
                ScoreRequest(
                    pipeline_input.prompts[name],
                    split,
                    ids[start : start + BATCH_SIZE],
                    pipeline_input.dataset_hash,
                    pipeline_input.model,
                ),
                activity_id=f"{split}:{name}:{start // BATCH_SIZE}",
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=35),
                retry_policy=RetryPolicy(maximum_attempts=6),
            )
            if model and model != batch.model:
                raise ApplicationError(
                    "Model changed during evaluation", non_retryable=True
                )
            model = batch.model
            correct += batch.correct
            predictions.update(batch.predictions)
        score = PromptScore(name, split, correct, len(ids), predictions, model)
        scores.append(score)
        return score

    async def _roll_back(self, reason: str) -> PipelineResult:
        self._state.phase = "rolling_back"
        checkpoint = await workflow.execute_activity(
            rollback,
            RollbackRequest(reason=reason),
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        return self._finish("rolled_back", checkpoint, reason)

    def _finish(self, action: str, checkpoint: str, reason: str) -> PipelineResult:
        self._state.phase = "complete"
        self._state.decision = action
        return PipelineResult(
            action=action,
            checkpoint=checkpoint,
            best_candidate=self._state.best_candidate,
            best_score=self._state.best_score,
            reason=reason,
            scores=self._state.completed_scores,
        )

    @workflow.signal(name="approval")
    async def legacy_approval(self, approved: bool) -> None:
        # Only replay decisions recorded before this patch. New signals cannot
        # approve anything without the run-specific review identifier.
        if not workflow.patched("bound-review-v1"):
            self._state.approval = approved

    @workflow.update(name="review")
    async def approval(self, review_id: str, approved: bool) -> bool:
        if not self._can_review(review_id, approved):
            return False
        self._state.approval = approved
        return True

    def _can_review(self, review_id: str, approved: bool) -> bool:
        state = self._state
        return not (
            state.phase != "awaiting_approval"
            or state.approval is not None
            or not state.review_id
            or review_id != state.review_id
            or type(approved) is not bool
        )

    @approval.validator
    def validate_approval(self, review_id: str, approved: bool) -> None:
        # Validation happens before acceptance. The handler rechecks because
        # another decision may have completed since validation.
        if not self._can_review(review_id, approved):
            raise ValueError("No matching pending review")

    @workflow.query(name="current_state")
    def current_state(self) -> PipelineState:
        return self._state

    @staticmethod
    def _validate(pipeline_input: PipelineInput) -> None:
        if BASELINE not in pipeline_input.prompts or len(pipeline_input.prompts) < 2:
            raise ApplicationError(
                "A baseline and a candidate are required", non_retryable=True
            )
        if not 0 <= pipeline_input.min_gain <= 1:
            raise ApplicationError(
                "min_gain must be between 0 and 1", non_retryable=True
            )
        if pipeline_input.approval_timeout_seconds <= 0:
            raise ApplicationError(
                "Approval timeout must be positive", non_retryable=True
            )
        seen = set()
        for split in SPLITS:
            ids = pipeline_input.example_ids.get(split, [])
            unique = set(ids)
            if (
                not ids
                or len(ids) % BATCH_SIZE
                or len(unique) != len(ids)
                or seen & unique
            ):
                raise ApplicationError(
                    "Splits must have disjoint, unique IDs in full batches",
                    non_retryable=True,
                )
            seen.update(unique)
