"""The deterministic evaluation and promotion workflow."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from .activities import promote_checkpoint, rollback, score_candidate
    from .shared import (
        CandidateScore,
        PipelineInput,
        PipelineResult,
        PipelineState,
        PromotionRequest,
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
            total_candidates=len(pipeline_input.candidates),
            promotion_threshold=pipeline_input.promotion_threshold,
        )

        retry_policy = RetryPolicy(
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
            maximum_interval=timedelta(seconds=8),
            maximum_attempts=pipeline_input.max_activity_attempts,
        )
        activity_timeout = max(30.0, pipeline_input.activity_delay_seconds * 4 + 15)
        score_calls = [
            workflow.execute_activity(
                score_candidate,
                ScoreRequest(
                    candidate=candidate,
                    flakiness_rate=pipeline_input.flakiness_rate,
                    delay_seconds=pipeline_input.activity_delay_seconds,
                ),
                start_to_close_timeout=timedelta(seconds=activity_timeout),
                heartbeat_timeout=timedelta(seconds=2),
                retry_policy=retry_policy,
            )
            for candidate in pipeline_input.candidates
        ]
        scores = list(await asyncio.gather(*score_calls))
        scores.sort(key=lambda item: item.candidate)
        self._state.completed_scores = scores

        best = max(scores, key=lambda item: (item.score, item.candidate))
        self._state.best_candidate = best.candidate
        self._state.best_score = best.score

        if best.score < pipeline_input.promotion_threshold:
            return await self._roll_back(
                pipeline_input,
                scores,
                "score gate failed",
            )

        self._state.phase = "awaiting_approval"
        try:
            await workflow.wait_condition(
                lambda: self._state.approval is not None,
                timeout=timedelta(seconds=pipeline_input.approval_timeout_seconds),
            )
        except asyncio.TimeoutError:
            return await self._roll_back(
                pipeline_input,
                scores,
                "approval timed out",
            )

        if self._state.approval is not True:
            return await self._roll_back(
                pipeline_input,
                scores,
                "human rejected promotion",
            )

        self._state.phase = "promoting"
        checkpoint = await workflow.execute_activity(
            promote_checkpoint,
            PromotionRequest(candidate=best.candidate, score=best.score),
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        self._state.phase = "complete"
        self._state.decision = "promoted"
        return PipelineResult(
            action="promoted",
            checkpoint=checkpoint,
            best_candidate=best.candidate,
            best_score=best.score,
            reason="score gate passed and a human approved promotion",
            scores=scores,
        )

    async def _roll_back(
        self,
        pipeline_input: PipelineInput,
        scores: list[CandidateScore],
        reason: str,
    ) -> PipelineResult:
        self._state.phase = "rolling_back"
        checkpoint = await workflow.execute_activity(
            rollback,
            RollbackRequest(previous_best=pipeline_input.previous_best, reason=reason),
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        self._state.phase = "complete"
        self._state.decision = "rolled_back"
        return PipelineResult(
            action="rolled_back",
            checkpoint=checkpoint,
            best_candidate=self._state.best_candidate,
            best_score=self._state.best_score,
            reason=reason,
            scores=scores,
        )

    @workflow.signal(name="approval")
    async def approval(self, approved: bool) -> None:
        self._state.approval = approved

    @workflow.query(name="current_state")
    def current_state(self) -> PipelineState:
        return self._state

    @staticmethod
    def _validate(pipeline_input: PipelineInput) -> None:
        if not pipeline_input.candidates:
            raise ValueError("At least one candidate is required")
        if len(set(pipeline_input.candidates)) != len(pipeline_input.candidates):
            raise ValueError("Candidate strings must be unique")
        if not 0 <= pipeline_input.promotion_threshold <= 1:
            raise ValueError("The promotion threshold must be between 0 and 1")
        if not 0 <= pipeline_input.flakiness_rate <= 1:
            raise ValueError("The flakiness rate must be between 0 and 1")
        if pipeline_input.approval_timeout_seconds <= 0:
            raise ValueError("The approval timeout must be positive")
        if pipeline_input.activity_delay_seconds < 0:
            raise ValueError("The activity delay cannot be negative")
        if pipeline_input.max_activity_attempts < 1:
            raise ValueError("The maximum activity attempts must be positive")
