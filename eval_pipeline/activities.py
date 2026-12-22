"""Activities that score candidates and apply the gate decision."""

from __future__ import annotations

import asyncio
import hashlib

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .shared import CandidateScore, PromotionRequest, RollbackRequest, ScoreRequest


def _unit_interval(value: str) -> float:
    digest = hashlib.sha256(value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") / float(2**64)


def _candidate_delay(candidate: str, base_delay: float) -> float:
    if base_delay <= 0:
        return 0.0
    spread = int.from_bytes(
        hashlib.sha256(candidate.encode("utf-8")).digest()[:2], "big"
    ) % 4
    return base_delay * (1 + spread * 0.5)


async def _sleep_with_heartbeats(seconds: float, candidate: str, attempt: int) -> None:
    remaining = seconds
    while remaining > 0:
        activity.heartbeat(
            {"candidate": candidate, "attempt": attempt, "remaining_seconds": remaining}
        )
        interval = min(0.5, remaining)
        await asyncio.sleep(interval)
        remaining -= interval


@activity.defn
async def score_candidate(request: ScoreRequest) -> CandidateScore:
    """Return a stable score and fail deterministically on selected attempts."""

    attempt = activity.info().attempt
    delay = _candidate_delay(request.candidate, request.delay_seconds)
    activity.logger.info(
        "SCORE START candidate=%r attempt=%d delay=%.2fs",
        request.candidate,
        attempt,
        delay,
    )
    await _sleep_with_heartbeats(delay, request.candidate, attempt)

    failure_roll = _unit_interval(f"{request.candidate}:attempt:{attempt}:failure")
    if failure_roll < request.flakiness_rate:
        activity.logger.warning(
            "SCORE RETRY candidate=%r attempt=%d deterministic_roll=%.3f rate=%.3f",
            request.candidate,
            attempt,
            failure_roll,
            request.flakiness_rate,
        )
        raise ApplicationError(
            "The deterministic flaky scorer rejected this attempt",
            type="FlakyScorerError",
        )

    score = round(_unit_interval(f"{request.candidate}:score"), 4)
    activity.logger.info(
        "SCORE COMPLETE candidate=%r attempt=%d score=%.4f",
        request.candidate,
        attempt,
        score,
    )
    return CandidateScore(candidate=request.candidate, score=score, attempt=attempt)


@activity.defn
async def promote_checkpoint(request: PromotionRequest) -> str:
    activity.logger.info(
        "PROMOTE checkpoint=%r score=%.4f", request.candidate, request.score
    )
    return request.candidate


@activity.defn
async def rollback(request: RollbackRequest) -> str:
    activity.logger.info(
        "ROLLBACK checkpoint=%r reason=%s", request.previous_best, request.reason
    )
    return request.previous_best
