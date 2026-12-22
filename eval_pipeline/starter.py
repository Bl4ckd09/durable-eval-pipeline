"""Start one workflow and show its durable state until completion."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from dataclasses import asdict

from .client import connect_client, connection_label
from .shared import PipelineInput, TASK_QUEUE
from .workflows import EvalPromotionWorkflow


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _int_env(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _input_from_env() -> PipelineInput:
    raw_candidates = os.getenv(
        "CANDIDATES",
        "concise-system-prompt|reasoning-first-prompt|tool-aware-prompt|safe-fallback-prompt",
    )
    candidates = [item.strip() for item in raw_candidates.split("|") if item.strip()]
    return PipelineInput(
        candidates=candidates,
        promotion_threshold=_float_env("PROMOTION_THRESHOLD", 0.65),
        flakiness_rate=_float_env("FLAKINESS_RATE", 0.35),
        previous_best=os.getenv("PREVIOUS_BEST", "stable-v1"),
        approval_timeout_seconds=_int_env("APPROVAL_TIMEOUT_SECONDS", 300),
        activity_delay_seconds=_float_env("ACTIVITY_DELAY_SECONDS", 3.0),
        max_activity_attempts=_int_env("MAX_ACTIVITY_ATTEMPTS", 6),
    )


async def main() -> None:
    client = await connect_client(identity=os.getenv("WORKER_IDENTITY"))
    workflow_id = os.getenv("WORKFLOW_ID") or f"eval-pipeline-{uuid.uuid4().hex[:12]}"
    pipeline_input = _input_from_env()
    handle = await client.start_workflow(
        EvalPromotionWorkflow.run,
        pipeline_input,
        id=workflow_id,
        task_queue=TASK_QUEUE,
    )
    print(f"WORKFLOW_ID={workflow_id}", flush=True)
    print(
        f"Started on {connection_label()} with {len(pipeline_input.candidates)} candidates",
        flush=True,
    )
    print(
        f"Query: temporal workflow query --workflow-id {workflow_id} --type current_state",
        flush=True,
    )

    if os.getenv("START_ONLY") == "1":
        return

    result_task = asyncio.create_task(handle.result())
    previous_state = ""
    while not result_task.done():
        done, _ = await asyncio.wait({result_task}, timeout=1.0)
        if done:
            break
        try:
            state = await handle.query(EvalPromotionWorkflow.current_state)
        except Exception as exc:
            message = f"State query pending: {type(exc).__name__}"
            if message != previous_state:
                print(message, flush=True)
                previous_state = message
            continue
        state_json = json.dumps(asdict(state), sort_keys=True)
        if state_json != previous_state:
            print(f"STATE {state_json}", flush=True)
            previous_state = state_json
            if state.phase == "awaiting_approval":
                print(
                    "Signal with: "
                    f"make approve WORKFLOW_ID={workflow_id} DECISION=approve",
                    flush=True,
                )

    result = await result_task
    print(f"RESULT {json.dumps(asdict(result), sort_keys=True)}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
