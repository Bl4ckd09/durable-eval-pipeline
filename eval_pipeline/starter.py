"""Start one workflow and show its durable state until completion."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from dataclasses import asdict

from temporalio.service import RPCError

from .client import connect_client
from .dataset import ROOT, load_dataset
from .shared import TASK_QUEUE, PipelineInput
from .workflows import EvalPromotionWorkflow


def _input_from_env() -> PipelineInput:
    dataset_hash, dataset = load_dataset()
    return PipelineInput(
        prompts={
            path.stem: path.read_text(encoding="utf-8")
            for path in sorted((ROOT / "prompts").glob("*.txt"))
        },
        dataset_hash=dataset_hash,
        example_ids={split: list(examples) for split, examples in dataset.items()},
        min_gain=float(os.getenv("MIN_GAIN", "0.05")),
        approval_timeout_seconds=int(os.getenv("APPROVAL_TIMEOUT_SECONDS", "300")),
        model=os.getenv("MODEL_NAME", "local"),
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
        f"Started on local Temporal with {len(pipeline_input.prompts)} prompts",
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
        except RPCError as exc:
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
                    "Record a decision with "
                    f"make approve WORKFLOW_ID={workflow_id} DECISION=approve REVIEW_ID={state.review_id}",
                    flush=True,
                )

    result = await result_task
    print(f"RESULT {json.dumps(asdict(result), sort_keys=True)}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
