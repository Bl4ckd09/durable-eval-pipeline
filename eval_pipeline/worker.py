"""Run the Temporal worker."""

from __future__ import annotations

import asyncio
import logging
import os

from temporalio.worker import Worker

from .activities import promote_checkpoint, rollback, score_candidate
from .client import connect_client, connection_label
from .shared import TASK_QUEUE
from .workflows import EvalPromotionWorkflow


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    identity = os.getenv("WORKER_IDENTITY")
    client = await connect_client(identity=identity)
    print(
        f"Worker connected to {connection_label()} with identity {client.identity!r} "
        f"on task queue {TASK_QUEUE!r}"
    )
    print("Activity progress appears below. Press Ctrl-C to stop the worker.")
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[EvalPromotionWorkflow],
        activities=[score_candidate, promote_checkpoint, rollback],
    )
    await worker.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Worker stopped. Temporal keeps the workflow history.")
