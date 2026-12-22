"""Run the Temporal worker."""

from __future__ import annotations

import asyncio
import logging
import os

from temporalio.worker import Worker

from .activities import promote_checkpoint, rollback, score_batch
from .client import connect_client
from .shared import TASK_QUEUE
from .workflows import EvalPromotionWorkflow


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    identity = os.getenv("WORKER_IDENTITY")
    client = await connect_client(identity=identity)
    print(
        f"Worker connected to local Temporal with identity {client.identity!r} "
        f"on task queue {TASK_QUEUE!r}"
    )
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[EvalPromotionWorkflow],
        activities=[score_batch, promote_checkpoint, rollback],
        max_concurrent_activities=int(os.getenv("MAX_CONCURRENT_ACTIVITIES", "1")),
    )
    await worker.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Worker stopped. Temporal keeps the workflow history.")
