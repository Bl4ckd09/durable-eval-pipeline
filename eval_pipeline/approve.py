"""Send an approval or rejection signal to a running workflow."""

from __future__ import annotations

import asyncio
import os
import sys

from .client import connect_client
from .workflows import EvalPromotionWorkflow


async def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit(
            "Usage: python -m eval_pipeline.approve WORKFLOW_ID approve|reject"
        )
    workflow_id = sys.argv[1]
    decision = sys.argv[2].lower()
    if decision not in {"approve", "reject"}:
        raise SystemExit("The decision must be 'approve' or 'reject'")

    client = await connect_client(identity=os.getenv("WORKER_IDENTITY"))
    handle = client.get_workflow_handle(workflow_id)
    await handle.signal(EvalPromotionWorkflow.approval, decision == "approve")
    print(f"Sent {decision} signal to {workflow_id}")


if __name__ == "__main__":
    asyncio.run(main())
