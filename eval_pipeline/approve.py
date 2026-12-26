"""Send an approval or rejection to a running workflow."""

from __future__ import annotations

import asyncio
import os
import sys

from temporalio.client import WorkflowUpdateFailedError

from .client import connect_client
from .workflows import EvalPromotionWorkflow


async def main() -> None:
    if len(sys.argv) != 4 or not sys.argv[3].strip():
        raise SystemExit(
            "Usage: python -m eval_pipeline.approve WORKFLOW_ID approve|reject REVIEW_ID"
        )
    workflow_id = sys.argv[1]
    decision = sys.argv[2].lower()
    if decision not in {"approve", "reject"}:
        raise SystemExit("The decision must be 'approve' or 'reject'")

    client = await connect_client(identity=os.getenv("WORKER_IDENTITY"))
    handle = client.get_workflow_handle(workflow_id)
    try:
        accepted = await handle.execute_update(
            EvalPromotionWorkflow.approval, args=[sys.argv[3], decision == "approve"]
        )
    except WorkflowUpdateFailedError as exc:
        raise SystemExit(f"Decision refused: {exc.cause}") from exc
    if not accepted:
        raise SystemExit("Decision refused. Check the pending review and run ID.")
    print(f"Recorded {decision} for {workflow_id}")


if __name__ == "__main__":
    asyncio.run(main())
