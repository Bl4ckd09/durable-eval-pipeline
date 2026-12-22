"""End-to-end workflow tests with Temporal's in-process test server."""

from __future__ import annotations

import unittest
import uuid

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from eval_pipeline.activities import promote_checkpoint, rollback, score_candidate
from eval_pipeline.shared import PipelineInput, TASK_QUEUE
from eval_pipeline.workflows import EvalPromotionWorkflow


class EvalPromotionWorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.environment = await WorkflowEnvironment.start_time_skipping()
        self.worker = Worker(
            self.environment.client,
            task_queue=TASK_QUEUE,
            workflows=[EvalPromotionWorkflow],
            activities=[score_candidate, promote_checkpoint, rollback],
        )
        await self.worker.__aenter__()

    async def asyncTearDown(self) -> None:
        await self.worker.__aexit__(None, None, None)
        await self.environment.shutdown()

    def workflow_id(self, suffix: str) -> str:
        return f"test-{suffix}-{uuid.uuid4().hex}"

    async def test_gate_passes_then_approval_promotes(self) -> None:
        handle = await self.environment.client.start_workflow(
            EvalPromotionWorkflow.run,
            PipelineInput(
                candidates=["approved-candidate"],
                promotion_threshold=0.0,
                flakiness_rate=0.0,
                activity_delay_seconds=0.0,
            ),
            id=self.workflow_id("approve"),
            task_queue=TASK_QUEUE,
        )
        await handle.signal(EvalPromotionWorkflow.approval, True)
        result = await handle.result()

        self.assertEqual("promoted", result.action)
        self.assertEqual("approved-candidate", result.checkpoint)

    async def test_gate_failure_rolls_back(self) -> None:
        result = await self.environment.client.execute_workflow(
            EvalPromotionWorkflow.run,
            PipelineInput(
                candidates=["below-gate"],
                promotion_threshold=1.0,
                flakiness_rate=0.0,
                previous_best="stable-before-gate",
                activity_delay_seconds=0.0,
            ),
            id=self.workflow_id("gate-fail"),
            task_queue=TASK_QUEUE,
        )

        self.assertEqual("rolled_back", result.action)
        self.assertEqual("stable-before-gate", result.checkpoint)
        self.assertEqual("score gate failed", result.reason)

    async def test_flaky_activity_retries_then_succeeds(self) -> None:
        handle = await self.environment.client.start_workflow(
            EvalPromotionWorkflow.run,
            PipelineInput(
                candidates=["retry-once-candidate"],
                promotion_threshold=0.0,
                flakiness_rate=0.5,
                activity_delay_seconds=0.0,
                max_activity_attempts=6,
            ),
            id=self.workflow_id("retry"),
            task_queue=TASK_QUEUE,
        )
        await handle.signal(EvalPromotionWorkflow.approval, True)
        result = await handle.result()

        self.assertEqual("promoted", result.action)
        self.assertGreater(result.scores[0].attempt, 1)

    async def test_approval_timeout_rolls_back(self) -> None:
        result = await self.environment.client.execute_workflow(
            EvalPromotionWorkflow.run,
            PipelineInput(
                candidates=["timeout-candidate"],
                promotion_threshold=0.0,
                flakiness_rate=0.0,
                previous_best="stable-before-timeout",
                approval_timeout_seconds=1,
                activity_delay_seconds=0.0,
            ),
            id=self.workflow_id("timeout"),
            task_queue=TASK_QUEUE,
        )

        self.assertEqual("rolled_back", result.action)
        self.assertEqual("stable-before-timeout", result.checkpoint)
        self.assertEqual("approval timed out", result.reason)


if __name__ == "__main__":
    unittest.main()

