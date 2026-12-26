"""Local integration tests for the evaluation gate and its input data."""

import asyncio
import hashlib
import json
import re
from collections import Counter
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from temporalio import activity
from temporalio.api.enums.v1 import RetryState
from temporalio.client import WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from eval_pipeline import activities
from eval_pipeline.shared import BATCH_SIZE, TASK_QUEUE, PromotionRequest, PromptScore
from eval_pipeline.starter import _input_from_env
from eval_pipeline.workflows import EvalPromotionWorkflow
from scripts.build_dataset import INTENTS

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def dataset():
    return {
        split: [
            json.loads(line)
            for line in (ROOT / "data" / f"{split}.jsonl").read_text().splitlines()
        ]
        for split in ("dev", "test")
    }


def normalize(text):
    return " ".join(text.casefold().split())


def test_dataset_splits_and_few_shot_examples_are_disjoint(dataset):
    ids, texts = set(), set()
    for rows in dataset.values():
        assert Counter(row["label"] for row in rows) == {
            intent: 10 for intent in INTENTS
        }
        for row in rows:
            text = normalize(row["text"])
            assert row["id"] not in ids
            assert text not in texts
            ids.add(row["id"])
            texts.add(text)

    few_shot_prompt = (ROOT / "prompts" / "few_shot.txt").read_text()
    examples = re.findall(
        r"^Example: (.+)\nLabel: (\S+)$", few_shot_prompt, re.MULTILINE
    )
    assert examples
    assert len(examples) == len(re.findall(r"^Example:", few_shot_prompt, re.MULTILINE))
    assert all(
        normalize(example) not in texts and label in INTENTS
        for example, label in examples
    )


@pytest.fixture
def scenario(monkeypatch, tmp_path, dataset):
    monkeypatch.setenv("PROMOTED_DIR", str(tmp_path))
    monkeypatch.setenv("MODEL_NAME", "local")
    monkeypatch.setenv("MODEL_URL", "http://127.0.0.1:8080")
    pipeline = _input_from_env()
    candidate = "few_shot"
    pipeline = replace(
        pipeline,
        prompts={
            name: pipeline.prompts[name] for name in ("baseline", candidate, "rules")
        },
        example_ids={
            split: [row["id"] for row in rows[:BATCH_SIZE]]
            for split, rows in dataset.items()
        },
        min_gain=0.05,
        approval_timeout_seconds=300,
    )
    return pipeline, candidate


def mock_model(monkeypatch, dataset, pipeline, candidate, mode):
    responses = {
        (pipeline.prompts[name], row["text"]): (
            row["label"]
            if i < limit
            else next(label for label in INTENTS if label != row["label"])
        )
        for split, rows in dataset.items()
        for name, limit in (
            ("baseline", 6 if split == "dev" else 8),
            (candidate, 9),
            ("rules", 8 if split == "dev" else 10),
        )
        for i, row in enumerate(rows[:BATCH_SIZE])
    }
    first = dataset["test" if mode == "non_label" else "dev"][0]
    probe_prompt = pipeline.prompts["baseline" if mode == "client_error" else candidate]
    probe = (probe_prompt, first["text"])
    attempts = []

    def respond(request):
        messages = json.loads(request.content)["messages"]
        key = (messages[0]["content"], messages[1]["content"])
        output = responses[key]
        if key == probe:
            attempts.append(activity.info().attempt)
            if mode == "client_error":
                return httpx.Response(400)
            if mode == "retry" and len(attempts) == 1:
                return httpx.Response(503)
            if mode == "non_label":
                output = f"I think the answer is {output}"
        return httpx.Response(
            200,
            json={"model": "test-model", "choices": [{"message": {"content": output}}]},
        )

    monkeypatch.setattr(
        activities,
        "_model_client",
        lambda: httpx.AsyncClient(
            base_url="http://127.0.0.1:8080", transport=httpx.MockTransport(respond)
        ),
    )
    return attempts


async def start_workflow(environment, pipeline):
    return await environment.client.start_workflow(
        EvalPromotionWorkflow.run, pipeline, id="eval-test", task_queue=TASK_QUEUE
    )


def workflow_worker(environment):
    return Worker(
        environment.client,
        task_queue=TASK_QUEUE,
        workflows=[EvalPromotionWorkflow],
        activities=[
            activities.score_batch,
            activities.promote_checkpoint,
            activities.rollback,
        ],
    )


async def await_approval(handle):
    async with asyncio.timeout(10):
        while (
            await handle.query(EvalPromotionWorkflow.current_state)
        ).phase != "awaiting_approval":
            await asyncio.sleep(0.01)


@pytest.mark.parametrize(
    ("mode", "min_gain", "approval", "rollback_reason"),
    [
        ("approve", 0.10, True, None),
        ("below_min_gain", 0.15, None, "score gate failed"),
        ("reject", 0.05, False, "human rejected promotion"),
        ("timeout", 0.05, None, "approval timed out"),
        ("retry", 0.05, True, None),
        ("non_label", 0.05, None, "score gate failed"),
    ],
)
def test_evaluation_outcomes(
    monkeypatch, tmp_path, dataset, scenario, mode, min_gain, approval, rollback_reason
):
    pipeline, candidate = scenario
    attempts = mock_model(monkeypatch, dataset, pipeline, candidate, mode)

    async def run():
        async with (
            await WorkflowEnvironment.start_time_skipping() as environment,
            workflow_worker(environment),
        ):
            handle = await start_workflow(
                environment, replace(pipeline, min_gain=min_gain)
            )
            if approval is not None or mode == "timeout":
                await await_approval(handle)
            if approval is not None:
                state = await handle.query(EvalPromotionWorkflow.current_state)
                assert state.review_id
                with pytest.raises(WorkflowUpdateFailedError):
                    await handle.execute_update(
                        EvalPromotionWorkflow.approval, args=["previous-run", True]
                    )
                assert await handle.execute_update(
                    EvalPromotionWorkflow.approval, args=[state.review_id, approval]
                )
            return await handle.result()

    result = asyncio.run(run())
    if rollback_reason is None:
        assert (result.action, result.checkpoint) == ("promoted", candidate)
        assert (tmp_path / "prompt.txt").read_text() == pipeline.prompts[candidate]
        assert (
            json.loads((tmp_path / "record.json").read_text())["model"] == "test-model"
        )
    else:
        assert (result.action, result.checkpoint, result.reason) == (
            "rolled_back",
            "baseline",
            rollback_reason,
        )
        assert not (tmp_path / "prompt.txt").exists()

    dev_scores = {
        score.prompt: score for score in result.scores if score.split == "dev"
    }
    assert set(dev_scores) == {"baseline", candidate, "rules"}
    assert (dev_scores["baseline"].correct, dev_scores["baseline"].total) == (
        6,
        BATCH_SIZE,
    )
    assert (dev_scores[candidate].correct, dev_scores[candidate].total) == (
        9,
        BATCH_SIZE,
    )
    test_scores = {
        score.prompt: score for score in result.scores if score.split == "test"
    }
    assert set(test_scores) == {"baseline", candidate}
    assert test_scores["baseline"].correct == 8
    assert test_scores[candidate].correct == (8 if mode == "non_label" else 9)
    if mode == "retry":
        assert attempts == [1, 2]
    if mode == "non_label":
        assert test_scores[candidate].predictions[dataset["test"][0]["id"]] is None


def test_http_400_is_non_retryable(monkeypatch, dataset, scenario):
    pipeline, candidate = scenario
    attempts = mock_model(monkeypatch, dataset, pipeline, candidate, "client_error")

    async def run():
        async with (
            await WorkflowEnvironment.start_time_skipping() as environment,
            workflow_worker(environment),
        ):
            handle = await start_workflow(environment, pipeline)
            with pytest.raises(WorkflowFailureError):
                await handle.result()
            return await handle.fetch_history()

    history = asyncio.run(run())
    failures = [
        event.activity_task_failed_event_attributes
        for event in history.events
        if event.HasField("activity_task_failed_event_attributes")
    ]
    assert [failure.retry_state for failure in failures] == [
        RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE
    ]
    assert attempts == [1]


def test_promotion_is_idempotent(scenario, tmp_path):
    pipeline, candidate = scenario
    request = PromotionRequest(
        name=candidate,
        prompt=pipeline.prompts[candidate],
        scores=[PromptScore(candidate, "dev", 9, 10, {}, pipeline.model)],
        model=pipeline.model,
        dataset_hash=pipeline.dataset_hash,
        workflow_id="promotion-test",
        run_id="same-run",
    )

    def snapshot():
        return {
            path.relative_to(tmp_path): path.read_bytes()
            for path in tmp_path.rglob("*")
            if path.is_file()
        }

    async def run():
        environment = ActivityEnvironment()
        assert (
            await environment.run(activities.promote_checkpoint, request) == candidate
        )
        current = tmp_path / "current"
        target = current.readlink()
        assert not target.is_absolute()
        assert (tmp_path / "prompt.txt").read_text() == request.prompt
        record = json.loads((tmp_path / "record.json").read_text())
        assert (record["name"], record["workflow_id"], record["run_id"]) == (
            candidate,
            request.workflow_id,
            request.run_id,
        )
        assert record["dataset_hash"] == request.dataset_hash
        assert (
            record["prompt_hash"] == hashlib.sha256(request.prompt.encode()).hexdigest()
        )
        first = snapshot()
        assert (
            await environment.run(activities.promote_checkpoint, request) == candidate
        )
        assert current.readlink() == target
        assert snapshot() == first

        later = replace(request, run_id="later-run", prompt="A newer approved prompt")
        await environment.run(activities.promote_checkpoint, later)
        await environment.run(activities.promote_checkpoint, request)
        assert (tmp_path / "prompt.txt").read_text() == later.prompt

    asyncio.run(run())


def test_decision_must_match_pending_review_once():
    async def run():
        machine = EvalPromotionWorkflow()
        state = machine.current_state()
        state.phase = "scoring"
        state.review_id = "current"
        with pytest.raises(ValueError):
            machine.validate_approval("current", True)
        assert not await machine.approval("current", True)
        state.phase = "awaiting_approval"
        assert not await machine.approval("old", True)
        assert not await machine.approval("current", "false")
        assert state.approval is None
        assert await machine.approval("current", False)
        assert not await machine.approval("current", True)
        assert state.approval is False

    asyncio.run(run())
