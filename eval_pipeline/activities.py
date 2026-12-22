"""Score prompt batches and publish approved prompts."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
from pathlib import Path

import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from .dataset import ROOT, load_dataset
from .shared import (
    BASELINE,
    BatchScore,
    PromotionRequest,
    RollbackRequest,
    ScoreRequest,
)


def _model_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=os.getenv("MODEL_URL", "http://127.0.0.1:8099"),
        timeout=25,
        trust_env=False,
    )


@activity.defn
async def score_batch(request: ScoreRequest) -> BatchScore:
    dataset_hash, dataset = load_dataset()
    if dataset_hash != request.dataset_hash:
        raise ApplicationError(
            "Dataset differs from workflow input", non_retryable=True
        )
    labels = {example.label for split in dataset.values() for example in split.values()}
    grammar = "root ::= " + " | ".join(map(json.dumps, sorted(labels)))
    examples = dataset[request.split]
    predictions = {}
    correct = 0
    model = ""
    async with _model_client() as client:
        for example_id in request.example_ids:
            example = examples[example_id]
            try:
                async with asyncio.timeout(25):
                    response = await client.post(
                        "/v1/chat/completions",
                        json={
                            "model": request.model,
                            "messages": [
                                {"role": "system", "content": request.prompt},
                                {"role": "user", "content": example.text},
                            ],
                            "temperature": 0,
                            "seed": 2026,
                            "max_tokens": 16,
                            "grammar": grammar,
                        },
                    )
            except (httpx.TransportError, TimeoutError):
                raise ApplicationError(
                    "Model request failed", type="ModelTransportError"
                ) from None
            if not response.is_success:
                raise ApplicationError(
                    f"Model returned HTTP {response.status_code}",
                    type="ModelHTTPError",
                    non_retryable=response.status_code < 500,
                )
            try:
                payload = response.json()
                response_model = payload["model"]
                output = payload["choices"][0]["message"]["content"]
            except (ValueError, KeyError, IndexError, TypeError):
                raise ApplicationError(
                    "Invalid model response", non_retryable=True
                ) from None
            if (
                not isinstance(response_model, str)
                or not response_model
                or (model and response_model != model)
            ):
                raise ApplicationError("Inconsistent model name", non_retryable=True)
            model = response_model
            label = output.strip() if isinstance(output, str) else None
            predictions[example_id] = label if label in labels else None
            correct += predictions[example_id] == example.label
            activity.heartbeat(len(predictions))
    return BatchScore(correct, predictions, model)


@activity.defn
async def promote_checkpoint(request: PromotionRequest) -> str:
    root = Path(os.getenv("PROMOTED_DIR", str(ROOT / "promoted"))).resolve()
    root.mkdir(parents=True, exist_ok=True)
    version = ".runs/" + hashlib.sha256(request.run_id.encode()).hexdigest()
    record = {
        "name": request.name,
        "scores": [
            {
                "prompt": score.prompt,
                "split": score.split,
                "correct": score.correct,
                "total": score.total,
                "accuracy": score.accuracy,
            }
            for score in request.scores
        ],
        "model": request.model,
        "dataset_hash": request.dataset_hash,
        "workflow_id": request.workflow_id,
        "run_id": request.run_id,
        "prompt_hash": hashlib.sha256(request.prompt.encode()).hexdigest(),
    }
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        current = root / "current"
        previous = os.readlink(current) if current.is_symlink() else ""
        # A retry must not replace a later promotion.
        published = previous
        while published:
            if published == version:
                return request.name
            published = (root / published / ".previous").read_text(encoding="utf-8")

        generation = root / version
        generation.mkdir(parents=True, exist_ok=True)
        (generation / "prompt.txt").write_text(request.prompt, encoding="utf-8")
        (generation / "record.json").write_text(
            json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        (generation / ".previous").write_text(previous, encoding="utf-8")
        for name in ("prompt.txt", "record.json"):
            path = root / name
            target = f"current/{name}"
            if not path.is_symlink():
                path.symlink_to(target)
            elif os.readlink(path) != target:
                raise ApplicationError(
                    "Unexpected promotion symlink", non_retryable=True
                )
        next_link = root / ".next"
        next_link.unlink(missing_ok=True)
        next_link.symlink_to(version)
        # Publish both files at once. Resolve current once to read a matched pair.
        next_link.replace(current)
    return request.name


@activity.defn
async def rollback(request: RollbackRequest) -> str:
    activity.logger.info("Keep the baseline: %s", request.reason)
    return BASELINE
