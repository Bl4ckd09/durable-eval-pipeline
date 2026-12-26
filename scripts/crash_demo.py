"""Kill a local Temporal worker mid-batch and audit recovery from history."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import signal
import socket
import sys
import uuid
from collections import Counter, defaultdict
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from time import monotonic

from temporalio.api.enums.v1 import PendingActivityState
from temporalio.api.history.v1 import HistoryEvent
from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowHandle
from temporalio.converter import DataConverter
from temporalio.service import RPCError, RPCStatusCode

from eval_pipeline.shared import (
    BATCH_SIZE,
    TASK_QUEUE,
    PipelineInput,
    PipelineResult,
    ScoreRequest,
)
from eval_pipeline.starter import _input_from_env
from eval_pipeline.workflows import EvalPromotionWorkflow

HOST = "127.0.0.1"
RPC_TIMEOUT = timedelta(seconds=2)
MIN_COMPLETED = 5


@dataclass
class Batch:
    schedule: HistoryEvent
    starts: list[HistoryEvent] = field(default_factory=list)
    completions: list[HistoryEvent] = field(default_factory=list)

    @property
    def activity_id(self):
        return self.schedule.activity_task_scheduled_event_attributes.activity_id

    def evidence(self):
        starts = [
            {"event_id": e.event_id, "identity": a.identity, "attempt": a.attempt}
            for e in self.starts
            if (a := e.activity_task_started_event_attributes)
        ]
        return {
            "activity_id": self.activity_id,
            "scheduled_event_id": self.schedule.event_id,
            "starts": starts,
            "completions": [
                {
                    "event_id": e.event_id,
                    "identity": a.identity,
                    "started_event_id": a.started_event_id,
                }
                for e in self.completions
                if (a := e.activity_task_completed_event_attributes)
            ],
            "last_attempt": starts[-1]["attempt"] if starts else None,
        }


async def score_history(handle):
    batches = {}
    history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
    for event in history.events:
        kind = event.WhichOneof("attributes")
        if kind == "activity_task_scheduled_event_attributes":
            if (
                event.activity_task_scheduled_event_attributes.activity_type.name
                == "score_batch"
            ):
                batches[event.event_id] = Batch(event)
        elif (
            kind
            in (
                "activity_task_started_event_attributes",
                "activity_task_completed_event_attributes",
            )
            and (batch := batches.get(getattr(event, kind).scheduled_event_id))
            is not None
        ):
            events = (
                batch.starts
                if kind.startswith("activity_task_started")
                else batch.completions
            )
            events.append(event)
    return batches


def active_batch(description):
    return next(
        (
            a
            for a in description.raw_description.pending_activities
            if a.activity_type.name == "score_batch"
            and a.state == PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
            and a.last_worker_identity == "worker-1"
            and a.attempt > 0
        ),
        None,
    )


def check_running(process):
    if process.returncode is not None:
        raise RuntimeError(
            f"Process {process.pid} exited with status {process.returncode}"
        )


async def crash_worker(handle, worker):
    async with asyncio.timeout(600):
        while True:
            check_running(worker)
            description = await handle.describe(rpc_timeout=RPC_TIMEOUT)
            if description.status != WorkflowExecutionStatus.RUNNING:
                break
            if (active := active_batch(description)) is not None:
                batches = await score_history(handle)
                if (
                    sum(bool(batch.completions) for batch in batches.values())
                    >= MIN_COMPLETED
                ):
                    worker.send_signal(signal.SIGSTOP)
                    batches = await score_history(handle)
                    frozen = active_batch(
                        await handle.describe(rpc_timeout=RPC_TIMEOUT)
                    )
                    if frozen and (
                        frozen.activity_id,
                        frozen.attempt,
                        frozen.last_started_time,
                    ) == (active.activity_id, active.attempt, active.last_started_time):
                        scheduled = [
                            batch.schedule.event_id
                            for batch in batches.values()
                            if batch.activity_id == frozen.activity_id
                            and not batch.completions
                        ]
                        if len(scheduled) != 1:
                            raise RuntimeError(
                                "Active batch does not have one pending schedule"
                            )
                        worker.kill()
                        if await worker.wait() != -signal.SIGKILL:
                            raise RuntimeError("Worker 1 did not exit from SIGKILL")
                        return {
                            "activity_id": frozen.activity_id,
                            "scheduled_event_id": scheduled[0],
                            "attempt": frozen.attempt,
                            "identity": frozen.last_worker_identity,
                            "state": PendingActivityState.Name(frozen.state),
                            "last_started_time": frozen.last_started_time.ToJsonString(),
                            "worker_pid": worker.pid,
                        }, {
                            sid: batch
                            for sid, batch in batches.items()
                            if batch.completions
                        }
                    worker.send_signal(signal.SIGCONT)
            await asyncio.sleep(0.2)
    raise RuntimeError("Workflow closed before a batch could be interrupted")


async def approve_and_wait(handle, worker):
    async with asyncio.timeout(5400):
        while True:
            check_running(worker)
            if (
                await handle.describe(rpc_timeout=RPC_TIMEOUT)
            ).status != WorkflowExecutionStatus.RUNNING:
                return await handle.result()
            try:
                state = await handle.query(
                    EvalPromotionWorkflow.current_state, rpc_timeout=RPC_TIMEOUT
                )
            except RPCError as exc:
                if exc.status not in (
                    RPCStatusCode.CANCELLED,
                    RPCStatusCode.DEADLINE_EXCEEDED,
                    RPCStatusCode.UNAVAILABLE,
                ):
                    raise
            else:
                if state.phase == "awaiting_approval":
                    accepted = await handle.execute_update(
                        EvalPromotionWorkflow.approval,
                        args=[state.review_id, True],
                        rpc_timeout=RPC_TIMEOUT,
                    )
                    if not accepted:
                        raise RuntimeError("Review was no longer pending")
                    return await handle.result()
            await asyncio.sleep(0.5)


def expected_work(pipeline_input: PipelineInput, result: PipelineResult):
    candidate = result.best_candidate
    if candidate not in pipeline_input.prompts or candidate == "baseline":
        raise RuntimeError(f"Invalid selected candidate: {candidate!r}")
    return {
        (split, name): pipeline_input.example_ids[split]
        for split, names in (
            ("dev", pipeline_input.prompts),
            ("test", ("baseline", candidate)),
        )
        for name in names
    }


def predictions(result, expected):
    sets = {(score.split, score.prompt): score.predictions for score in result.scores}
    if (
        len(sets) != len(result.scores)
        or sets.keys() != expected.keys()
        or any(labels.keys() != set(expected[key]) for key, labels in sets.items())
    ):
        raise RuntimeError("Workflow result did not contain the full prediction set")
    return sets


def logical_work(request):
    return request.prompt, request.split, frozenset(request.example_ids)


async def audit(pipeline_input, expected, batches, completed_before_kill, interrupted):
    requests = {
        f"{split}:{name}:{offset // BATCH_SIZE}": ScoreRequest(
            pipeline_input.prompts[name],
            split,
            ids[offset : offset + BATCH_SIZE],
            pipeline_input.dataset_hash,
            pipeline_input.model,
        )
        for (split, name), ids in expected.items()
        for offset in range(0, len(ids), BATCH_SIZE)
    }
    logical_ids = {logical_work(request): aid for aid, request in requests.items()}
    by_logical_id = defaultdict(list)
    errors = []
    for batch in batches.values():
        aid = batch.activity_id
        [request] = await DataConverter.default.decode(
            batch.schedule.activity_task_scheduled_event_attributes.input.payloads,
            [ScoreRequest],
        )
        logical_id = aid
        if request != requests.get(aid):
            errors.append(f"Unexpected ID or scoring input for batch {aid}")
            logical_id = logical_ids.get(logical_work(request), aid)
        by_logical_id[logical_id].append(batch)
        if not batch.starts or len(batch.completions) != 1:
            errors.append(
                f"Batch {aid} did not start and complete exactly once in history"
            )
            continue
        finished = batch.completions[0]
        completion = finished.activity_task_completed_event_attributes
        last = batch.starts[-1]
        worker = (
            "worker-1"
            if batch.schedule.event_id in completed_before_kill
            else "worker-2"
        )
        if (
            completion.started_event_id != last.event_id
            or last.event_id >= finished.event_id
            or completion.identity
            != last.activity_task_started_event_attributes.identity
            or completion.identity != worker
        ):
            errors.append(f"Completion for batch {aid} does not match its final start")
    for aid in requests.keys() - by_logical_id.keys():
        errors.append(f"Missing batch {aid}")
    for aid, schedules in by_logical_id.items():
        if len(schedules) > 1:
            errors.append(f"Batch {aid} was scheduled {len(schedules)} times")

    lost = []
    rerun = []
    for sid, before in completed_before_kill.items():
        aid = before.activity_id
        after = batches.get(sid)
        if (
            not after
            or before.completions != after.completions[: len(before.completions)]
        ):
            lost.append(aid)
        if len(by_logical_id[aid]) > 1 or (
            after
            and (
                len(after.completions) > len(before.completions)
                or len(after.starts) > len(before.starts)
            )
        ):
            rerun.append(aid)
    if lost or rerun:
        errors.append(f"Completed batches lost: {lost}; repeated: {rerun}")

    resumed = batches.get(interrupted["scheduled_event_id"])
    last = (
        resumed.starts[-1].activity_task_started_event_attributes
        if resumed and resumed.starts
        else None
    )
    recovered = (
        last is not None
        and resumed.activity_id == interrupted["activity_id"]
        and last.attempt > interrupted["attempt"]
        and last.identity == "worker-2"
        and len(resumed.completions) == 1
        and resumed.completions[0].activity_task_completed_event_attributes.identity
        == "worker-2"
    )
    if not recovered:
        errors.append(
            "The interrupted batch did not complete on worker-2 on a later attempt"
        )

    evidence = [batch.evidence() for batch in batches.values()]
    return {
        "interrupted_batch": interrupted,
        "interrupted_batch_recovered": recovered,
        "completed_before_kill": [
            batch.activity_id for batch in completed_before_kill.values()
        ],
        "completed_batches_by_worker": dict(
            Counter(
                completion["identity"]
                for batch in evidence
                for completion in batch["completions"]
            )
        ),
        "batches_completed_exactly_once": sum(
            len(schedules) == 1 and len(schedules[0].completions) == 1
            for schedules in by_logical_id.values()
        ),
        "worker_1_completed_batch_rerun": bool(rerun),
        "lost_completed_batches": lost,
        "rerun_completed_batches": rerun,
        "score_batches": evidence,
        "retried_batches": [
            {
                "activity_id": batch["activity_id"],
                "attempt_numbers": list(range(1, batch["last_attempt"] + 1)),
            }
            for batch in evidence
            if (batch["last_attempt"] or 0) > 1
        ],
        "attempt_note": "Temporal can collapse intermediate attempts. Numbers are implied by the final attempt; worker identities are listed only when observed.",
        "errors": errors,
    }


async def start_worker(address, namespace, work_dir, identity):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("TEMPORAL_")
    }
    env.update(
        TEMPORAL_LOCAL_ADDRESS=address,
        TEMPORAL_LOCAL_NAMESPACE=namespace,
        WORKER_IDENTITY=identity,
        MAX_CONCURRENT_ACTIVITIES="1",
        PROMOTED_DIR=str(work_dir / "promoted"),
    )
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "eval_pipeline.worker",
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )


async def start_workflow(client, pipeline_input, name) -> WorkflowHandle:
    return await client.start_workflow(
        EvalPromotionWorkflow.run, pipeline_input, id=name, task_queue=TASK_QUEUE
    )


async def run_workflows(client, address, namespace, work_dir, evidence_path):
    pipeline_input = _input_from_env()
    worker = await start_worker(address, namespace, work_dir, "worker-1")
    try:
        started = monotonic()
        crash = await start_workflow(client, pipeline_input, "crash-run")
        interrupted, completed = await crash_worker(crash, worker)
        print(
            f"Killed worker-1 with {interrupted['activity_id']} active after {len(completed)} completions",
            flush=True,
        )
        worker = await start_worker(address, namespace, work_dir, "worker-2")
        result = await approve_and_wait(crash, worker)
        wall_time = monotonic() - started
        expected = expected_work(pipeline_input, result)
        report = await audit(
            pipeline_input, expected, await score_history(crash), completed, interrupted
        )

        started = monotonic()
        uninterrupted = await start_workflow(
            client, pipeline_input, "uninterrupted-run"
        )
        control = await approve_and_wait(uninterrupted, worker)
        identical = predictions(result, expected) == predictions(
            control, expected_work(pipeline_input, control)
        )
        print(f"All predictions identical: {json.dumps(identical)}")
        if evidence_path:
            report.update(
                workflow_id=crash.id,
                run_id=crash.result_run_id,
                wall_time_seconds=wall_time,
                result=asdict(result),
                uninterrupted_workflow_id=uninterrupted.id,
                uninterrupted_run_id=uninterrupted.result_run_id,
                uninterrupted_result=asdict(control),
                uninterrupted_wall_time_seconds=monotonic() - started,
                predictions_identical=identical,
            )
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            evidence_path.write_text(
                json.dumps(report, indent=2) + "\n", encoding="utf-8"
            )
            print(f"Evidence: {evidence_path}")
        for error in report["errors"]:
            print(error, file=sys.stderr)
        return bool(report["errors"])
    finally:
        if worker.returncode is None:
            with suppress(ProcessLookupError):
                worker.kill()
        await worker.wait()


async def connect_local(server, address, namespace):
    async with asyncio.timeout(20):
        while True:
            check_running(server)
            try:
                client = await asyncio.wait_for(
                    Client.connect(address, namespace=namespace), timeout=2
                )
                await client.workflow_service.describe_namespace(
                    DescribeNamespaceRequest(namespace=namespace),
                    timeout=RPC_TIMEOUT,
                )
                return client
            except (RuntimeError, TimeoutError, RPCError):
                await asyncio.sleep(0.2)


async def demo(evidence_path, keep_ui):
    asyncio.get_running_loop().add_signal_handler(
        signal.SIGTERM, asyncio.current_task().cancel
    )
    with socket.socket() as grpc, socket.socket() as ui:
        grpc.bind((HOST, 0))
        ui.bind((HOST, 0))
        grpc_port = grpc.getsockname()[1]
        ui_port = ui.getsockname()[1]
    address = f"{HOST}:{grpc_port}"
    namespace = f"crash-demo-{uuid.uuid4().hex[:8]}"
    server_dir = Path(mkdtemp(prefix="eval-temporal-"))
    server = None
    ready = False
    try:
        with (server_dir / "temporal.log").open("wb") as log:
            server = await asyncio.create_subprocess_exec(
                "temporal",
                "server",
                "start-dev",
                "--ip",
                HOST,
                "--port",
                str(grpc_port),
                "--ui-ip",
                HOST,
                "--ui-port",
                str(ui_port),
                "--namespace",
                namespace,
                "--db-filename",
                str(server_dir / "temporal.sqlite"),
                "--disable-config-env",
                "--disable-config-file",
                stdin=asyncio.subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        client = await connect_local(server, address, namespace)
        ready = True
        with TemporaryDirectory(prefix="eval-worker-") as work_dir:
            return await run_workflows(
                client, address, namespace, Path(work_dir), evidence_path
            )
    finally:
        if keep_ui and ready and server.returncode is None:
            print(
                f"Temporal UI: http://{HOST}:{ui_port}/namespaces/{namespace}/workflows (PID {server.pid}; files: {server_dir})"
            )
        else:
            if server is not None and server.returncode is None:
                with suppress(ProcessLookupError):
                    server.terminate()
                try:
                    await asyncio.wait_for(server.wait(), timeout=5)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        server.kill()
                    await server.wait()
            shutil.rmtree(server_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    flags = parser.add_mutually_exclusive_group()
    flags.add_argument(
        "--keep-ui",
        action="store_true",
        help="Leave the isolated server and its SQLite history running",
    )
    flags.add_argument(
        "--no-evidence", action="store_true", help="Do not save evidence or scores"
    )
    args = parser.parse_args()
    evidence_path = None if args.no_evidence else Path("evidence/crash-run.json")
    sys.exit(asyncio.run(demo(evidence_path, args.keep_ui)))
