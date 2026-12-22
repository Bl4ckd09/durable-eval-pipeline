This example fans out deterministic candidate scoring as Temporal activities.
It gates checkpoint promotion on a score threshold and a human signal.
It shows retry history, rollback, state queries, and crash-safe resume.

# Durable eval pipeline

The workflow scores each candidate concurrently with `asyncio.gather`. Each score and failure decision comes from a SHA-256 digest of the candidate and attempt number. The workflow performs no I/O, random calls, or wall-clock reads.

## Local quickstart

You need Python 3.14 or later and the Temporal CLI.

1. Create the environment:

   ```bash
   make venv
   ```

2. Start the local server in terminal 1:

   ```bash
   make dev
   ```

3. Start the worker in terminal 2:

   ```bash
   make worker
   ```

4. Start a workflow in terminal 3:

   ```bash
   make run
   ```

   Copy the printed `WORKFLOW_ID`. The starter prints state changes until the run finishes.

5. Query the live state from terminal 4:

   ```bash
   temporal workflow query --workflow-id WORKFLOW_ID --type current_state
   ```

6. Approve or reject the candidate:

   ```bash
   make approve WORKFLOW_ID=WORKFLOW_ID DECISION=approve
   make approve WORKFLOW_ID=WORKFLOW_ID DECISION=reject
   ```

No promotion activity runs before the workflow receives an approval signal.

## Crash and resume

This demo uses eight activities with different deterministic delays. Keep the local server running throughout the demo.

1. Start the worker in terminal 1:

   ```bash
   make worker
   ```

2. Start the demo in terminal 2:

   ```bash
   make crash-demo
   ```

3. Wait for one or more `SCORE COMPLETE` lines in terminal 1.
4. Press Ctrl-C in terminal 1 while other activities still run.
5. Restart the worker in terminal 1:

   ```bash
   make worker
   ```

6. Compare the logs. Completed candidates do not print a new `SCORE START` line. Interrupted candidates start again after their heartbeat timeout.
7. Copy the workflow ID from terminal 2 and approve it:

   ```bash
   make approve WORKFLOW_ID=WORKFLOW_ID DECISION=approve
   ```

The workflow continues from Temporal history. The worker keeps no local progress file.

## Temporal Cloud

Create `.env` in this repository, or set `TEMPORAL_ENV_FILE` to another file. This nested checkout can use `TEMPORAL_ENV_FILE=../../../.env`. The file must contain these values:

```dotenv
TEMPORAL_ADDRESS=your-account.tmprl.cloud:7233
TEMPORAL_NAMESPACE=your-namespace
TEMPORAL_API_KEY=your-api-key
```

Run `make worker` and `make run` as before. The client enables TLS and uses Temporal Cloud when `TEMPORAL_API_KEY` exists. Without that key, it connects to `localhost:7233` in the `default` namespace.

`WORKER_IDENTITY` overrides the default `pid@hostname` identity that Temporal records in workflow history. Set it to keep a machine name out of published screenshots. Leave it empty to keep the SDK default.

## Evidence from a Temporal Cloud run

These screenshots come from one real run on Temporal Cloud, workflow
`eval-promotion-crash-resume`, in an `eu-west-2` namespace. The run used 6
candidates, a flakiness rate of 0.4, and a promotion threshold of 0.55.

The two workers ran with `WORKER_IDENTITY` set to `worker-1` and `worker-2`. The
first worker was killed after it scored 2 of the 6 candidates. The second worker
then started and scored only the remaining 4. Because the identity is explicit,
the history shows the handover directly.

![Namespace active in eu-west-2](docs/01-namespace-active.jpg)

The namespace, region, and capacity mode.

![Completed workflows](docs/02-workflow-list.jpg)

The run completed. The task queue is `durable-eval-pipeline`.

![Run summary with input and result](docs/03-run-summary.jpg)

The run took 59.8 seconds across 47 history events and 9.21 KB of history.
Temporal estimated 18 billable Actions for the whole run. The result promoted
`chain-of-thought-prompt` at 0.9312. The scores record which attempt finally
succeeded, including attempt 5 for `concise-system-prompt`.

![Fan-out under worker-1](docs/04-worker-1-fanout.jpg)

Events 5 to 10 schedule all 6 `score_candidate` activities at once, which is the
`asyncio.gather` fan-out. Event 4 records the identity `worker-1`. Events 12 and
15 are the only two scores that worker finished before it was killed.

![worker-2 resumes and retries](docs/05-worker-2-resume-and-retries.jpg)

This is the durability evidence. From event 24 the identity is `worker-2`, so a
different process picked the work up. It did not restart the two candidates that
worker-1 had already scored. Events 25 and 30 show activities on attempt 3 and
attempt 5, driven by the `RetryPolicy` rather than by application code.

![Approval signal and promotion](docs/06-approval-and-promotion.jpg)

Event 35 starts the 15 minute approval timer. Event 36 is the `approval` signal.
Event 40 cancels the timer. Events 41 to 43 run `promote_checkpoint`. Event 47
completes the workflow with the promotion result.

Two notes on reading these. The namespace Actions chart aggregates on a delay
and can still read 0 shortly after a run, so the per-run Billable Actions
estimate on the run summary is the accurate figure. The sticky task queue names
such as `worker-2-990dfc...` are derived from the worker identity, which is why
setting `WORKER_IDENTITY` keeps a machine name out of both columns.

## What Temporal replaces

- `RetryPolicy` replaces a custom retry loop and records exponential backoff in workflow history.
- Workflow history replaces a custom checkpoint log for completed activities and signals.
- A restarted worker replays history and resumes pending work without a custom watchdog or resume routine.

Run all tests with `make test`. The tests use `temporalio.testing.WorkflowEnvironment` and need no external server.
