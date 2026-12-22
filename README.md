# durable-eval-pipeline

A prompt evaluation pipeline on Temporal that survives a killed worker and
refuses to promote a prompt that is not clearly better.

It scores four prompts on real customer messages with a local open model. The
best new prompt must then beat the current one on questions it has not seen, and
a person must approve it. No API key or cloud account is needed.

## Result: the gate said no

| Prompt | Dev, 80 questions | Test, 80 new questions |
|---|---|---|
| `baseline` | 53 | 52 |
| `few_shot` | **55** | 54 |
| `rules` | 51 | not run |
| `definitions` | 48 | not run |

`few_shot` won on dev, but on test it gained only 2 questions out of 80. The gate
asks for at least 5 percentage points, which is 4 questions, so the pipeline kept
the baseline.

The gain is also well within noise. `few_shot` fixed 11 answers and broke 9
others (exact McNemar test, p = 0.82).

## Crash test

`scripts/crash_demo.py` kills the first worker with `SIGKILL` while it is scoring
a batch, starts a second worker, and audits the Temporal history afterwards.

| Check | Result |
|---|---|
| Batches finished by worker 1 before the kill | 5 |
| Batches finished by worker 2 | 43 |
| Batches completed exactly once | 48 of 48 |
| Finished batches lost or scored again | 0 |
| Interrupted batch | Finished by worker 2 on attempt 2 |
| Same workflow run again with no crash | All 480 answers identical |
| Time, with the crash and without | 27.3 min and 26.7 min |

Each batch holds 10 questions. A finished batch is never scored again. The batch
that was interrupted starts over, so the model can see up to 10 questions twice.
The evidence is in [`evidence/crash-run.json`](evidence/crash-run.json).

Temporal noticed the dead worker when its heartbeat stopped, and gave the batch to
worker 2:

![Temporal event: attempt 2 on worker-2, last failure is a heartbeat timeout](docs/handover.png)

The workflow then ran to the end and kept the baseline:

![Completed workflow with the result rolled_back](docs/crash-run.png)

## How it works

```mermaid
flowchart LR
    P[4 prompts] --> D[Score on dev]
    D --> B[Best new prompt]
    B --> T[Score it and the baseline on test]
    T --> G{Gain of 5 points or more?}
    G -->|no| K[Keep the baseline]
    G -->|yes| H{Person approves?}
    H -->|no, or no reply| K
    H -->|yes| W[Write the promoted prompt]
```

- The workflow input holds the prompt texts and a hash of the dataset, so an edit
  during a run cannot change what is being scored.
- A llama.cpp grammar limits the model to the 8 labels.
- Timeouts, lost connections and 5xx replies are retried. 4xx replies are not.
- Promotion writes the prompt and its score record together. A retry cannot
  replace a later promotion.

## Data

160 customer messages from [Banking77](https://arxiv.org/abs/2003.04807), across 8
card topics that are easy to confuse. Dev and test each have 10 messages per
topic and share none. See [`data/README.md`](data/README.md).

## Run it

You need uv, the Temporal CLI, llama.cpp and a GGUF model.

```bash
uv sync
uv run pytest -q

llama-server -m qwen2.5-1.5b-instruct-q4_k_m.gguf \
  --alias qwen2.5-1.5b-instruct --port 8099 --ctx-size 2048 --parallel 1 --jinja

# in a second terminal
MODEL_NAME=qwen2.5-1.5b-instruct make crash-demo
```

The model is Q4_K_M from
[Qwen2.5-1.5B-Instruct-GGUF](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF).
Both runs together took about 54 minutes on a laptop CPU.

## Limits

- 80 test questions can only show large differences.
- One small model and one task. The scores say nothing about other models.
- The test split has been used once. A new set of prompts needs new test questions.
- The crash test kills a worker. It does not kill the Temporal server or the
  model server.

## Licence

Code: MIT. Data: CC BY 4.0, from PolyAI.
