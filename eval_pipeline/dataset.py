"""Load examples and fingerprint both splits from the same bytes."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

from .shared import SPLITS

ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Example:
    text: str
    label: str


def load_dataset() -> tuple[str, dict[str, dict[str, Example]]]:
    files = [(ROOT / "data" / f"{split}.jsonl").read_bytes() for split in SPLITS]
    dataset_hash = hashlib.sha256(b"\0".join(files)).hexdigest()
    return dataset_hash, {
        split: {
            row["id"]: Example(row["text"], row["label"])
            for row in map(json.loads, contents.splitlines())
        }
        for split, contents in zip(SPLITS, files, strict=True)
    }
