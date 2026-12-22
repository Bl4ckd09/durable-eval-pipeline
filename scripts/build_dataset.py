"""Build the fixed Banking77 evaluation splits."""

import csv
import io
import json
import random
from pathlib import Path
from urllib.request import urlopen

SOURCE = (
    "https://raw.githubusercontent.com/PolyAI-LDN/task-specific-datasets/"
    "57ec275d8078af65b7731c2a98be812d844a6d6b/banking_data/test.csv"
)
INTENTS = (
    "card_arrival",
    "card_delivery_estimate",
    "lost_or_stolen_card",
    "compromised_card",
    "card_payment_not_recognised",
    "card_not_working",
    "contactless_not_working",
    "activate_my_card",
)
SEED = 2026
PER_INTENT = 10


def main() -> None:
    with urlopen(SOURCE, timeout=30) as response:
        source = response.read().decode("utf-8")
    groups = {label: [] for label in INTENTS}
    seen = set()
    for index, row in enumerate(csv.DictReader(io.StringIO(source)), 1):
        label = row["category"]
        text = row["text"]
        key = " ".join(text.casefold().split())
        if label in groups and key not in seen:
            seen.add(key)
            groups[label].append(
                {"id": f"banking77-{index}", "text": text, "label": label}
            )

    rng = random.Random(SEED)

    def shuffled(rows):
        return sorted(rows, key=lambda _: rng.random())

    splits = {"dev": [], "test": []}
    for label, rows in groups.items():
        if len(rows) < 2 * PER_INTENT:
            raise ValueError(f"Not enough distinct examples for {label}")
        sample = shuffled(rows)[: 2 * PER_INTENT]
        splits["dev"].extend(sample[:PER_INTENT])
        splits["test"].extend(sample[PER_INTENT:])

    data = Path(__file__).resolve().parents[1] / "data"
    data.mkdir(exist_ok=True)
    for split, rows in splits.items():
        (data / f"{split}.jsonl").write_text(
            "".join(
                json.dumps(row, ensure_ascii=False) + "\n" for row in shuffled(rows)
            ),
            encoding="utf-8",
            newline="\n",
        )


if __name__ == "__main__":
    main()
