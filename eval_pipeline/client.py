"""Create a local or Temporal Cloud client without extra dependencies."""

from __future__ import annotations

import os
from pathlib import Path

from temporalio.client import Client


_TEMPORAL_KEYS = {
    "TEMPORAL_ADDRESS",
    "TEMPORAL_NAMESPACE",
    "TEMPORAL_API_KEY",
}


def _env_files() -> list[Path]:
    configured = os.getenv("TEMPORAL_ENV_FILE")
    if configured:
        return [Path(configured).expanduser()]
    return [Path.cwd() / ".env"]


def _load_temporal_env() -> None:
    for env_file in _env_files():
        if not env_file.is_file():
            continue
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if key not in _TEMPORAL_KEYS:
                continue
            value = value.strip().strip('"').strip("'")
            os.environ.setdefault(key, value)
        return


def connection_label() -> str:
    _load_temporal_env()
    if os.getenv("TEMPORAL_API_KEY"):
        return "Temporal Cloud"
    return "local Temporal"


async def connect_client(identity: str | None = None) -> Client:
    _load_temporal_env()
    identity_kwargs = {"identity": identity} if identity else {}
    api_key = os.getenv("TEMPORAL_API_KEY")
    if api_key:
        address = os.getenv("TEMPORAL_ADDRESS")
        namespace = os.getenv("TEMPORAL_NAMESPACE")
        if not address or not namespace:
            raise RuntimeError(
                "TEMPORAL_ADDRESS and TEMPORAL_NAMESPACE are required for Cloud"
            )
        return await Client.connect(
            address,
            namespace=namespace,
            api_key=api_key,
            tls=True,
            **identity_kwargs,
        )

    return await Client.connect(
        os.getenv("TEMPORAL_LOCAL_ADDRESS", "localhost:7233"),
        namespace=os.getenv("TEMPORAL_LOCAL_NAMESPACE", "default"),
        **identity_kwargs,
    )
