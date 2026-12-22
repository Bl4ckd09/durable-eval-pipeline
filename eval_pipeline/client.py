"""Connect to a local Temporal server."""

from __future__ import annotations

import os
from urllib.parse import urlsplit

from temporalio.client import Client


async def connect_client(identity: str | None = None) -> Client:
    identity_kwargs = {"identity": identity} if identity else {}
    address = os.getenv("TEMPORAL_LOCAL_ADDRESS", "127.0.0.1:7233")
    if urlsplit("//" + address).hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("Temporal address must use a loopback host")
    return await Client.connect(
        address,
        namespace=os.getenv("TEMPORAL_LOCAL_NAMESPACE", "default"),
        **identity_kwargs,
    )
