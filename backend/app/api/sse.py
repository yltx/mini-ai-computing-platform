"""Server-Sent Events (SSE) broadcaster pushing monotonic cluster revisions."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator


class SseBroadcaster:
    """Thread-safe to async bridge pushing revision updates to active SSE clients."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[int | None]] = set()
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def publish_revision(self, revision: int) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return

        def _fanout() -> None:
            for queue in list(self._subscribers):
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                queue.put_nowait(revision)

        loop.call_soon_threadsafe(_fanout)

    def close_all(self) -> None:
        for queue in list(self._subscribers):
            if not queue.full():
                queue.put_nowait(None)

    async def stream(self, initial_revision: int) -> AsyncIterator[str]:
        queue: asyncio.Queue[int | None] = asyncio.Queue(maxsize=16)
        self._subscribers.add(queue)
        try:
            init_payload = json.dumps({"type": "connected", "cluster_revision": initial_revision})
            yield f"event: cluster_updated\ndata: {init_payload}\n\n"

            while True:
                try:
                    rev = await asyncio.wait_for(queue.get(), timeout=15.0)
                except TimeoutError:
                    yield ": heartbeat\n\n"
                    continue

                if rev is None:
                    break
                payload = json.dumps({"type": "mutated", "cluster_revision": rev})
                yield f"event: cluster_updated\ndata: {payload}\n\n"
        finally:
            self._subscribers.discard(queue)
