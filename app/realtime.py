"""Price-update fan-out: Redis pub/sub -> WebSocket clients.

Every API worker process publishes accepted bids to the Redis channel
``auction:<id>`` and holds one pattern subscription to ``auction:*``. When a
message arrives, the worker forwards it to the WebSocket clients *it* serves
for that auction. This lets any number of workers (or machines) serve
WebSockets: a bid accepted by worker A reaches watchers connected to worker B.

Each WebSocket has a bounded outbound queue drained by its own task, so one
slow client cannot stall the broadcast to the others; a client whose queue
overflows is disconnected.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections import defaultdict

import redis.asyncio as aioredis
from fastapi import WebSocket

from .config import CHANNEL_PREFIX, settings

log = logging.getLogger("auction.realtime")


def channel(auction_id: int) -> str:
    return f"{CHANNEL_PREFIX}{auction_id}"


class Watcher:
    def __init__(self, ws: WebSocket, auction_id: int):
        self.ws = ws
        self.auction_id = auction_id
        self.queue: asyncio.Queue[str] = asyncio.Queue(maxsize=settings.ws_queue_size)
        self.task: asyncio.Task | None = None

    async def sender(self) -> None:
        while True:
            msg = await self.queue.get()
            await self.ws.send_text(msg)


class Hub:
    """Tracks local WebSocket watchers and relays Redis messages to them."""

    def __init__(self, redis: aioredis.Redis):
        self.redis = redis
        self.watchers: dict[int, set[Watcher]] = defaultdict(set)
        self._listener: asyncio.Task | None = None
        self.delivered = 0
        self.dropped = 0

    async def start(self) -> None:
        self._listener = asyncio.create_task(self._listen(), name="redis-listener")

    async def stop(self) -> None:
        if self._listener:
            self._listener.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._listener
        for watchers in list(self.watchers.values()):
            for w in list(watchers):
                if w.task:
                    w.task.cancel()

    async def publish(self, auction_id: int, event: dict) -> None:
        await self.redis.publish(channel(auction_id), json.dumps(event, default=str))

    def add(self, ws: WebSocket, auction_id: int) -> Watcher:
        w = Watcher(ws, auction_id)
        w.task = asyncio.create_task(w.sender())
        self.watchers[auction_id].add(w)
        return w

    def remove(self, w: Watcher) -> None:
        watchers = self.watchers.get(w.auction_id)
        if watchers is not None:
            watchers.discard(w)
            if not watchers:
                del self.watchers[w.auction_id]
        if w.task:
            w.task.cancel()

    def local_watchers(self) -> int:
        return sum(len(v) for v in self.watchers.values())

    def _relay(self, auction_id: int, data: str) -> None:
        for w in list(self.watchers.get(auction_id, ())):
            try:
                w.queue.put_nowait(data)
                self.delivered += 1
            except asyncio.QueueFull:
                self.dropped += 1
                log.warning("closing slow websocket on auction %s", auction_id)
                self.remove(w)
                asyncio.create_task(w.ws.close(code=1013))

    async def _listen(self) -> None:
        while True:
            pubsub = self.redis.pubsub()
            try:
                await pubsub.psubscribe(f"{CHANNEL_PREFIX}*")
                async for message in pubsub.listen():
                    if message["type"] != "pmessage":
                        continue
                    ch = message["channel"]
                    ch = ch.decode() if isinstance(ch, bytes) else ch
                    data = message["data"]
                    data = data.decode() if isinstance(data, bytes) else data
                    self._relay(int(ch[len(CHANNEL_PREFIX):]), data)
            except asyncio.CancelledError:
                await pubsub.aclose()
                raise
            except Exception:  # noqa: BLE001 - Redis restart etc.: resubscribe
                log.exception("redis subscription failed; resubscribing in 1s")
                with contextlib.suppress(Exception):
                    await pubsub.aclose()
                await asyncio.sleep(1)
