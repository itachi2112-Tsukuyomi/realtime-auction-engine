"""HTTP + WebSocket API for the real-time auction engine.

    uvicorn app.main:app --workers 4
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from . import bidding
from .config import settings
from .db import apply_schema, create_pool
from .realtime import Hub

log = logging.getLogger("auction")


async def _closer(app: FastAPI) -> None:
    """Close auctions as they reach their end time and announce the winner."""
    while True:
        try:
            for result in await bidding.close_expired(app.state.pool):
                await app.state.hub.publish(result.auction_id, closed_event(result))
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("auction closer failed")
        await asyncio.sleep(settings.closer_interval_s)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await create_pool()
    await apply_schema(app.state.pool)
    app.state.redis = aioredis.from_url(settings.redis_url)
    app.state.hub = Hub(app.state.redis)
    await app.state.hub.start()
    closer = asyncio.create_task(_closer(app))
    try:
        yield
    finally:
        closer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await closer
        await app.state.hub.stop()
        await app.state.redis.aclose()
        await app.state.pool.close()


app = FastAPI(title="Real-Time Auction Engine", version="0.1.0", lifespan=lifespan)


# ---- models ----------------------------------------------------------------

class BidderIn(BaseModel):
    name: str = Field(min_length=1, max_length=100)


class BulkBiddersIn(BaseModel):
    count: int = Field(gt=0, le=100_000)
    prefix: str = "bidder"


class AuctionIn(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    starting_price: Decimal = Field(ge=0, decimal_places=2)
    min_increment: Decimal = Field(default=Decimal("1.00"), gt=0, decimal_places=2)
    duration_seconds: float = Field(gt=0, le=30 * 24 * 3600)


class BidIn(BaseModel):
    bidder_id: int
    amount: Decimal = Field(gt=0, decimal_places=2)


# ---- helpers ---------------------------------------------------------------

def bid_event(b: bidding.AcceptedBid) -> dict:
    return {
        "type": "bid",
        "auction_id": b.auction_id,
        "bid_id": b.bid_id,
        "bidder_id": b.bidder_id,
        "amount": str(b.amount),
        "version": b.version,
        "accepted_at": b.created_at,
        "published_at": time.time(),
    }


def closed_event(c: bidding.ClosedAuction) -> dict:
    return {
        "type": "closed",
        "auction_id": c.auction_id,
        "winner_bid_id": c.winner_bid_id,
        "winner_bidder_id": c.winner_bidder_id,
        "final_price": str(c.final_price),
        "version": c.version,
        "published_at": time.time(),
    }


_AUCTION_COLUMNS = """
    a.id, a.title, a.starting_price, a.min_increment, a.current_price, a.leading_bidder_id,
    a.version, a.status, a.ends_at, a.closed_at, a.winner_bid_id,
    (SELECT bidder_id FROM bids WHERE id = a.winner_bid_id) AS winner_bidder_id,
    (SELECT count(*) FROM bids WHERE auction_id = a.id) AS bid_count
"""


def auction_json(row) -> dict:
    d = dict(row)
    for k in ("starting_price", "min_increment", "current_price"):
        d[k] = str(d[k])
    d["minimum_next_bid"] = str(bidding.minimum_next_bid(row)) if row["status"] == "open" else None
    return d


async def fetch_auction(auction_id: int) -> dict:
    row = await app.state.pool.fetchrow(f"SELECT {_AUCTION_COLUMNS} FROM auctions a WHERE a.id = $1", auction_id)
    if row is None:
        raise HTTPException(404, f"auction {auction_id} not found")
    return auction_json(row)


# ---- routes ----------------------------------------------------------------

@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/healthz")
async def healthz():
    await app.state.pool.fetchval("SELECT 1")
    await app.state.redis.ping()
    return {"ok": True}


@app.get("/stats")
async def stats():
    hub: Hub = app.state.hub
    return {"local_watchers": hub.local_watchers(), "delivered": hub.delivered, "dropped": hub.dropped}


@app.post("/bidders", status_code=201)
async def create_bidder(body: BidderIn):
    bidder_id = await app.state.pool.fetchval("INSERT INTO bidders (name) VALUES ($1) RETURNING id", body.name)
    return {"id": bidder_id, "name": body.name}


@app.post("/bidders/bulk", status_code=201)
async def create_bidders(body: BulkBiddersIn):
    """Register many bidders at once (used by the load simulations)."""
    ids = await app.state.pool.fetch(
        "INSERT INTO bidders (name) SELECT $1 || '-' || g FROM generate_series(1, $2) g RETURNING id",
        body.prefix, body.count,
    )
    return {"ids": [r["id"] for r in ids]}


@app.post("/auctions", status_code=201)
async def create_auction(body: AuctionIn):
    ends_at = datetime.now(timezone.utc) + timedelta(seconds=body.duration_seconds)
    auction_id = await app.state.pool.fetchval(
        "INSERT INTO auctions (title, starting_price, min_increment, current_price, ends_at) "
        "VALUES ($1, $2, $3, $2, $4) RETURNING id",
        body.title, body.starting_price, body.min_increment, ends_at,
    )
    return await fetch_auction(auction_id)


@app.get("/auctions")
async def list_auctions(status: str | None = Query(None, pattern="^(open|closed)$"), limit: int = Query(100, le=1000)):
    rows = await app.state.pool.fetch(
        f"SELECT {_AUCTION_COLUMNS} FROM auctions a WHERE ($1::text IS NULL OR a.status = $1) "
        "ORDER BY a.id DESC LIMIT $2",
        status, limit,
    )
    return [auction_json(r) for r in rows]


@app.get("/auctions/{auction_id}")
async def get_auction(auction_id: int):
    return await fetch_auction(auction_id)


@app.get("/auctions/{auction_id}/bids")
async def list_bids(auction_id: int, limit: int = Query(50, le=1000)):
    rows = await app.state.pool.fetch(
        "SELECT id, bidder_id, amount, auction_version, is_winning, created_at FROM bids "
        "WHERE auction_id = $1 ORDER BY auction_version DESC LIMIT $2",
        auction_id, limit,
    )
    return [{**dict(r), "amount": str(r["amount"])} for r in rows]


@app.post("/auctions/{auction_id}/bids", status_code=201)
async def place_bid(auction_id: int, body: BidIn):
    try:
        accepted = await bidding.place_bid(app.state.pool, auction_id, body.bidder_id, body.amount)
    except bidding.BidRejected as e:
        status = {"not_found": 404, "unknown_bidder": 422, "invalid_amount": 422}.get(e.reason, 409)
        return JSONResponse(status_code=status, content={
            "accepted": False, "reason": e.reason, "detail": e.detail,
            "current_price": None if e.current_price is None else str(e.current_price),
        })
    except bidding.BidConflict as e:
        return JSONResponse(status_code=503, headers={"Retry-After": "0"},
                            content={"accepted": False, "reason": "contention", "detail": str(e)})
    await app.state.hub.publish(auction_id, bid_event(accepted))
    return {
        "accepted": True,
        "bid_id": accepted.bid_id,
        "amount": str(accepted.amount),
        "version": accepted.version,
        "retries": accepted.retries,
    }


@app.post("/auctions/{auction_id}/close")
async def close_now(auction_id: int):
    async with app.state.pool.acquire() as conn:
        result = await bidding.close_auction(conn, auction_id)
    if result is None:
        raise HTTPException(404, f"auction {auction_id} not found")
    if not result.already_closed:
        await app.state.hub.publish(auction_id, closed_event(result))
    return {
        "auction_id": result.auction_id,
        "winner_bid_id": result.winner_bid_id,
        "winner_bidder_id": result.winner_bidder_id,
        "final_price": str(result.final_price),
        "already_closed": result.already_closed,
    }


@app.websocket("/ws/auctions/{auction_id}")
async def watch_auction(ws: WebSocket, auction_id: int):
    """Stream an auction: a snapshot on connect, then every accepted bid and
    the close event as they happen."""
    await ws.accept()
    hub: Hub = app.state.hub
    # Subscribe before reading the snapshot so no update can fall in between;
    # clients use `version` to discard updates older than the snapshot.
    watcher = hub.add(ws, auction_id)
    try:
        try:
            snapshot = await fetch_auction(auction_id)
        except HTTPException:
            await ws.close(code=4404)
            return
        await watcher.queue.put(json.dumps({"type": "snapshot", **snapshot}, default=str))
        while True:
            msg = await ws.receive_text()  # keep-alive / client pings
            if msg == "ping":
                await watcher.queue.put('{"type":"pong"}')
    except WebSocketDisconnect:
        pass
    finally:
        hub.remove(watcher)
