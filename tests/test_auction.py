"""Integration tests. They need PostgreSQL and Redis (docker compose up db redis)
and use TEST_DATABASE_URL, which is wiped before each test."""

import asyncio
import os
from decimal import Decimal

import asyncpg
import pytest

TEST_DB = os.getenv("TEST_DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/auction_test")
os.environ["DATABASE_URL"] = TEST_DB

from fastapi.testclient import TestClient  # noqa: E402

from app import bidding  # noqa: E402
from app.db import apply_schema  # noqa: E402
from app.integrity import run_checks  # noqa: E402
from app.main import app  # noqa: E402


@pytest.fixture
def client():
    async def reset():
        conn = await asyncpg.connect(TEST_DB)
        await conn.execute("DROP TABLE IF EXISTS bids, auctions, bidders CASCADE")
        await conn.close()
    asyncio.run(reset())
    with TestClient(app) as c:
        yield c


def make_auction(client, start="100.00", inc="5.00", duration=60):
    return client.post("/auctions", json={"title": "Lot", "starting_price": start, "min_increment": inc,
                                          "duration_seconds": duration}).json()["id"]


def test_bid_rules(client):
    aid = make_auction(client)
    b = client.post("/bidders", json={"name": "a"}).json()["id"]
    assert client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "99"}).status_code == 409
    assert client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "100"}).status_code == 201
    r = client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "104"})
    assert r.status_code == 409 and r.json()["reason"] == "too_low"
    assert client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "105"}).status_code == 201
    closed = client.post(f"/auctions/{aid}/close").json()
    assert closed["final_price"] == "105.00" and closed["winner_bidder_id"] == b
    r = client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "500"})
    assert r.status_code == 409 and r.json()["reason"] == "closed"


def test_concurrent_identical_bids_have_one_winner():
    """500 bidders race with the same amount through the service layer:
    exactly one bid may be accepted."""

    async def scenario():
        conn = await asyncpg.connect(TEST_DB)
        await conn.execute("DROP TABLE IF EXISTS bids, auctions, bidders CASCADE")
        await conn.close()
        pool = await asyncpg.create_pool(TEST_DB, min_size=10, max_size=50)
        await apply_schema(pool)
        bidders = [r["id"] for r in await pool.fetch(
            "INSERT INTO bidders (name) SELECT 'b' || g FROM generate_series(1, 500) g RETURNING id")]
        aid = await pool.fetchval("INSERT INTO auctions (title, starting_price, current_price, ends_at) "
                                  "VALUES ('race', 10, 10, now() + interval '1 hour') RETURNING id")

        async def bid(b):
            try:
                await bidding.place_bid(pool, aid, b, Decimal("10.00"))
                return True
            except bidding.BidRejected:
                return False

        results = await asyncio.gather(*(bid(b) for b in bidders))
        async with pool.acquire() as c:
            await bidding.close_auction(c, aid)
            checks = await run_checks(c)
        await pool.close()
        return results, checks

    results, checks = asyncio.run(scenario())
    assert sum(results) == 1
    assert not any(checks.values()), checks


def test_websocket_receives_price_updates(client):
    aid = make_auction(client)
    b = client.post("/bidders", json={"name": "a"}).json()["id"]
    with client.websocket_connect(f"/ws/auctions/{aid}") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot" and snap["version"] == 0
        client.post(f"/auctions/{aid}/bids", json={"bidder_id": b, "amount": "120"})
        ev = ws.receive_json()
        assert ev["type"] == "bid" and ev["amount"] == "120.00" and ev["version"] == 1
        client.post(f"/auctions/{aid}/close")
        ev = ws.receive_json()
        assert ev["type"] == "closed" and ev["winner_bidder_id"] == b
