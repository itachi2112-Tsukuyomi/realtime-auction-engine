"""Simulate thousands of concurrent bidders and verify that no auction is won twice.

Phase 1, thundering herd: every bidder submits the *same* opening bid on one
auction at the same instant. Exactly one may be accepted.

Phase 2, bidding war: every bidder runs its own loop against a set of auctions
that end at the same moment (popular lots get more traffic), raising the
current price by 1-3 increments with think time between bids, until the
auctions close.

Afterwards the auctions are closed by the server's background closer and the
database invariants in app/integrity.py are checked.

    python -m sim.simulate_bidders --bidders 10000 --auctions 20 --duration 30
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import os
import random
import time
from decimal import Decimal

import aiohttp
import asyncpg

from app.integrity import run_checks


class Stats:
    def __init__(self):
        self.outcomes = collections.Counter()
        self.retries = 0
        self.latencies: list[float] = []

    def record(self, status: int, body: dict, elapsed: float):
        self.latencies.append(elapsed)
        if status == 201:
            self.outcomes["accepted"] += 1
            self.retries += body.get("retries", 0)
        else:
            self.outcomes[body.get("reason", f"http_{status}")] += 1


async def post(session: aiohttp.ClientSession, url: str, payload: dict) -> tuple[int, dict]:
    async with session.post(url, json=payload) as r:
        return r.status, await r.json()


async def thundering_herd(session, base: str, bidders: list[int], stats: Stats) -> dict:
    status, auction = await post(session, f"{base}/auctions", {
        "title": "Thundering herd", "starting_price": "500.00", "min_increment": "10.00", "duration_seconds": 3600})
    aid = auction["id"]
    gate = asyncio.Event()

    async def one(bidder_id: int):
        await gate.wait()
        t0 = time.perf_counter()
        status, body = await post(session, f"{base}/auctions/{aid}/bids",
                                  {"bidder_id": bidder_id, "amount": "500.00"})
        stats.record(status, body, time.perf_counter() - t0)
        return status

    tasks = [asyncio.create_task(one(b)) for b in bidders]
    await asyncio.sleep(0.2)
    gate.set()
    statuses = await asyncio.gather(*tasks)
    _, closed = await post(session, f"{base}/auctions/{aid}/close", {})
    return {"auction_id": aid, "accepted": statuses.count(201), "submitted": len(statuses),
            "winner_bidder_id": closed["winner_bidder_id"]}


async def bidding_war(session, base: str, bidders: list[int], n_auctions: int, duration: float,
                      stats: Stats) -> list[int]:
    auctions = []
    for i in range(n_auctions):
        _, a = await post(session, f"{base}/auctions", {
            "title": f"Lot {i + 1}", "starting_price": f"{random.randint(10, 100) * 10}.00",
            "min_increment": "5.00", "duration_seconds": duration})
        auctions.append(a)
    ids = [a["id"] for a in auctions]
    # Zipf-like popularity: the first lots attract most of the bidders.
    weights = [1 / (rank + 1) for rank in range(n_auctions)]
    known = {a["id"]: Decimal(a["minimum_next_bid"]) for a in auctions}
    increment = Decimal("5.00")
    deadline = time.monotonic() + duration

    async def bidder(bidder_id: int):
        await asyncio.sleep(random.uniform(0, 1.0))  # stagger the start
        while time.monotonic() < deadline:
            aid = random.choices(ids, weights)[0]
            amount = known[aid] + increment * random.randint(0, 2)
            t0 = time.perf_counter()
            try:
                status, body = await post(session, f"{base}/auctions/{aid}/bids",
                                          {"bidder_id": bidder_id, "amount": str(amount)})
            except aiohttp.ClientError:
                stats.outcomes["client_error"] += 1
                continue
            stats.record(status, body, time.perf_counter() - t0)
            if status == 201:
                known[aid] = max(known[aid], Decimal(body["amount"]) + increment)
            elif body.get("reason") == "too_low" and body.get("current_price"):
                known[aid] = max(known[aid], Decimal(body["current_price"]) + increment)
            elif body.get("reason") == "closed":
                return
            await asyncio.sleep(random.expovariate(1 / 2.0))  # think time, mean 2 s

    await asyncio.gather(*(bidder(b) for b in bidders))
    return ids


async def wait_closed(session, base: str, ids: list[int], timeout: float = 30) -> list[dict]:
    end = time.monotonic() + timeout
    while True:
        states = []
        for aid in ids:
            async with session.get(f"{base}/auctions/{aid}") as r:
                states.append(await r.json())
        if all(s["status"] == "closed" for s in states) or time.monotonic() > end:
            return states
        await asyncio.sleep(0.5)


def pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--database-url", default=os.getenv("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/auction"))
    ap.add_argument("--bidders", type=int, default=10_000)
    ap.add_argument("--auctions", type=int, default=20)
    ap.add_argument("--duration", type=float, default=30, help="seconds the bidding war lasts")
    ap.add_argument("--connections", type=int, default=400, help="max concurrent HTTP connections")
    args = ap.parse_args()

    connector = aiohttp.TCPConnector(limit=args.connections)
    timeout = aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        _, reg = await post(session, f"{args.base_url}/bidders/bulk", {"count": args.bidders, "prefix": "sim"})
        bidders = reg["ids"]
        print(f"registered {len(bidders)} bidders")

        herd_stats = Stats()
        t0 = time.perf_counter()
        herd = await thundering_herd(session, args.base_url, bidders, herd_stats)
        print(f"\nphase 1 - thundering herd: {herd['submitted']} identical bids in "
              f"{time.perf_counter() - t0:.1f}s -> {herd['accepted']} accepted, winner bidder {herd['winner_bidder_id']}")
        print(f"  outcomes: {dict(herd_stats.outcomes)}")

        war_stats = Stats()
        t0 = time.perf_counter()
        ids = await bidding_war(session, args.base_url, bidders, args.auctions, args.duration, war_stats)
        elapsed = time.perf_counter() - t0
        states = await wait_closed(session, args.base_url, ids)
        total = sum(war_stats.outcomes.values())
        print(f"\nphase 2 - bidding war: {len(bidders)} bidders, {args.auctions} auctions, {elapsed:.1f}s")
        print(f"  bid requests: {total} ({total / elapsed:.0f}/s), outcomes: {dict(war_stats.outcomes)}")
        print(f"  optimistic-lock retries on accepted bids: {war_stats.retries}")
        print(f"  HTTP latency p50 {pct(war_stats.latencies, 50) * 1000:.1f} ms, "
              f"p99 {pct(war_stats.latencies, 99) * 1000:.1f} ms")
        closed = sum(s["status"] == "closed" for s in states)
        print(f"  auctions closed: {closed}/{len(states)}; bids per auction: "
              f"{sorted((s['bid_count'] for s in states), reverse=True)}")

    conn = await asyncpg.connect(args.database_url)
    try:
        checks = await run_checks(conn)
        winners = await conn.fetchval("SELECT count(*) FROM bids WHERE is_winning AND auction_id = ANY($1::bigint[])",
                                      ids + [herd["auction_id"]])
    finally:
        await conn.close()
    print("\nintegrity checks (whole database):")
    width = max(map(len, checks))
    for name, n in checks.items():
        print(f"  {name:<{width}}  {n}")
    print(f"  winning bids in this run: {winners} for {len(ids) + 1} auctions")
    ok = herd["accepted"] == 1 and not any(checks.values()) and closed == len(states)
    print("\nRESULT:", "PASS - zero double-winning bids" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
