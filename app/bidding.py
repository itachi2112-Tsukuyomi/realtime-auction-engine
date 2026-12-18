"""Bid placement and auction closing.

Concurrency control
-------------------
Bids use optimistic locking. A bidder reads the auction (no lock), validates
the amount against what it read, and then tries to commit with

    UPDATE auctions SET current_price = $amount, version = version + 1, ...
     WHERE id = $id AND version = $version_read AND status = 'open' AND ...

inside a transaction that also inserts the bid row. If another bid was
accepted in between, the version no longer matches, zero rows are updated and
the bidder re-reads and re-validates (retrying a bounded number of times). Under
READ COMMITTED, a second UPDATE racing on the same row waits for the first to
commit and then re-checks its WHERE clause against the new row, so exactly one
of two concurrent bids against the same version can succeed.

Three independent guards make a double win impossible:
  1. the version predicate above,
  2. UNIQUE (auction_id, auction_version) on bids, and
  3. a partial unique index allowing one is_winning bid per auction.

Closing takes a row lock (SELECT ... FOR UPDATE) so a bid either commits before
the close (and is considered for the win) or sees status = 'closed' and fails.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import Decimal

import asyncpg

from .config import settings


class BidRejected(Exception):
    """The bid is invalid (too low, auction closed, unknown auction...)."""

    def __init__(self, reason: str, detail: str, current_price: Decimal | None = None):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail
        self.current_price = current_price


class BidConflict(Exception):
    """Optimistic-lock retries exhausted under heavy contention."""


@dataclass
class AcceptedBid:
    bid_id: int
    auction_id: int
    bidder_id: int
    amount: Decimal
    version: int
    created_at: float  # unix seconds
    retries: int


_READ_AUCTION = """
SELECT id, status, starting_price, min_increment, current_price, version,
       ends_at <= now() AS expired
  FROM auctions WHERE id = $1
"""

# The version predicate is the optimistic lock. The amount check is repeated
# in SQL as a second line of defence against a stale read.
_CLAIM = """
UPDATE auctions
   SET current_price = $3, leading_bidder_id = $2, version = version + 1
 WHERE id = $1
   AND version = $4
   AND status = 'open'
   AND ends_at > now()
   AND $3 >= CASE WHEN version = 0 THEN starting_price ELSE current_price + min_increment END
RETURNING version
"""

_INSERT_BID = """
INSERT INTO bids (auction_id, bidder_id, amount, auction_version)
VALUES ($1, $2, $3, $4)
RETURNING id, extract(epoch FROM created_at)::float8 AS created_at
"""


def minimum_next_bid(row: asyncpg.Record) -> Decimal:
    if row["version"] == 0:
        return row["starting_price"]
    return row["current_price"] + row["min_increment"]


async def place_bid(pool: asyncpg.Pool, auction_id: int, bidder_id: int, amount: Decimal) -> AcceptedBid:
    amount = Decimal(amount).quantize(Decimal("0.01"))
    if amount <= 0:
        raise BidRejected("invalid_amount", "bid amount must be positive")
    async with pool.acquire() as conn:
        for attempt in range(settings.max_bid_retries):
            row = await conn.fetchrow(_READ_AUCTION, auction_id)
            if row is None:
                raise BidRejected("not_found", f"auction {auction_id} does not exist")
            if row["status"] != "open" or row["expired"]:
                raise BidRejected("closed", "auction is closed", row["current_price"])
            minimum = minimum_next_bid(row)
            if amount < minimum:
                raise BidRejected("too_low", f"bid must be at least {minimum}", row["current_price"])
            try:
                async with conn.transaction():
                    new_version = await conn.fetchval(_CLAIM, auction_id, bidder_id, amount, row["version"])
                    if new_version is None:
                        # Lost the race: someone else's bid moved the version
                        # (or the auction just closed). Re-read and re-validate.
                        continue
                    bid = await conn.fetchrow(_INSERT_BID, auction_id, bidder_id, amount, new_version)
            except asyncpg.ForeignKeyViolationError:
                raise BidRejected("unknown_bidder", f"bidder {bidder_id} does not exist") from None
            return AcceptedBid(
                bid_id=bid["id"],
                auction_id=auction_id,
                bidder_id=bidder_id,
                amount=amount,
                version=new_version,
                created_at=bid["created_at"],
                retries=attempt,
            )
    raise BidConflict(f"auction {auction_id} is too contended, retry")


@dataclass
class ClosedAuction:
    auction_id: int
    winner_bid_id: int | None
    winner_bidder_id: int | None
    final_price: Decimal
    version: int
    already_closed: bool


async def close_auction(conn: asyncpg.Connection, auction_id: int) -> ClosedAuction | None:
    """Close one auction and mark its highest bid as the winner (idempotent)."""
    async with conn.transaction():
        row = await conn.fetchrow(
            "SELECT id, status, current_price, version, winner_bid_id FROM auctions WHERE id = $1 FOR UPDATE",
            auction_id,
        )
        if row is None:
            return None
        if row["status"] == "closed":
            winner = None
            if row["winner_bid_id"] is not None:
                winner = await conn.fetchval("SELECT bidder_id FROM bids WHERE id = $1", row["winner_bid_id"])
            return ClosedAuction(auction_id, row["winner_bid_id"], winner, row["current_price"],
                                 row["version"], already_closed=True)
        top = await conn.fetchrow(
            "SELECT id, bidder_id, amount FROM bids WHERE auction_id = $1 "
            "ORDER BY auction_version DESC LIMIT 1",
            auction_id,
        )
        winner_bid_id = winner_bidder_id = None
        if top is not None:
            winner_bid_id, winner_bidder_id = top["id"], top["bidder_id"]
            await conn.execute("UPDATE bids SET is_winning = true WHERE id = $1", winner_bid_id)
        version = await conn.fetchval(
            "UPDATE auctions SET status = 'closed', closed_at = clock_timestamp(), winner_bid_id = $2, "
            "version = version + 1 WHERE id = $1 RETURNING version",
            auction_id, winner_bid_id,
        )
        return ClosedAuction(auction_id, winner_bid_id, winner_bidder_id, row["current_price"],
                             version, already_closed=False)


async def close_expired(pool: asyncpg.Pool, limit: int = 100) -> list[ClosedAuction]:
    """Close auctions whose end time has passed. Safe to run from every worker
    process at once: close_auction locks the row and is idempotent, so an
    auction closed by another worker is reported as already_closed and skipped."""
    closed = []
    async with pool.acquire() as conn:
        ids = await conn.fetch(
            "SELECT id FROM auctions WHERE status = 'open' AND ends_at <= now() ORDER BY ends_at LIMIT $1",
            limit,
        )
        for rec in ids:
            result = await close_auction(conn, rec["id"])
            if result and not result.already_closed:
                closed.append(result)
    return closed


def now_ms() -> float:
    return time.time() * 1000
