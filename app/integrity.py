"""Database invariants that must hold no matter how bids interleave.

Run after a load test (``python -m app.integrity``) or from the test-suite.
Every check returns the number of violating rows; all must be zero.
"""

from __future__ import annotations

import asyncio
import os
import sys

import asyncpg

CHECKS: dict[str, str] = {
    # The headline guarantee: no auction ever has two winning bids.
    "auctions_with_multiple_winning_bids": """
        SELECT count(*) FROM (
            SELECT auction_id FROM bids WHERE is_winning GROUP BY auction_id HAVING count(*) > 1
        ) t""",
    # A closed auction with bids must name exactly its highest bid as winner.
    "closed_auctions_with_wrong_or_missing_winner": """
        SELECT count(*) FROM auctions a
         WHERE a.status = 'closed'
           AND EXISTS (SELECT 1 FROM bids b WHERE b.auction_id = a.id)
           AND a.winner_bid_id IS DISTINCT FROM (
               SELECT b.id FROM bids b WHERE b.auction_id = a.id
                ORDER BY b.amount DESC, b.auction_version DESC LIMIT 1)""",
    "winning_flags_not_matching_auction_winner": """
        SELECT count(*) FROM bids b JOIN auctions a ON a.id = b.auction_id
         WHERE b.is_winning <> (a.winner_bid_id IS NOT DISTINCT FROM b.id)""",
    "open_auctions_with_a_winner": """
        SELECT count(*) FROM auctions WHERE status = 'open' AND winner_bid_id IS NOT NULL""",
    # Every accepted bid beats the previous one by at least the increment
    # (a lost update would show up here as a non-increasing price).
    "bids_not_above_previous_by_increment": """
        SELECT count(*) FROM (
            SELECT b.amount, a.min_increment, a.starting_price,
                   lag(b.amount) OVER (PARTITION BY b.auction_id ORDER BY b.auction_version) AS prev
              FROM bids b JOIN auctions a ON a.id = b.auction_id
        ) t
         WHERE (prev IS NULL AND amount < starting_price)
            OR (prev IS NOT NULL AND amount < prev + min_increment)""",
    "duplicate_accepted_amounts_in_an_auction": """
        SELECT count(*) FROM (
            SELECT 1 FROM bids GROUP BY auction_id, amount HAVING count(*) > 1
        ) t""",
    # Versions of accepted bids are exactly 1..n: no bid overwrote another.
    "auctions_with_version_gaps": """
        SELECT count(*) FROM (
            SELECT auction_id FROM bids GROUP BY auction_id
            HAVING min(auction_version) <> 1 OR max(auction_version) <> count(*)
        ) t""",
    "auctions_whose_price_differs_from_latest_bid": """
        SELECT count(*) FROM auctions a
          JOIN LATERAL (SELECT amount FROM bids b WHERE b.auction_id = a.id
                         ORDER BY auction_version DESC LIMIT 1) last ON true
         WHERE a.current_price <> last.amount""",
    "bids_accepted_after_close": """
        SELECT count(*) FROM bids b JOIN auctions a ON a.id = b.auction_id
         WHERE a.closed_at IS NOT NULL AND b.created_at > a.closed_at""",
}


async def run_checks(conn: asyncpg.Connection) -> dict[str, int]:
    """Run every check against one consistent snapshot of the database."""
    results = {}
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        for name, sql in CHECKS.items():
            results[name] = await conn.fetchval(sql)
    return results


async def _main() -> int:
    conn = await asyncpg.connect(os.getenv("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/auction"))
    try:
        results = await run_checks(conn)
    finally:
        await conn.close()
    width = max(map(len, results))
    for name, n in results.items():
        print(f"{name:<{width}}  {n}")
    return 1 if any(results.values()) else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(_main()))
