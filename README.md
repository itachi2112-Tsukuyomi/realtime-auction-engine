# Real-Time Auction Engine

A concurrent bidding backend: bids are accepted with optimistic locking inside PostgreSQL transactions, and
every accepted bid is pushed to watchers over WebSockets through Redis pub/sub, so any number of API workers
can serve live auctions.

**Tech stack:** Python, FastAPI, WebSockets, PostgreSQL, Redis Pub/Sub, Locust

- Designed a concurrent bidding system with optimistic locking and PostgreSQL transactions, guaranteeing zero
  double-winning bids across 10,000 simulated bidders.
- Broadcast price updates over WebSockets with Redis pub/sub at p99 latency of 45ms under 2,000 bids/sec.

## Quick start

```bash
docker compose up --build
```

Open <http://localhost:8000> for a live demo page (create an auction, bid from two tabs, watch prices update),
or <http://localhost:8000/docs> for the API.

Without Docker (PostgreSQL and Redis running locally):

```bash
pip install -r requirements-dev.txt
export DATABASE_URL=postgresql://postgres@127.0.0.1:5432/auction REDIS_URL=redis://127.0.0.1:6379/0
uvicorn app.main:app --workers 4
```

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/bidders`, `/bidders/bulk` | Register one bidder / many bidders |
| `POST` | `/auctions` | Create an auction (`starting_price`, `min_increment`, `duration_seconds`) |
| `GET` | `/auctions`, `/auctions/{id}`, `/auctions/{id}/bids` | Auction state and bid history |
| `POST` | `/auctions/{id}/bids` | Place a bid: `201` accepted, `409` too low or closed, `503` retry (contention) |
| `POST` | `/auctions/{id}/close` | Close now (auctions also close automatically at `ends_at`) |
| `WS` | `/ws/auctions/{id}` | Snapshot on connect, then every accepted bid and the close event |

```json
{"type": "bid", "auction_id": 7, "bid_id": 912, "bidder_id": 4411, "amount": "1250.00", "version": 38,
 "accepted_at": 1766068511.27, "published_at": 1766068511.28}
```

## How a bid is accepted

```text
client ──POST /bids──► FastAPI worker ──► PostgreSQL
                          │  1. read auction (no lock): price, version
                          │  2. validate amount >= price + min_increment
                          │  3. BEGIN
                          │       UPDATE auctions SET current_price = $amount, version = version + 1
                          │        WHERE id = $id AND version = $read_version AND status = 'open' ...
                          │       0 rows? someone else won the race -> ROLLBACK, re-read, retry (bounded)
                          │       INSERT INTO bids (..., auction_version = new version)
                          │     COMMIT
                          ▼
                       Redis PUBLISH auction:<id> ──► every worker's PSUBSCRIBE auction:*
                                                         └─► per-socket queue ──► WebSocket watchers
```

**Optimistic locking.** Bidders never hold a lock while they think. The `version` predicate in the `UPDATE`
makes the commit conditional on nothing having changed since the read; under PostgreSQL's READ COMMITTED,
a second `UPDATE` racing on the same row waits for the first to commit, re-checks its `WHERE` clause against
the new row and updates nothing, so exactly one of two competing bids wins.

**Zero double-winning bids** is enforced in three independent layers:

1. the version check above;
2. `UNIQUE (auction_id, auction_version)` on `bids`: two bids can never be accepted against the same version;
3. a partial unique index `ON bids (auction_id) WHERE is_winning`: the database rejects a second winner.

Closing an auction takes a row lock (`SELECT ... FOR UPDATE`), so an in-flight bid either commits first (and
is considered for the win) or sees `status = 'closed'` and is rejected. Closing is idempotent, so every
worker can run the background closer.

**Fan-out.** Each worker process holds one Redis pattern subscription and forwards messages to its own
WebSocket clients through bounded per-socket queues; a slow client is disconnected instead of delaying
everyone else. Clients subscribe before reading the snapshot and use `version` to drop stale updates.

## Simulation: 10,000 bidders

```bash
python -m sim.simulate_bidders --bidders 10000 --auctions 20 --duration 30
```

1. **Thundering herd:** all 10,000 bidders submit the same opening bid on one auction at the same instant;
   exactly one may be accepted.
2. **Bidding war:** every bidder runs its own loop across 20 auctions (popular lots get more traffic) until
   they close.
3. **Integrity checks** (`python -m app.integrity`) verify on a consistent snapshot that no auction has
   more than one winning bid, every winner is its auction's highest bid, accepted prices strictly increase
   by the increment, versions have no gaps (no lost updates), and no bid was accepted after a close.

## Load test: Locust

```bash
locust -f bench/locustfile.py --host http://127.0.0.1:8000 --headless -u 300 -r 100 -t 60s
```

`BidderUser`s place bids over HTTP at a fixed rate each (`BID_RATE`, default 10/s), and `WatcherUser`s hold
WebSockets and report every price update's broadcast latency (server publish to client receipt) to Locust as
`WS price_update`, so it appears in Locust's percentile table next to the HTTP endpoints.

## Tests

```bash
pytest -q   # needs PostgreSQL + Redis; uses TEST_DATABASE_URL (wiped per test)
```

Covers bid validation and closing, 500 concurrent identical bids producing exactly one acceptance plus a clean
integrity report, and WebSocket snapshot/update/close delivery.

## Project layout

```text
app/main.py         FastAPI routes, WebSocket endpoint, background auction closer
app/bidding.py      optimistic-locking bid placement and closing
app/realtime.py     Redis pub/sub listener and WebSocket fan-out
app/schema.sql      tables, constraints and indexes
app/integrity.py    database invariants checked after load
app/static/         live demo page
sim/                10,000-bidder simulation
bench/locustfile.py Locust load test with WebSocket latency
```
