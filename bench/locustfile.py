"""Locust load test: HTTP bidders + WebSocket watchers.

Bidders place bids over HTTP. Watchers hold a WebSocket per auction and report
the broadcast latency of every price update (time from the server publishing
the accepted bid to Redis until the watcher receives it) to Locust as a
request named "WS price_update", so it shows up in Locust's percentiles.

    locust -f bench/locustfile.py --host http://127.0.0.1:8000 \
        --headless -u 250 -r 50 -t 60s BidderUser WatcherUser

Tune the bid rate with BID_RATE (bids/sec per bidder user, default 10):
250 users x 8 bids/sec = 2,000 bids/sec offered load.
"""

import json
import os
import random
import threading
import time

import requests
import websocket
from locust import FastHttpUser, User, between, constant_throughput, events, task

AUCTIONS = int(os.getenv("AUCTIONS", "50"))
BID_RATE = float(os.getenv("BID_RATE", "10"))
WATCHERS_PER_AUCTION = int(os.getenv("WATCHERS_PER_AUCTION", "4"))

_auction_ids: list[int] = []
_prices: dict[int, float] = {}
_lock = threading.Lock()


@events.test_start.add_listener
def create_auctions(environment, **_):
    """Create the auctions once per test run."""
    host = environment.host
    for i in range(AUCTIONS):
        a = requests.post(f"{host}/auctions", json={
            "title": f"Load test lot {i}", "starting_price": "100.00",
            "min_increment": "1.00", "duration_seconds": 3600}).json()
        _auction_ids.append(a["id"])
        _prices[a["id"]] = float(a["minimum_next_bid"])


class BidderUser(FastHttpUser):
    weight = 5
    wait_time = constant_throughput(BID_RATE)

    def on_start(self):
        self.bidder_id = self.client.post("/bidders", json={"name": "locust"}).json()["id"]

    @task
    def bid(self):
        aid = random.choice(_auction_ids)
        amount = _prices[aid] + random.randint(0, 3)
        with self.client.post(f"/auctions/{aid}/bids", json={"bidder_id": self.bidder_id, "amount": f"{amount:.2f}"},
                              name="/auctions/[id]/bids", catch_response=True) as r:
            body = r.json()
            if r.status_code == 201:
                with _lock:
                    _prices[aid] = max(_prices[aid], float(body["amount"]) + 1)
                r.success()
            elif r.status_code == 409 and body.get("reason") == "too_low":
                with _lock:
                    _prices[aid] = max(_prices[aid], float(body["current_price"]) + 1)
                r.success()  # being outbid is a normal outcome, not an error
            else:
                r.failure(f"{r.status_code} {body}")


class WatcherUser(User):
    """Holds one WebSocket and measures publish -> receive latency."""

    weight = 1
    wait_time = between(1, 1)

    def on_start(self):
        while not _auction_ids:
            time.sleep(0.1)
        aid = random.choice(_auction_ids)
        url = self.host.replace("http", "ws", 1) + f"/ws/auctions/{aid}"
        self.ws = websocket.create_connection(url)
        self.running = True
        threading.Thread(target=self._receive, daemon=True).start()

    def _receive(self):
        while self.running:
            try:
                msg = json.loads(self.ws.recv())
            except Exception:  # noqa: BLE001
                return
            if msg.get("type") == "bid":
                latency_ms = (time.time() - msg["published_at"]) * 1000
                events.request.fire(request_type="WS", name="price_update", response_time=latency_ms,
                                    response_length=0, exception=None, context={})

    def on_stop(self):
        self.running = False
        self.ws.close()

    @task
    def idle(self):
        pass
