import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/auction")
    redis_url: str = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    db_pool_min: int = int(os.getenv("DB_POOL_MIN", "5"))
    db_pool_max: int = int(os.getenv("DB_POOL_MAX", "20"))
    # Optimistic-lock retries before a bid is answered with 409 Conflict.
    max_bid_retries: int = int(os.getenv("MAX_BID_RETRIES", "8"))
    # How often the background closer looks for auctions past their end time.
    closer_interval_s: float = float(os.getenv("CLOSER_INTERVAL_S", "0.5"))
    # Per-WebSocket outbound queue; a client this far behind is disconnected.
    ws_queue_size: int = int(os.getenv("WS_QUEUE_SIZE", "1000"))


settings = Settings()

CHANNEL_PREFIX = "auction:"
