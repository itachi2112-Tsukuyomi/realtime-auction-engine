-- Auction engine schema. Applied idempotently at startup.

CREATE TABLE IF NOT EXISTS bidders (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS auctions (
    id                 BIGSERIAL PRIMARY KEY,
    title              TEXT          NOT NULL,
    starting_price     NUMERIC(14,2) NOT NULL CHECK (starting_price >= 0),
    min_increment      NUMERIC(14,2) NOT NULL DEFAULT 1 CHECK (min_increment > 0),
    current_price      NUMERIC(14,2) NOT NULL,
    leading_bidder_id  BIGINT        REFERENCES bidders(id),
    -- Optimistic-locking version: bumped by every accepted bid and by closing.
    version            INTEGER       NOT NULL DEFAULT 0,
    status             TEXT          NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    ends_at            TIMESTAMPTZ   NOT NULL,
    winner_bid_id      BIGINT,
    created_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    closed_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS auctions_open_ends_at ON auctions (ends_at) WHERE status = 'open';

-- Accepted bids only. Each accepted bid moves its auction to a new version.
CREATE TABLE IF NOT EXISTS bids (
    id               BIGSERIAL PRIMARY KEY,
    auction_id       BIGINT        NOT NULL REFERENCES auctions(id),
    bidder_id        BIGINT        NOT NULL REFERENCES bidders(id),
    amount           NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    auction_version  INTEGER       NOT NULL,
    is_winning       BOOLEAN       NOT NULL DEFAULT false,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT clock_timestamp(),
    -- Two bids can never both be accepted against the same auction version.
    CONSTRAINT bids_one_per_version UNIQUE (auction_id, auction_version)
);

CREATE INDEX IF NOT EXISTS bids_by_bidder ON bids (bidder_id);

-- At most one winning bid per auction, enforced by the database itself.
CREATE UNIQUE INDEX IF NOT EXISTS bids_one_winner_per_auction ON bids (auction_id) WHERE is_winning;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'auctions_winner_bid_fk') THEN
        ALTER TABLE auctions
            ADD CONSTRAINT auctions_winner_bid_fk FOREIGN KEY (winner_bid_id) REFERENCES bids(id);
    END IF;
END $$;
