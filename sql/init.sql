CREATE TABLE IF NOT EXISTS market_ticks (
    event_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    price NUMERIC(20, 8) NOT NULL CHECK (price > 0),
    volume BIGINT NOT NULL CHECK (volume >= 0),
    source TEXT NOT NULL,
    sentiment_score DOUBLE PRECISION CHECK (sentiment_score IS NULL OR sentiment_score BETWEEN -1 AND 1),
    sentiment_label TEXT,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_market_ticks_symbol_event_ts
    ON market_ticks (symbol, event_ts DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_event_ts
    ON market_ticks (event_ts DESC);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    dead_letter_id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    error_reason TEXT NOT NULL,
    raw_payload JSONB,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_dead_letter_events_processed_at
    ON dead_letter_events (processed_at DESC);

-- Descriptive per-tick metrics; volatility is a rolling 20-observation sample
-- standard deviation of log returns and is deliberately NOT annualized.
CREATE OR REPLACE VIEW market_tick_analytics AS
WITH ordered AS (
    SELECT t.*,
           LAG(price) OVER (PARTITION BY symbol ORDER BY event_ts, event_id) AS previous_price
    FROM market_ticks AS t
), returns AS (
    SELECT o.*,
           CASE WHEN previous_price IS NULL OR previous_price = 0 THEN NULL
                ELSE (price / previous_price - 1) * 100 END AS return_pct,
           CASE WHEN previous_price IS NULL OR previous_price <= 0 THEN NULL
                ELSE LN(price / previous_price) END AS log_return
    FROM ordered AS o
)
SELECT r.event_id, r.symbol, r.event_ts, r.price, r.volume, r.source,
       r.sentiment_score, r.sentiment_label, r.previous_price, r.return_pct,
       STDDEV_SAMP(r.log_return) OVER (
           PARTITION BY r.symbol ORDER BY r.event_ts, r.event_id
           ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
       ) AS volatility_20,
       SUM(r.volume) OVER (
           PARTITION BY r.symbol, (r.event_ts AT TIME ZONE 'UTC')::date
           ORDER BY r.event_ts, r.event_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS session_volume
FROM returns AS r;
