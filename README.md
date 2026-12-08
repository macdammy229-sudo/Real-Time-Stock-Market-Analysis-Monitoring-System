# MarketPulse Analytics — Real-Time Stock Market Analysis & Monitoring

A practical starter implementation for a near-real-time market-data pipeline. It provides a Kafka broker, PostgreSQL schema, a demo/JSONL producer, and a Spark Structured Streaming consumer with validation, idempotent writes, and a dead-letter table.

> **Status:** runnable MVP scaffold. The demo producer creates synthetic data; no exchange, news, or sentiment vendor is connected. Provider selection, entitlements, production Azure deployment, Power BI artifact, and operational service levels require confirmation with MarketPulse and its data vendors. This system is for analytics and monitoring only—not automated trading or investment advice.

## Architecture

```text
licensed feed / adapter (or demo producer)
                 │ JSON events
                 ▼
        Kafka: market.ticks
                 │ Spark Structured Streaming
          validate + normalize
             ┌───┴────┐
             ▼        ▼
 PostgreSQL ticks   PostgreSQL dead_letter_events
             │
             └── market_tick_analytics view → Power BI
```

The local Compose stack is intended for development. It starts single-node Kafka and PostgreSQL; it is not highly available or production-secure. Spark runs separately with `spark-submit`.

## Quick start (local development)

Requirements: Docker Compose, Python 3.10+, Java 11 or 17, and Apache Spark 3.5.x installed locally. For real data, obtain vendor credentials and confirm data redistribution/display rights first.

1. Copy `.env.example` to `.env` and set a strong local PostgreSQL password.
2. Start the services:

   ```bash
   docker compose up -d
   ```

3. Install producer dependencies and start the synthetic producer in another terminal:

   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
   pip install -r requirements.txt
   set -a; . ./.env; set +a  # PowerShell: load the variables from .env manually
   PYTHONPATH=src python -m marketpulse.producer
   ```

4. Submit the streaming processor in a second terminal. The Kafka and PostgreSQL connector packages are downloaded by Spark on first run:

   ```bash
   set -a; . ./.env; set +a
   spark-submit \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.5 \
     src/marketpulse/processor.py
   ```

   The default checkpoint is `./data/checkpoints/market-ticks`. Keep it between restarts; deleting it causes the consumer to restart from the configured Kafka offset. For a durable deployment, use shared durable storage such as an appropriately secured Azure storage account.

5. Check the latest rows and analytics view:

   ```bash
   docker compose exec postgres psql -U marketpulse -d marketpulse -c 'SELECT * FROM market_tick_analytics ORDER BY event_ts DESC LIMIT 20;'
   docker compose exec postgres psql -U marketpulse -d marketpulse -c 'SELECT count(*) FROM dead_letter_events;'
   ```

To stop local services: `docker compose down`. `docker compose down -v` also deletes the local database and Kafka data.

### Replay JSON Lines

The producer accepts a JSONL file containing one event per line. Set `INPUT_JSONL=/path/to/events.jsonl`; it will publish valid events to the same topic and report invalid lines to stderr. See `src/marketpulse/contract.py` for the event contract. The producer's demo generator is enabled when `INPUT_JSONL` is unset.

## Event contract

Each Kafka message is a UTF-8 JSON object:

```json
{
  "event_id": "unique-provider-or-uuid-id",
  "symbol": "MSFT",
  "event_ts": "2026-12-08T14:30:00.000Z",
  "price": 482.15,
  "volume": 1200,
  "source": "demo",
  "sentiment_score": 0.25,
  "sentiment_label": "positive"
}
```

Required fields: non-empty `event_id`, uppercase ticker `symbol`, UTC-compatible timestamp, positive numeric `price`, non-negative integer `volume`, and `source`. Sentiment fields are optional; scores, when supplied, must be between -1 and 1. The pipeline validates core fields and routes malformed/invalid records to `dead_letter_events`. Upserts keyed by `event_id` make tick persistence safe to retry.

## Data, KPIs, and dashboard

`sql/init.sql` creates `market_ticks`, `dead_letter_events`, indexes, and the `market_tick_analytics` view. The view includes previous price, tick-to-tick return, rolling 20-tick sample volatility of log returns, and cumulative session volume (UTC date boundary). These are descriptive indicators, not predictions. Sentiment is stored per tick when supplied; it is not inferred by this project.

Connect Power BI to PostgreSQL using the supported PostgreSQL connector and a least-privilege read-only account. Use Import with scheduled refresh for simpler deployments or DirectQuery where the gateway, capacity, and query performance are validated. Example query:

```sql
SELECT event_ts, symbol, price, volume, return_pct, volatility_20, session_volume,
       sentiment_score, sentiment_label
FROM market_tick_analytics
WHERE event_ts >= now() - interval '7 days';
```

Suggested report pages: market overview (latest prices and movers), symbol detail (price/volume/return time series), volatility watch, and sentiment coverage/trend. Show the data timestamp, source, and missing-data status prominently. No `.pbix` report is included yet.

## Data quality and monitoring

- Invalid JSON and failed required-field checks are persisted to `dead_letter_events`; inspect the table and establish alert thresholds before production.
- `market_ticks.event_id` is the idempotency key. A provider must supply stable event IDs or the source adapter must derive them deterministically.
- Monitor Kafka broker availability, topic partitions/consumer lag, Spark batch duration and checkpoint progress, PostgreSQL connections/storage/insert errors, event-to-row latency, and dead-letter rate.
- This scaffold does not install a metrics/alerting platform. Integrate Azure Monitor / Log Analytics and export application metrics before production.

## Security and production readiness

Do not commit `.env` or vendor secrets. Use Azure Key Vault/managed identities, TLS and authentication for Kafka and PostgreSQL, private networking, least privilege, encrypted backups, retention policies, and audited access in production. Review each provider's licensing, rate limits, timestamp semantics, symbol mapping, corporate-action treatment, market-hours coverage, and redistribution restrictions. Load test with representative peak rates; size partitions, Spark parallelism, database indexes/partitions, and retention from measured workloads—not assumptions.

See [requirements, source review, and acceptance criteria](docs/requirements-and-sources.md) and [operations and handover checklist](docs/operations.md).
