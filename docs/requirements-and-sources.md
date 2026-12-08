# Requirements, source review, and acceptance criteria

## Functional requirements

1. Ingest timestamped stock observations from approved market-data sources into Kafka.
2. Preserve source identity and event-time semantics; support additional news/sentiment adapters without changing the canonical tick contract.
3. Validate required fields, normalize symbols/timestamps, and isolate invalid records for investigation rather than silently dropping them.
4. Process Kafka data with Spark Structured Streaming and persist accepted events to PostgreSQL with retry-safe writes.
5. Expose price movement, volume, rolling volatility, and supplied sentiment for reporting.
6. Provide dashboard users with freshness and source context, and operators with observable broker, processor, database, and data-quality health.
7. Document deployment, recovery, data ownership, dashboard usage, and operational handover.

## Non-functional requirements to agree before production

- Latency SLO: define event-to-dashboard freshness target and percentile (for example p95) with clients; no production SLO is asserted by this starter.
- Throughput and burst profile: obtain average and peak events/sec, message sizes, symbols, and retention requirements from the source contracts and load tests.
- Availability, recovery-time objective, recovery-point objective, and backup retention: agree with the business and operations teams.
- Data quality: define source-specific completeness, duplicate, timestamp-skew, and outlier tolerances. Preserve raw vendor payloads only where licensing, privacy, and retention policy permit.
- Security: classify data, establish access roles, secret rotation, audit, encryption, network boundaries, and regional requirements.
- Analytics: agree on market calendar, timezone, session boundary, split/dividend adjustments, volume definition, and whether volatility is annualized. The current view uses unadjusted tick prices and UTC date boundaries; its volatility is not annualized.

## Source review (decision is pending)

No provider has been chosen or authenticated. Select sources with MarketPulse procurement, legal, security, and data owners. Candidate categories and checks:

| Data | Candidate source type | Review before integration |
|---|---|---|
| Trades/quotes/bars | Licensed exchange feed or authorized consolidated market-data vendor | Exchange coverage, delayed vs real-time entitlement, redistribution/display rights, feed protocol, rate limits, corrections, sequence numbers, corporate actions, and outage support |
| News | Licensed financial-news API/feed | Publication/update timestamps, deduplication, symbol/entity mapping, content retention, attribution, redistribution rights, and usage limits |
| Sentiment | Approved licensed sentiment vendor or internally governed NLP source | Score methodology, coverage/bias, update frequency, lineage, explainability, retention, privacy, and licensing |

Before enabling an adapter, document owner, endpoint/protocol, credentials path (never credentials themselves), schema mapping, retry/backoff behavior, rate limits, freshness expectations, failure mode, licensing approval, and test fixtures. The included generator is synthetic and must not be used to make investment decisions.

## Canonical tick contract

- `event_id`: stable unique string, idempotency key.
- `symbol`: normalized uppercase ticker; document exchange/venue mapping if symbols are not globally unique.
- `event_ts`: source event time in UTC (ISO 8601); keep ingestion/processing times separately if latency measurement is required.
- `price`: positive decimal value; document currency and price adjustment policy.
- `volume`: non-negative integer in the source-defined unit.
- `source`: provider or adapter identifier.
- `sentiment_score`: optional value in [-1, 1]; `sentiment_label`: optional provider-defined label.

News and sentiment feeds should evolve into separate canonical event types/tables with their own source IDs and timestamps rather than being represented as fabricated tick data.

## Acceptance criteria

- A valid contract event can be produced to Kafka and appears once in PostgreSQL despite micro-batch retries.
- Invalid JSON/required fields are inspectable in the dead-letter table with the input payload and reason.
- PostgreSQL analytics returns ordered observations and documented KPIs for a symbol; edge cases (first tick, zero/negative price, missing volume, duplicate ID, timestamp skew) have tests or explicit handling.
- Restarting Spark with its checkpoint resumes without losing committed Kafka progress; recovery is tested with the selected durable checkpoint store.
- Load test meets agreed peak throughput and latency SLO with documented resource settings and no unbounded lag growth.
- Dashboard displays source and freshness, reconciles sample rows to PostgreSQL, and is permission-tested with intended users.
- Operations runbook, alert ownership, backup/restore test, access review, and handover sign-off are complete.

## Scope boundaries

Included: ingestion/streaming, validation, processing, PostgreSQL analytics store, dashboard enablement, monitoring design, optimization, documentation, and handover. Excluded: automated trading, investment advice, portfolio management, trading-platform development, mobile applications, replacing providers, and predictive ML beyond agreed real-time descriptive analytics.
