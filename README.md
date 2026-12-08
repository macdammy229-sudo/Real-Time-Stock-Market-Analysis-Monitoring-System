# MarketPulse Analytics

## Real-Time Stock Market Analysis & Monitoring System

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](compose.yaml)
[![Apache Kafka](https://img.shields.io/badge/Streaming-Apache_Kafka-231F20?logo=apachekafka&logoColor=white)](#architecture)
[![Apache Spark](https://img.shields.io/badge/Processing-Apache_Spark-E25A1C?logo=apachespark&logoColor=white)](#architecture)
[![PostgreSQL](https://img.shields.io/badge/Storage-PostgreSQL-4169E1?logo=postgresql&logoColor=white)](sql/init.sql)
[![Power BI](https://img.shields.io/badge/Analytics-Power_BI-F2C811?logo=powerbi&logoColor=black)](#power-bi-reporting)

A near-real-time financial intelligence platform designed to ingest market observations, validate and process streaming data, calculate operational analytics, and enable timely, evidence-based decision support.

> **Project status:** functional MVP scaffold. It includes a local Kafka environment, synthetic/JSONL data producer, Spark Structured Streaming processor, PostgreSQL analytical store, data-quality dead-letter handling, requirements, and operations documentation.

---

## Executive Overview

Financial market conditions change within seconds. MarketPulse Analytics needs a scalable infrastructure that can process stock prices, trading volumes, news, and sentiment without relying on delayed or fragmented reporting.

This project delivers a **modern event-driven foundation** that moves data from source to insight through Kafka, Spark, and PostgreSQL. It is designed to reduce latency, detect poor-quality records, preserve history, and provide trusted inputs for interactive Power BI reporting.

### Business Value

- **Faster insight delivery** — stream and analyse market events as they arrive
- **Improved data reliability** — validate, isolate, and audit invalid records
- **Scalable processing** — partitioned Kafka topics and distributed Spark processing
- **Operational visibility** — monitor lag, freshness, throughput, and data quality
- **Decision support** — expose price, volume, return, volatility, and sentiment metrics
- **Historical analysis** — retain processed observations for review and trend analysis

> This solution provides analytics and monitoring capabilities only. It does not execute trades, provide investment advice, or replace licensed market-data providers.

---

## Stakeholder Outcomes

| Outcome | Implementation |
|---|---|
| Near-real-time dashboards | PostgreSQL analytical view ready for Power BI consumption |
| Reduced data latency | Kafka streaming and Spark micro-batch processing |
| Scalable pipeline | Keyed partitions, Spark horizontal processing, and PostgreSQL indexes |
| Improved data accuracy | Canonical event contract, validation rules, and dead-letter storage |
| Historical context | PostgreSQL market-tick and analytics history |
| Market monitoring | Price movement, rolling volatility, volume, and sentiment fields |
| Operational support | Checkpointing, replayable JSONL input, indexes, and runbook |

---

## Architecture

```mermaid
flowchart LR
    Sources[Approved exchange, news, or sentiment sources]
    Demo[Demo / JSONL producer]
    Kafka[Apache Kafka<br/>market.ticks]
    Spark[Apache Spark<br/>Structured Streaming]
    Valid{Validation & normalization}
    PG[(PostgreSQL)]
    Dead[Dead-letter table]
    Analytics[Analytical view]
    PBI[Power BI dashboards]

    Sources -->|Licensed adapters| Demo
    Demo -->|UTF-8 JSON events| Kafka
    Kafka --> Spark
    Spark --> Valid
    Valid -->|Valid events| PG
    Valid -->|Invalid events| Dead
    PG --> Analytics
    Analytics --> PBI
```

### Processing Flow

1. **Ingest** — approved provider adapters or the included local producer publish JSON events to Kafka.
2. **Stream** — Spark Structured Streaming consumes the `market.ticks` topic by event key.
3. **Validate** — required fields, symbol format, timestamps, prices, volumes, and sentiment ranges are checked.
4. **Normalize** — symbols and timestamps are converted to the canonical representation.
5. **Persist** — valid events are inserted with `event_id` idempotency protection.
6. **Isolate** — malformed records are stored in `dead_letter_events` with a reason and raw payload.
7. **Analyse** — PostgreSQL derives price movement, returns, volatility, and session volume.
8. **Visualise** — Power BI consumes the analytical view with documented refresh or DirectQuery modes.

---

## Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| Source adapters | Python | Connect to licensed feeds or replay controlled test data |
| Messaging | Apache Kafka | Durable, partitioned event streaming |
| Stream processing | Apache Spark Structured Streaming | Validation, normalization, and scalable transformation |
| Operational store | PostgreSQL | Processed events, dead letters, analytics, and historical access |
| Containerization | Docker Compose | Reproducible local broker and database environment |
| Visualisation | Microsoft Power BI | Interactive market and sentiment reporting |
| Target cloud | Microsoft Azure | Managed services, networking, security, monitoring, and operations |

---

## Deliverable Status

| Deliverable | MVP status | Production work remaining |
|---|---|---|
| Kafka ingestion pipeline | **Implemented locally** | Approved provider adapters, TLS, ACLs, partitions, and retention |
| Spark validation and processing | **Implemented** | Azure deployment, autoscaling, replay recovery, and load tuning |
| PostgreSQL storage | **Implemented locally** | Managed HA service, backups/PITR, partitioning, roles, and security |
| Data-quality handling | **Implemented locally** | Alert thresholds, ownership, replay procedures, and reconciliation |
| Analytical KPIs | **Implemented** | Market-calendar rules, adjusted prices, and agreed metric definitions |
| Power BI dashboard | **Described / not committed** | Build `.pbix`, gateway, workspace, refresh, and access control |
| Azure infrastructure | **Not provisioned** | Network, managed services, identities, Key Vault, and IaC |
| Monitoring | **Documented** | Azure Monitor, alerts, dashboards, runbook alerts, and SLOs |
| Technical documentation | **Implemented** | Environment-specific configuration and handover sign-off |

---

## Canonical Market Event

```json
{
  "event_id": "unique-provider-or-uuid-id",
  "symbol": "MSFT",
  "event_ts": "2026-12-08T14:30:00.000Z",
  "price": 482.15,
  "volume": 1200,
  "source": "approved-provider",
  "sentiment_score": 0.25,
  "sentiment_label": "positive"
}
```

### Contract Rules

- `event_id` — stable, unique identifier used for idempotent writes
- `symbol` — normalized uppercase ticker; venue/exchange mapping must be agreed for ambiguous symbols
- `event_ts` — timezone-aware ISO 8601 event timestamp
- `price` — positive decimal value
- `volume` — non-negative integer in the source-defined unit
- `source` — provider or adapter identifier
- `sentiment_score` — optional value from `-1` to `1`
- `sentiment_label` — optional provider-defined descriptive label

Stable event IDs are essential for retry-safe processing. Providers must supply them, or adapters must derive deterministic IDs from immutable provider fields.

---

## Analytical Data Model

The SQL initializer creates:

- `market_ticks` — canonical, idempotently stored market observations
- `dead_letter_events` — invalid or malformed records with reason and raw payload
- `market_tick_analytics` — reporting view containing calculated KPIs

### Available KPIs

| KPI | Definition |
|---|---|
| Previous price | Latest previous observation for the same symbol |
| Tick-to-tick return | `(current price / previous price - 1) × 100` |
| 20-tick volatility | Rolling sample standard deviation of log returns |
| Session volume | Cumulative volume since the UTC calendar date boundary |
| Sentiment score | Optional source-provided score between `-1` and `1` |

> Volatility is currently a 20-observation, non-annualized descriptive metric. Production definitions must confirm market calendars, corporate actions, UTC versus exchange-session boundaries, price adjustments, and annualization conventions.

### Supporting SQL

```sql
SELECT event_ts,
       symbol,
       price,
       volume,
       return_pct,
       volatility_20,
       session_volume,
       sentiment_score,
       sentiment_label
FROM market_tick_analytics
WHERE event_ts >= now() - interval '7 days'
ORDER BY event_ts DESC;
```

---

## Local Demonstration

### Prerequisites

- Docker with Docker Compose
- Python 3.10 or later
- Java 11 or 17
- Apache Spark 3.5.x
- PostgreSQL client tools, optional

### 1. Configure the environment

```bash
cp .env.example .env
```

Set a strong local PostgreSQL password in `.env`. Never commit `.env`, credentials, API keys, or vendor tokens.

### 2. Start Kafka and PostgreSQL

```bash
docker compose up -d
docker compose ps
```

### 3. Start the synthetic producer

```bash
python -m venv .venv

# macOS / Linux
source .venv/bin/activate

# Windows PowerShell
# .venv\Scripts\Activate.ps1

pip install -r requirements.txt
export $(grep -v '^#' .env | xargs)  # Linux/macOS; use a secure PowerShell import method on Windows
PYTHONPATH=src python -m marketpulse.producer
```

The demo publishes synthetic observations for the configured symbols. It is not a licensed market-data feed and must not be used for investment decisions.

### 4. Start Spark processing

```bash
export $(grep -v '^#' .env | xargs)  # Linux/macOS
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.5 \
  src/marketpulse/processor.py
```

### 5. Inspect the results

```bash
docker compose exec postgres psql -U marketpulse -d marketpulse -c \
  "SELECT * FROM market_tick_analytics ORDER BY event_ts DESC LIMIT 20;"

docker compose exec postgres psql -U marketpulse -d marketpulse -c \
  "SELECT count(*) AS dead_letters FROM dead_letter_events;"
```

### Replay JSON Lines

Set `INPUT_JSONL` to a UTF-8 JSONL file containing one market event per line:

```bash
export INPUT_JSONL=./sample-events.jsonl
PYTHONPATH=src python -m marketpulse.producer
```

Invalid lines are reported to standard error and are not published.

### Shut Down

```bash
docker compose down
```

Use `docker compose down -v` only when intentionally deleting the local database and Kafka data.

---

## Testing

Run the included event-contract tests:

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```

The starter tests cover symbol normalization and rejection of invalid prices, volumes, timestamps, and sentiment values.

Additional testing required before production:

- Duplicate event ID and Spark micro-batch retry behavior
- Invalid JSON and malformed timestamp handling
- Kafka restart and offset recovery
- Checkpoint recreation and restoration
- PostgreSQL dead-letter and insert failure handling
- Peak/burst throughput and consumer-lag growth
- Power BI refresh, DirectQuery load, and row-level access

---

## Power BI Reporting

Power BI should connect with a read-only PostgreSQL account and preferably through an approved gateway.

### Suggested Report Pages

1. **Market Overview** — latest price, movement, and trading volume
2. **Symbol Detail** — price and volume time series
3. **Volatility Watch** — symbols with elevated rolling volatility
4. **Sentiment Monitor** — score distribution and source coverage
5. **Data Quality** — source freshness, missing records, and dead-letter trends

### Recommended Design Rules

- Display event timestamp, ingested timestamp, source, and refresh time
- Clearly identify stale or missing data
- Distinguish market volatility from predictive risk models
- Label metrics with timezone and calculation method
- Reconcile dashboard totals against direct PostgreSQL queries
- Restrict report access to authorized users and verified datasets

Import mode provides simpler refresh behavior for smaller datasets. DirectQuery should be used only after validating gateway capacity, network performance, query plans, and PostgreSQL resource use.

> The repository does not currently contain a `.pbix` file.

---

## Data Quality & Monitoring

### Built-In Controls

- Canonical field validation
- Required-field and range checks
- Symbol and timestamp normalization
- Retry-safe event-ID idempotency
- Raw-payload dead-letter capture
- PostgreSQL constraints and analytical indexes
- Kafka, Spark, and database operational checkpoints

### Production Metrics

- Kafka broker availability and topic health
- Consumer lag and partition distribution
- Spark batch duration and checkpoint progress
- Event generation-to-ingestion latency
- PostgreSQL connection count, storage, and insert failures
- Dead-letter count and invalid-rate trend
- Provider freshness and missing-symbol monitoring
- Source availability and correction/replay status

Azure Monitor and Log Analytics should be integrated before production. Alert thresholds, on-call ownership, and incident escalation require business and operations agreement.

---

## Security & Production Readiness

Before production deployment:

- Obtain written approval for exchange/news/sentiment data usage and redistribution
- Use Azure Key Vault or managed identity for secrets and database credentials
- Enable TLS and authentication for Kafka and PostgreSQL
- Apply private network boundaries and least-privilege service accounts
- Implement Kafka ACLs and PostgreSQL role separation
- Encrypt backups and establish retention and deletion policies
- Define regional, audit, classification, and access-review requirements
- Test disaster recovery, restore procedures, and Spark checkpoint recovery
- Conduct load testing with realistic symbol count and peak event rates
- Establish RTO, RPO, availability, and latency SLOs
- Record provider licensing, market calendars, corporate actions, and rate limits

The local Compose deployment is for development and demonstration. It is not highly available or production-secured.

---

## Azure Target Architecture

A production implementation should extend the local architecture with:

- Azure-managed or self-managed multi-broker Kafka
- Azure Spark-capable compute or a supported streaming service
- Azure Database for PostgreSQL Flexible Server or an approved equivalent
- Azure Monitor and Log Analytics
- Azure Key Vault
- Private network and service endpoints
- Azure Storage for durable Spark checkpoints
- Power BI workspace and gateway
- Infrastructure-as-code for repeatable deployments
- CI/CD for adapter, processor, SQL, and configuration changes

Cloud service selection and capacity sizing must be based on measured throughput, retention, availability, security, and recovery requirements.

---

## Repository Guide

| Path | Purpose |
|---|---|
| `src/marketpulse/producer.py` | Synthetic and JSONL Kafka producer |
| `src/marketpulse/contract.py` | Shared event validation and normalization |
| `src/marketpulse/processor.py` | Spark Structured Streaming processor |
| `sql/init.sql` | PostgreSQL tables, constraints, indexes, and analytics view |
| `compose.yaml` | Local Kafka and PostgreSQL environment |
| `tests/test_contract.py` | Event-contract unit tests |
| `docs/requirements-and-sources.md` | Requirements, source review, and acceptance criteria |
| `docs/operations.md` | Operations, recovery, deployment, and handover checklist |
| `.env.example` | Local configuration template |

---

## Documentation

- [Requirements, source review, and acceptance criteria](docs/requirements-and-sources.md)
- [Operations and handover checklist](docs/operations.md)
- [Local Docker services](compose.yaml)
- [PostgreSQL schema and KPI view](sql/init.sql)

---

## Project Scope

### Included

- Real-time data collection and Kafka integration
- Spark cleaning, validation, normalization, and processing
- PostgreSQL storage and analytical KPIs
- Dead-letter data-quality handling
- Docker-based demonstration environment
- Power BI reporting design
- Monitoring and operations documentation
- Performance, security, and handover planning

### Not Included in the MVP

- Automated trading or order execution
- Investment recommendations or portfolio management
- Licensed exchange, news, or sentiment integrations
- Mobile applications
- Production Azure provisioning
- `.pbix` dashboard artifact
- Predictive machine-learning models

---

## Handover

Before stakeholder acceptance, confirm:

- [ ] Approved provider contracts and entitlements
- [ ] Agreed event, timestamp, symbol, volume, and currency conventions
- [ ] Documented latency, throughput, availability, RTO, and RPO targets
- [ ] Installed and tested Kafka, Spark, PostgreSQL, and monitoring services
- [ ] Reconciled KPI results for agreed test symbols
- [ ] Validated Power BI access, freshness, gateway, and refresh behavior
- [ ] Completed backup, restore, replay, and disaster-recovery tests
- [ ] Named system owner, on-call team, dashboard owner, and source owner
- [ ] Completed stakeholder demonstration and signed handover record

---

## Important Note

The included producer creates synthetic data for demonstration and testing. Connecting to real market, news, or sentiment sources requires a legal, commercial, technical, and security review of the source, contract, entitlement, schema, and retention requirements.
