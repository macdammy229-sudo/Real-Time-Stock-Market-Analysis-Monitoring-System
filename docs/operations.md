# Operations and handover

## Local stack operations

- Start: `docker compose up -d`; inspect: `docker compose ps` and `docker compose logs -f kafka postgres`.
- Producer: `PYTHONPATH=src python -m marketpulse.producer`.
- Processor: submit `src/marketpulse/processor.py` with the Spark command in the root README.
- Check dead letters: `SELECT processed_at, event_id, error_reason, raw_payload FROM dead_letter_events ORDER BY processed_at DESC LIMIT 100;` Correct source or mapping issues before any controlled replay.
- Check freshness: compare latest source event time (`max(event_ts)`) with current UTC time, accounting for market closures and feed delays.

## Recovery considerations

The local Compose services use persistent Docker volumes. Do not remove volumes during routine restarts. A local checkpoint is not a production recovery solution: mount a durable, access-controlled shared checkpoint path for the Spark deployment and verify its compatibility with the chosen Spark version. Restore PostgreSQL from tested backups and validate Kafka retention/checkpoint consistency under the agreed recovery plan. Do not manually reset offsets or delete checkpoints without recording the affected time range and obtaining operational approval.

## Production deployment checklist

- [ ] Approve vendor contracts, entitlements, data classification, retention, and redistribution rights.
- [ ] Agree and test throughput, freshness SLO, availability, RTO/RPO, and retention.
- [ ] Deploy multi-broker Kafka with replication, authentication/TLS, ACLs, capacity alerts, and tested topic/retention policy.
- [ ] Deploy Spark on an approved Azure service with durable checkpoint storage, resource isolation, secrets from Key Vault, and restart policy.
- [ ] Deploy managed PostgreSQL with private access, TLS, least-privilege roles, backups/PITR, storage/connection alerts, and capacity plan.
- [ ] Configure Azure Monitor/Log Analytics dashboards and actionable alerts for consumer lag, batch duration, source freshness, dead-letter rate, and database health.
- [ ] Load test peak/burst rates; record infrastructure sizing, partition strategy, Spark settings, and tuning results.
- [ ] Build and validate the `.pbix`, configure gateway/connectivity as required, apply row-level security if applicable, and test refresh/freshness with users.
- [ ] Run security review, disaster recovery exercise, data-quality reconciliation, and access review.
- [ ] Name service owner, on-call escalation, vendor contacts, alert responders, and dashboard owner.

## Handover record (complete at deployment)

- Environment and release/version:
- Source providers and approved entitlements:
- Kafka topics/partitions/retention and access owner:
- Spark job, checkpoint location, configuration, and deployment owner:
- PostgreSQL endpoint (store secrets in approved vault; do not write them here), schema, backup/restore owner:
- Power BI workspace/report, refresh mode, gateway, audience, and owner:
- SLOs, alert thresholds, on-call contacts, and escalation:
- Known limitations and accepted risks:
- Training/demo date and attendee sign-off:

This repository scaffold does not itself provision Azure resources, configure production monitoring, or include a Power BI report. Record completion only after the deployment and stakeholder acceptance are verified.
