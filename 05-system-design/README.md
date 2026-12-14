# 05. Data Pipeline and Storage System Design

Data engineering system design rounds evaluate sustained write throughput, event-time correctness, schema evolution, small-file compaction, bounded streaming state, and idempotent backfills when upstream producers send duplicates or multi-day late events.

## The 45-Minute DE System Design Checklist

Budget your 45 minutes deliberately so you do not burn 25 minutes drawing boxes without addressing failure modes:

| Phase | Time | Questions to Pin Down Before Drawing |
| --- | --- | --- |
| 1. Scope and SLA | 5 min | Freshness SLA (seconds, 15 min, daily)? Consumers (BI dashboards, billing, ML features)? Accuracy vs latency priority? |
| 2. Volume and grain | 5 min | Events/day, peak burst multiplier, payload size, retention window, and the exact row grain of the serving table. |
| 3. Core pipeline | 15 min | Ingestion mode (CDC, watermark pull, event stream), storage format and partitioning, transformation engine, serving schema. |
| 4. Failure modes | 15 min | At-least-once duplicates, out-of-order and late-arriving data, schema drift, poison pills, hot-key skew, and 90-day backfills. |
| 5. Operations | 5 min | Data quality checks (row counts, freshness, grain invariants), compaction schedule, PII deletion, and cost drivers. |

## Back-of-the-Envelope Capacity Math

Always compute concrete numbers in the first five minutes. They dictate whether you need Flink + Kafka or a 10-minute hourly batch job.

**Worked example:** 50M checkout and click events/day, 500 bytes/event raw JSON, 3-year analytical retention.

- **Average write throughput:** `50,000,000 / 86,400 ~= 579 events/sec` (~0.29 MB/sec raw).
- **Peak burst (5x to 8x daily peak):** `~3,000 to 4,600 events/sec` (~1.5 to 2.3 MB/sec raw). Easily handled by a small Kafka topic (6 to 12 partitions) or direct object-storage micro-batches.
- **Raw daily volume (JSON):** `50,000,000 * 500 B = 25 GB/day` (~9.1 TB/year).
- **Columnar storage (Parquet with ZSTD/Snappy, ~5x compression):** `~5 GB/day` (~1.8 TB/year, ~5.5 TB over 3 years).
- **Target file layout (128 MB to 256 MB per Parquet file):** `5 GB / 128 MB ~= 40 files/day` (or ~20 files/day at 256 MB). Writing one file per minute per partition would generate 1,440+ tiny 3.5 MB files/day and slow query planning 10x unless compacted.
- **Retention and scan budget:** A 30-day BI query reads `30 * 5 GB = 150 GB` compressed (often < 25 GB after column pruning on 4 of 25 columns), well within seconds on any modern warehouse or Spark cluster.

## Deep Dive: Pipeline Architecture Tradeoffs

Read [pipeline-tradeoffs.md](pipeline-tradeoffs.md) for architecture diagrams and concrete tradeoffs covering:

1. **Ingestion:** Log-based CDC (Debezium / WAL) vs incremental watermark pull vs full snapshot.
2. **Time and backfills:** Event-time watermarks, late-arriving data, and idempotent writes (atomic partition overwrite vs `MERGE` vs staging + swap).
3. **Storage:** Open lakehouse table formats (Apache Iceberg / Delta Lake) vs managed cloud warehouse tables, including compaction, time travel, and schema evolution.
4. **Correctness under retries:** Multi-tenant metric aggregation without double counting when producers or orchestrators replay batches.

## Worked Case Study: Late-Arriving Ad Attribution

Read [case-study-ad-attribution.md](case-study-ad-attribution.md) for a full Senior/Staff 45-minute walkthrough designing a 100M clicks/day, 5M conversions/day, 7-day last-touch attribution pipeline with 5-minute operational dashboards and exact T+1 financial reconciliation. It covers capacity math, Apache Iceberg table schemas (`silver_clicks`, `silver_conversions`, `gold_attributed_conversions`), 7-day rolling `INSERT OVERWRITE` backfills with 14-day click lookbacks, and four production failure modes (duplicate webhook retries, mobile clock skew, hot `advertiser_id` skew, and day-6 late conversions).

## Canonical References

- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), Chapters 10-12 (Batch and Stream Processing)
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd Edition (Wiley, 2013)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/) (partition evolution, hidden partitioning, snapshot isolation, maintenance)
- [Delta Lake Documentation](https://docs.delta.io/latest/index.html) (ACID transaction log, `OPTIMIZE`, `VACUUM`, `MERGE`)
- Tyler Akidau, Slava Chernyak, Reuven Lax, *Streaming Systems* (O'Reilly, 2018) (event time, watermarks, triggers)
