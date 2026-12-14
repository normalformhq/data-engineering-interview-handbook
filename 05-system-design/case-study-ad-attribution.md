# Case Study: Late-Arriving Ad Click-to-Conversion Attribution Pipeline

This worked walkthrough models a 45-minute Senior/Staff Data Engineering system design interview: **"Design a late-arriving ad click-to-conversion attribution pipeline."** Every capacity number, Iceberg table layout, SQL reconciliation query, and failure recovery path below is sized for concrete production traffic.

---

## 1. Requirements, Grain, and SLAs

Pin down functional semantics and freshness contracts before drawing components.

| Requirement | Specification |
| --- | --- |
| **Input volume** | 100M ad clicks/day, 5M conversions/day, 5x diurnal peak burst |
| **Attribution rule** | **Last-touch within 7 days (168 hours):** match each conversion to the latest valid click for the same `(advertiser_id, user_id)` where `click_ts <= conversion_ts` and `conversion_ts - click_ts <= INTERVAL '7 days'` (preferring explicit `click_id` match when present) |
| **Operational SLA** | **5-minute p95 freshness** on advertiser campaign dashboards (approximate, clearly flagged as provisional) |
| **Financial SLA** | **Exact T+1 reconciliation** (completed by 06:00 UTC) for advertiser billing and payout ledgers, covering all late arrivals within the 7-day window |
| **Serving grain** | Exactly **1 row per unique `conversion_id`** in `gold_attributed_conversions` (unattributed organic/expired conversions retained with `attribution_status = 'UNATTRIBUTED'`) |
| **Retention** | 1 year hot in silver tables, 3 years in gold attributed table (plus immutable raw landing for 90-day replay) |

### Why One Path Cannot Serve Both SLAs

A single forward-only streaming job cannot satisfy exact T+1 billing without emitting complex retractions downstream. Even if Flink keeps 7 days of clicks in RocksDB state, two events break forward-only attribution:

1. A conversion arrives 6 days late (offline mobile SDK queue or delayed server webhook) after the streaming watermark closed the original conversion hour.
2. A delayed click arrives 20 minutes after a conversion was already attributed to an older click, changing which click owns last-touch credit.

The standard production architecture separates **provisional real-time visibility** (Flink with bounded state for the 5-minute dashboard) from **authoritative T+1 batch reconciliation** (Spark + Apache Iceberg 7-day rolling partition overwrite).

---

## 2. Back-of-the-Envelope Capacity Math

All storage calculations below use decimal SI units (`1 MB = 10^6 B`, `1 GB = 10^9 B`, `1 TB = 10^12 B`, `86,400 sec/day`, `365 days/year`).

### Ingestion Throughput

- **Ad clicks:** `100,000,000 / 86,400 = 1,157.4 events/sec` average; at 5x peak burst, `5,787.0 events/sec`.
- **Conversions:** `5,000,000 / 86,400 = 57.9 events/sec` average; at 5x peak burst, `289.4 events/sec`.
- **Combined ingress:** `1,215.3 events/sec` average, `6,076.4 events/sec` peak.
- **Raw JSON bandwidth** (assuming `400 B/click` and `600 B/conversion`):
  - Clicks raw: `100M * 400 B = 40.0 GB/day` (`0.463 MB/sec` avg, `2.315 MB/sec` peak).
  - Conversions raw: `5M * 600 B = 3.0 GB/day` (`0.035 MB/sec` avg, `0.174 MB/sec` peak).
  - Combined raw: `43.0 GB/day` (`0.498 MB/sec` avg, `2.488 MB/sec` peak).
- **Kafka sizing:** `24` partitions on `ad_clicks_raw` and `24` partitions on `ad_conversions_raw` easily absorb `2.49 MB/sec` peak while leaving headroom for 10x traffic spikes and parallel Flink/Spark consumers. With 7-day retention and replication factor 3, raw Kafka disk footprint is `43.0 GB * 7 * 3 = 903 GB` (`0.903 TB`) uncompressed, or `~301 GB` (`0.301 TB`) with 3x broker LZ4/ZSTD compression.

### Lakehouse Storage and File Layout (Parquet ZSTD, 5x Compression)

| Table | Daily Rows | Raw Volume | Compressed Parquet | Annual Storage (365d) | Physical Partitioning & Target File Layout |
| --- | --- | --- | --- | --- | --- |
| `silver_clicks` | 100M | 40.0 GB/day | 8.0 GB/day | 2.92 TB/yr | `hours(click_ts)` (333.3 MB/hr -> ~2 files of 167 MB/hr, 48 files/day) |
| `silver_conversions` | 5M | 3.0 GB/day | 0.6 GB/day | 0.22 TB/yr | `days(conversion_ts)` (600 MB/day -> 3 files of 200 MB/day) |
| `gold_attributed_conversions` | 5M | 2.5 GB/day | 0.5 GB/day | 0.18 TB/yr | `days(conversion_ts)` (500 MB/day -> 2 files of 250 MB/day) |

*Note:* `gold_attributed_conversions` stores ~100 B/row compressed (conversion attributes plus matched `click_id`, `campaign_id`, `click_ts`, `attribution_lag_sec`, and `reconciliation_version`), totaling `0.5 GB/day` (`182.5 GB/yr`, or `547.5 GB` over 3 years).

### Streaming State vs Batch Reconciliation Scan Budget

- **Flink RocksDB state sizing** (assuming `120 B` per compact click entry `(advertiser_id, user_id, click_id, campaign_id, click_ts)`):
  - **24-hour operational state window:** `100M * 120 B = 12.0 GB` logical state (`24 GB` to `36 GB` on local NVMe with 2x to 3x RocksDB write/space amplification). Across 16 task slots, that is `1.5 GB` to `2.25 GB` per slot, keeping incremental checkpoints sub-second.
  - **7-day full streaming state window:** `700M * 120 B = 84.0 GB` logical state (`168 GB` to `252 GB` on NVMe). Manageable on large clusters, yet still unable to correct late-arriving clicks without downstream retractions. Keeping Flink state to 24 hours (with a clear `provisional` flag on the dashboard) bounds operational cost and checkpoint tail latency.
- **T+1 7-day rolling backfill scan volume:** Rebuilding `conversion_date` in `[T-7, T-1]` (7 days) requires scanning **7 days of `silver_conversions`** (`7 * 0.6 GB = 4.2 GB`) and **14 days of `silver_clicks`** (`[T-14, T-1]`, because a conversion on `T-7` can match a click as old as `T-14`). Full Parquet volume for 14 days of clicks is `14 * 8.0 GB = 112.0 GB`. Column pruning to the 5 attribution join columns (`~30%` of row bytes) reduces actual object-storage scan to `~33.6 GB` plus `4.2 GB` of conversions (`~37.8 GB` total), finishing in 2 to 4 minutes on a small Spark cluster.

---

## 3. End-to-End Architecture

```mermaid
flowchart TD
    ClickSDK["Ad Server & Mobile SDK<br/>(100M clicks/day)"] --> KafkaC["Kafka: ad_clicks_raw<br/>(24 partitions, 7d retention)"]
    ConvHook["Advertiser Webhooks & Pixels<br/>(5M conversions/day)"] --> KafkaV["Kafka: ad_conversions_raw<br/>(24 partitions, 7d retention)"]

    KafkaC --> Flink["Flink Speed Layer<br/>(24h RocksDB State, 15m Watermark)"]
    KafkaV --> Flink

    Flink -->|"On-time provisional"| RTStore["OLAP Serving Store<br/>(ClickHouse / Pinot: 5-min Dashboard)"]
    Flink -->|"Late > 15m watermark"| LateLog["Iceberg Late-Data Table<br/>(Monitoring & SLA Alerts)"]

    KafkaC --> RawSink["Immutable Bronze Landing<br/>(Append-Only Iceberg / Parquet)"]
    KafkaV --> RawSink

    RawSink --> SilverJob["Hourly Spark Dedup & Normalize<br/>(silver_clicks, silver_conversions)"]
    SilverJob --> IcebergSilver["Apache Iceberg Silver Tables<br/>(Deduplicated Event Grain)"]

    IcebergSilver --> ReconJob["T+1 Spark Attribution Job<br/>(7d Conv x 14d Clicks Lookback)"]
    ReconJob --> WAP["Iceberg WAP Staging Branch<br/>(Grain & Revenue Parity Checks)"]
    WAP -->|"Atomic INSERT OVERWRITE"| IcebergGold["Iceberg: gold_attributed_conversions<br/>(Billing & Financial Ledger)"]
    IcebergGold -->|"Publish finalized T-7..T-1"| RTStore
```

### Dual-Path Serving Contract

The dashboard OLAP store separates rows by `data_tier`:

- **`provisional` (last 24 hours, streaming):** Updated every 1 to 5 minutes from Flink. Conversions whose matching click is older than 24 hours are labeled `PENDING_RECONCILIATION` so dashboards do not miscount them as organic.
- **`reconciled` (T-1 and earlier, batch):** Replaced atomically every morning after the T+1 Iceberg job passes grain and revenue parity checks. Dashboards query `reconciled` for finalized dates and `provisional` only for the open current day.

---

## 4. Concrete Apache Iceberg Schemas

All three tables use Iceberg format v2 with hidden partitioning (queries filter on `click_ts` or `conversion_ts` directly without manual partition column predicates) and `ZSTD` Parquet compression.

### `silver_clicks`

- **Dedup key:** `click_id` (UUID generated by the ad server at impression/redirect time). Tie-breaker: `ORDER BY ingested_at ASC, kafka_partition ASC, kafka_offset ASC`.
- **Partitioning:** `hours(click_ts)` (avoids giant daily shuffle skew and lets hourly ingestion commit cleanly without rewriting an entire day).
- **Sort / Z-order:** `(advertiser_id, user_id, click_ts)` so T+1 range joins and advertiser audits prune row groups aggressively.

```sql
CREATE TABLE lakehouse.silver_clicks (
    click_id            STRING      NOT NULL,
    advertiser_id       STRING      NOT NULL,
    campaign_id         STRING      NOT NULL,
    ad_group_id         STRING,
    user_id             STRING      NOT NULL,
    click_ts            TIMESTAMP   NOT NULL, -- Canonical UTC event time (skew-clamped)
    client_event_ts     TIMESTAMP,            -- Raw client timestamp preserved for audit
    server_received_ts  TIMESTAMP   NOT NULL, -- Edge server receipt time
    ingested_at         TIMESTAMP   NOT NULL,
    click_cost_micros   BIGINT      NOT NULL,
    kafka_partition     INT         NOT NULL,
    kafka_offset        BIGINT      NOT NULL
)
USING iceberg
PARTITIONED BY (hours(click_ts))
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '200000000', -- 200 MB
    'write.distribution-mode' = 'hash'
);
```

### `silver_conversions`

- **Dedup key:** `(advertiser_id, external_order_id, conversion_type)` hashed to deterministic `conversion_id = sha256(advertiser_id || '|' || external_order_id || '|' || conversion_type)`. Tie-breaker: `ORDER BY ingested_at ASC, kafka_partition ASC, kafka_offset ASC`.
- **Partitioning:** `days(conversion_ts)` (600 MB/day compressed does not warrant hourly partitions; hourly partitioning would create 24 tiny 25 MB files/day).
- **Sort / Z-order:** `(advertiser_id, user_id, conversion_ts)`.

```sql
CREATE TABLE lakehouse.silver_conversions (
    conversion_id       STRING      NOT NULL, -- Deterministic idempotency key
    advertiser_id       STRING      NOT NULL,
    external_order_id   STRING      NOT NULL,
    conversion_type     STRING      NOT NULL, -- e.g. PURCHASE, SIGNUP
    user_id             STRING      NOT NULL,
    explicit_click_id   STRING,               -- Optional click_id from URL parameter
    conversion_ts       TIMESTAMP   NOT NULL, -- Canonical UTC event time
    client_event_ts     TIMESTAMP,
    server_received_ts  TIMESTAMP   NOT NULL,
    ingested_at         TIMESTAMP   NOT NULL,
    revenue_micros      BIGINT      NOT NULL,
    currency_code       STRING      NOT NULL,
    kafka_partition     INT         NOT NULL,
    kafka_offset        BIGINT      NOT NULL
)
USING iceberg
PARTITIONED BY (days(conversion_ts))
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '201326592',
    'write.distribution-mode' = 'hash'
);
```

### `gold_attributed_conversions`

- **Grain:** Exactly 1 row per `conversion_id`.
- **Partitioning:** `days(conversion_ts)` so T+1 reconciliation replaces exactly the 7 daily partitions `[T-7, T-1]` via atomic `INSERT OVERWRITE`.
- **Sort / Z-order:** `(advertiser_id, conversion_ts)` for fast per-advertiser billing exports.

```sql
CREATE TABLE lakehouse.gold_attributed_conversions (
    conversion_id          STRING      NOT NULL,
    advertiser_id          STRING      NOT NULL,
    conversion_ts          TIMESTAMP   NOT NULL,
    revenue_micros         BIGINT      NOT NULL,
    currency_code          STRING      NOT NULL,
    attribution_status     STRING      NOT NULL, -- ATTRIBUTED | UNATTRIBUTED
    attribution_method     STRING      NOT NULL, -- EXPLICIT_CLICK_ID | LAST_TOUCH_USER | NONE
    matched_click_id       STRING,
    matched_campaign_id    STRING,
    matched_click_ts       TIMESTAMP,
    attribution_lag_sec    BIGINT,
    reconciliation_run_id  STRING      NOT NULL,
    reconciled_at          TIMESTAMP   NOT NULL
)
USING iceberg
PARTITIONED BY (days(conversion_ts))
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.target-file-size-bytes' = '250000000', -- 250 MB
    'write.wap.enabled' = 'true'
);
```

---

## 5. Watermark + 7-Day Rolling Atomic `INSERT OVERWRITE` Strategy

### Streaming Watermark Policy (Operational Layer)

- Flink derives event time from skew-clamped `click_ts` / `conversion_ts` with a **15-minute bounded out-of-orderness watermark** (`W = max_observed_event_ts - INTERVAL '15 minutes'`).
- Events arriving after `W` are diverted to an Iceberg late-data side output for SLA alerting (triggering a PagerDuty warning if late rate exceeds 2% over 15 minutes). They still land in `bronze` and `silver` via the normal Kafka-to-Iceberg ingestion path, so T+1 reconciliation picks them up automatically.

### T+1 Rolling 7-Day Reconciliation (Financial Layer)

Every day at 02:00 UTC for run date `T` (reconciling `conversion_date` from `T - 7 days` through `T - 1 day`):

1. **Create an Iceberg WAP branch** (`audit_2026_11_10`) so BI and billing consumers never see partial writes.
2. **Execute deterministic last-touch attribution** scanning 7 days of `silver_conversions` against 14 days of `silver_clicks`:

```sql
INSERT OVERWRITE lakehouse.gold_attributed_conversions
WITH target_conversions AS (
    SELECT
        conversion_id,
        advertiser_id,
        user_id,
        explicit_click_id,
        conversion_ts,
        revenue_micros,
        currency_code
    FROM lakehouse.silver_conversions
    WHERE conversion_ts >= TIMESTAMP '2026-11-03 00:00:00'
      AND conversion_ts <  TIMESTAMP '2026-11-10 00:00:00'
),
candidate_clicks AS (
    -- 14-day lookback: a conversion on T-7 can match a click from T-14
    SELECT
        click_id,
        advertiser_id,
        campaign_id,
        user_id,
        click_ts
    FROM lakehouse.silver_clicks
    WHERE click_ts >= TIMESTAMP '2026-10-27 00:00:00'
      AND click_ts <  TIMESTAMP '2026-11-10 00:00:00'
),
-- Split explicit click_id lookup from (advertiser_id, user_id) fallback
-- to keep both joins hash/sort-merge (an OR predicate forces a nested-loop join).
explicit_matches AS (
    SELECT
        v.conversion_id,
        c.click_id    AS matched_click_id,
        c.campaign_id AS matched_campaign_id,
        c.click_ts    AS matched_click_ts
    FROM target_conversions v
    INNER JOIN candidate_clicks c
      ON  v.advertiser_id     = c.advertiser_id
      AND v.explicit_click_id = c.click_id
      AND c.click_ts         <= v.conversion_ts
      AND c.click_ts         >= v.conversion_ts - INTERVAL 7 DAYS
    WHERE v.explicit_click_id IS NOT NULL
),
user_fallback_ranked AS (
    SELECT
        v.conversion_id,
        c.click_id    AS matched_click_id,
        c.campaign_id AS matched_campaign_id,
        c.click_ts    AS matched_click_ts,
        ROW_NUMBER() OVER (
            PARTITION BY v.conversion_id
            ORDER BY c.click_ts DESC, c.click_id ASC
        ) AS rn
    FROM target_conversions v
    LEFT ANTI JOIN explicit_matches em
      ON v.conversion_id = em.conversion_id
    INNER JOIN candidate_clicks c
      ON  v.advertiser_id = c.advertiser_id
      AND v.user_id       = c.user_id
      AND c.click_ts     <= v.conversion_ts
      AND c.click_ts     >= v.conversion_ts - INTERVAL 7 DAYS
),
resolved_matches AS (
    SELECT conversion_id, matched_click_id, matched_campaign_id, matched_click_ts, 'EXPLICIT_CLICK_ID' AS method
    FROM explicit_matches
    UNION ALL
    SELECT conversion_id, matched_click_id, matched_campaign_id, matched_click_ts, 'LAST_TOUCH_USER' AS method
    FROM user_fallback_ranked
    WHERE rn = 1
)
SELECT
    v.conversion_id,
    v.advertiser_id,
    v.conversion_ts,
    v.revenue_micros,
    v.currency_code,
    CASE WHEN m.matched_click_id IS NOT NULL THEN 'ATTRIBUTED' ELSE 'UNATTRIBUTED' END AS attribution_status,
    COALESCE(m.method, 'NONE') AS attribution_method,
    m.matched_click_id,
    m.matched_campaign_id,
    m.matched_click_ts,
    CASE
        WHEN m.matched_click_ts IS NOT NULL
        THEN CAST(unix_timestamp(v.conversion_ts) - unix_timestamp(m.matched_click_ts) AS BIGINT)
        ELSE NULL
    END AS attribution_lag_sec,
    'run_2026_11_10' AS reconciliation_run_id,
    CURRENT_TIMESTAMP() AS reconciled_at
FROM target_conversions v
LEFT JOIN resolved_matches m
  ON v.conversion_id = m.conversion_id;
```

3. **Run automated WAP audit gates before fast-forward publish:**
   - **Zero duplicate conversions:** `SELECT conversion_id FROM gold_attributed_conversions.branch_audit_2026_11_10 WHERE conversion_ts >= '2026-11-03' AND conversion_ts < '2026-11-10' GROUP BY conversion_id HAVING COUNT(*) > 1` returns `0` rows.
   - **Exact revenue and row-count conservation:** Total row count and `SUM(revenue_micros)` across `[T-7, T-1]` in `gold_attributed_conversions` equals `silver_conversions` with `0` diff (every conversion appears exactly once, either `ATTRIBUTED` or `UNATTRIBUTED`).
   - **Window invariant:** `COUNT(*) WHERE attribution_lag_sec < 0 OR attribution_lag_sec > 604800` equals `0` (`7 * 86,400 = 604,800` seconds).
4. **Fast-forward main branch** (`CALL lakehouse.system.fast_forward('gold_attributed_conversions', 'main', 'audit_2026_11_10')`).
5. **Financial freeze boundary (T-8 and older):** Once a conversion date passes `T-7` (accounting close), partitions older than `T-7` are frozen. Any anomalous conversion arriving on day 12 is routed to a separate **ledger adjustment table** (`gold_attribution_adjustments`) with a positive/negative delta entry, keeping closed monthly invoices immutable.

---

## 6. Four Production Failure Modes and Defenses

### Failure Mode 1: Duplicate Webhook Retries

- **Symptom:** An advertiser's conversion webhook times out at 5 seconds while our ingress API actually committed the message to Kafka. The advertiser retries 4 times over the next 2 hours, generating 4 identical `PURCHASE` events for the same order (`$240` billed as `$960`).
- **Defense:**
  - Never deduplicate on Kafka producer ID or HTTP request UUID (retries mint new request IDs). Derive the deterministic business key `conversion_id = sha256(advertiser_id || '|' || external_order_id || '|' || conversion_type)`.
  - Deduplicate in Flink using a 24-hour keyed ValueState set on `conversion_id` before incrementing provisional counters.
  - Deduplicate authoritatively in `silver_conversions` via hourly Iceberg `MERGE` on `conversion_id` (`WHEN NOT MATCHED THEN INSERT *`, after picking the earliest row inside the incoming batch by `ORDER BY ingested_at ASC, kafka_partition ASC, kafka_offset ASC`). Because `gold_attributed_conversions` rebuilds `[T-7, T-1]` from deduplicated `silver_conversions` via atomic `INSERT OVERWRITE`, replaying raw topics or retrying Spark tasks produces identical totals.

### Failure Mode 2: Clock Skew Between Mobile Client and Server

- **Symptom:** A mobile device clock is 45 minutes ahead (or 3 hours behind) UTC, or the user crosses a timezone while offline. A click recorded with client time `10:45:00` and a server-recorded conversion at `10:05:00` fails `click_ts <= conversion_ts` and drops attribution. Conversely, a client clock 2 hours behind can push an expired 7-day-old click inside the window.
- **Defense:**
  - Preserve `client_event_ts` for debugging, never as the unvalidated canonical timestamp.
  - Compute canonical event time at ingress using **clock-offset adjustment**: the SDK sends `(client_event_ts, client_send_ts)` on every batch; the edge server records `server_received_ts`. Compute `clock_offset = client_send_ts - server_received_ts`, and derive `adjusted_ts = client_event_ts - clock_offset`.
  - Apply hard sanity clamps: if `adjusted_ts > server_received_ts + INTERVAL '2 minutes'` (impossible future event), clamp to `server_received_ts`; if `adjusted_ts < server_received_ts - INTERVAL '7 days'`, route to the late-adjustment quarantine table and increment the `clock_skew_clamped` metric.

### Failure Mode 3: Hot Advertiser Skew on `advertiser_id`

- **Symptom:** One enterprise retail advertiser generates 30% of click volume (`30M clicks/day`, `1,736 clicks/sec` peak) and 25% of conversions (`1.25M conversions/day`). Two bottlenecks appear:
  1. Partitioning Iceberg storage by `advertiser_id` creates one giant hot directory for the whale advertiser and 10,000 tiny 50 KB files/day for long-tail advertisers.
  2. Downstream billing rollups (`GROUP BY advertiser_id, conversion_date`) and skewed `user_id` values (such as shared NAT proxies, bot traffic, or `NULL` / `'anonymous'` cookies) stall a single Spark reduce task for 30 minutes while 199 other tasks finish in 8 seconds.
- **Defense:**
  - **Storage layout:** Never partition physical directories by `advertiser_id`. Partition by time (`hours(click_ts)` / `days(conversion_ts)`) and sort/Z-order by `(advertiser_id, user_id, event_ts)` so metadata stays flat while per-advertiser queries prune row groups.
  - **Streaming key:** Key Flink state by `(advertiser_id, user_id)`, distributing the whale advertiser's 30M clicks evenly across all task slots.
  - **Batch join & rollup skew:** Quarantine sentinel/null `user_id` values before the join (they cannot legally attribute across unrelated users anyway), enable Spark 3.5 AQE skew join (`spark.sql.adaptive.skewJoin.enabled = true`), and use two-stage salted aggregation (`salt = FLOOR(RAND() * 16)`) for `GROUP BY advertiser_id, conversion_date` rollups so the whale advertiser fans out across 16 partial reducers before final summation.

### Failure Mode 4: Late Conversion Arriving on Day 6 (and Late Click Superseding an Attribution)

- **Symptom:** A user clicks an ad on Day 0 (`Nov 1`), buys inside an offline mobile app on Day 1 (`Nov 2`), and reconnects to Wi-Fi on Day 7 (`Nov 8`, 6 days after the purchase). The conversion misses Flink's 15-minute watermark and 24-hour state window. In a second variant, a conversion on Day 1 is initially attributed to a Day 0 click, then a delayed click from Day 1 (30 seconds before purchase) arrives 4 hours late and becomes the true last-touch click.
- **Defense:**
  - **Day-6 late conversion:** On `Nov 8`, the conversion lands in `bronze` and merges into `silver_conversions` under its event-time partition `conversion_date = '2026-11-02'` (still inside the `[T-7, T-1]` rolling window for the `Nov 9` run, which covers `Nov 2` through `Nov 8`). The T+1 Spark job scans `[Nov 2, Nov 8]` conversions against `[Oct 26, Nov 8]` clicks, matches the `Nov 1` click within 7 days, and atomically overwrites partition `2026-11-02` in `gold_attributed_conversions`. The dashboard OLAP table replaces `2026-11-02` with the new reconciled partition, so historical totals update cleanly without double counting.
  - **Delayed superseding click:** Because `silver_clicks` stores the late click under its event-time hour partition `click_ts` on Day 1, the next T+1 rolling overwrite recomputes `ROW_NUMBER() OVER (PARTITION BY conversion_id ORDER BY click_ts DESC)` for Day 1 conversions and cleanly shifts attribution credit from the Day 0 campaign to the Day 1 campaign before financial close on `T-8`.

---

## 7. Operations and Maintenance Schedule

| Maintenance Job | Cadence | Target / Guardrail |
| --- | --- | --- |
| **Iceberg compaction (`rewrite_data_files`)** | Every 4 hours (`silver_clicks`), daily (`silver_conversions`, `gold`) | Bin-pack + Z-order to 200 MB to 250 MB Parquet files; keep open files/partition < 10 |
| **Snapshot expiration & orphan cleanup** | Daily | Retain 7 days of snapshots for time travel (`expire_snapshots`), delete unreferenced files older than 3 days (`remove_orphan_files`) |
| **Data quality alerts** | Continuous + T+1 WAP gate | Alert if provisional-vs-reconciled daily revenue drift > 3%, late arrival rate > 2%, or `UNATTRIBUTED` share jumps > 10% day-over-day |
| **PII / GDPR erasure (`user_id`)** | Weekly (within 30-day SLA) | Iceberg row-level `DELETE` / `UPDATE` (cryptographic shredding via per-user salt rotation for faster compliance without rewriting 3 years of Parquet) |
