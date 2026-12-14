# 02. Dimensional Data Modeling

Data modeling interviews test whether you can turn an ambiguous business process into a schema whose grain stays unambiguous under real analytical queries. A clean diagram that double-counts revenue or loses historical attributes fails the round.

## Grain-First Modeling Checklist

Follow Kimball's four-step dimensional design sequence before drawing columns:

1. **Name the business process:** Pick one operational process per fact table (orders placed, payments captured, subscription renewals), never a generic "events" catch-all.
2. **Declare the grain in one sentence:** State what a single row represents (for example, "one row per order line item" or "one row per account per UTC calendar day").
3. **Identify conformed dimensions:** List the who, what, where, and when entities shared across fact tables (`dim_date`, `dim_customer`, `dim_product`). Decide which attributes need history tracking (SCD Type 1 vs Type 2).
4. **Add facts that match the declared grain:** Check additivity for every numeric column. Never place an order-level total or shipping fee inside a line-item table without explicitly marking it non-additive or isolating it in an order-grain fact table.

Before finalizing keys, stress-test the schema against two queries: the primary revenue rollup and one historical or many-to-many join query.

## Fact vs Dimension Quick Reference

| Property | Fact Table | Dimension Table |
| --- | --- | --- |
| **Represents** | Quantitative measurements of a business process | Descriptive context for filtering and grouping |
| **Row growth** | Narrow, tall, append-heavy (millions to billions of rows) | Wide, shorter, updated when entity attributes change |
| **Keys** | Foreign keys to dimensions + degenerate IDs (e.g. `order_id`) | Surrogate primary key (`*_sk`) + natural business key (`*_id`) |
| **History handling** | Immutable events or dated snapshots | SCD Type 1 (overwrite), Type 2 (versioned rows), or Type 3 (prior column) |

### Choosing the Fact Table Type

| Fact Type | Row Grain | Additivity Rule | Typical Interview Example |
| --- | --- | --- | --- |
| **Transaction** | One row per atomic event | Fully additive across all dimensions | Order lines, payment attempts, ad clicks |
| **Periodic snapshot** | One row per entity per fixed period | Semi-additive: sum across entities, never across dates | Daily account balances, monthly MRR, nightly inventory |
| **Accumulating snapshot** | One row per multi-stage lifecycle (updated in place) | Milestone lag durations are non-additive; milestone counts are additive | Order fulfillment (placed, packed, shipped, delivered) |

## Deep Dives

- [scd-type-2.md](scd-type-2.md): Surrogate keys, half-open validity intervals `[effective_from, effective_to)`, point-in-time joins, and why inclusive `BETWEEN` double-counts boundary events.
- [star-schema-fanout.md](star-schema-fanout.md): How mixing grains or joining directly across many-to-many bridge tables silently multiplies `SUM(order_total)`, and how to fix it cleanly.

## Executable PostgreSQL Examples

Run from the repository root with `make test`:

1. [examples/01_scd2_point_in_time_overlap.sql](examples/01_scd2_point_in_time_overlap.sql): Demonstrates inclusive `BETWEEN` double-counting an order at an exact tier-upgrade boundary, then proves half-open interval matching recovers exact order count and per-tier revenue.
2. [examples/02_fact_fanout_double_counting.sql](examples/02_fact_fanout_double_counting.sql): Demonstrates joining an order-grain fact table directly to line items and promotions inflating `SUM(order_total)` by more than 2x, then proves grain-aligned pre-aggregation matches true totals.
- Browser sandbox (no install): [NormalForm Data Modeling Playground](https://www.normalform.io/playground/data-modeling)
