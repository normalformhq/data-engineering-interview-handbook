# Star Schema Fan-Out and Double-Counting

A join fan-out happens when a query joins a coarse-grain fact table (such as `fact_orders`, one row per order) directly to a finer-grain table (`fact_order_items`, multiple rows per order) or a many-to-many bridge table (`bridge_order_promos`, multiple promotions per order) and then sums a measure from the coarse table. SQL executes the join without error and silently multiplies the metric.

## Where Fan-Out Happens

```mermaid
erDiagram
    fact_orders {
        INT order_id PK
        INT customer_id
        NUMERIC order_total
        NUMERIC shipping_fee
    }

    fact_order_items {
        INT order_item_id PK
        INT order_id FK
        INT sku_id
        INT quantity
        NUMERIC item_subtotal
    }

    bridge_order_promos {
        INT order_id PK, FK
        TEXT promo_code PK
        NUMERIC discount_usd
    }

    fact_orders ||--|{ fact_order_items : "1 to many items"
    fact_orders ||--o{ bridge_order_promos : "0 to many promos"
```

Suppose order `101` has `order_total = 120.00`, 3 line items in `fact_order_items`, and 2 applied promo codes in `bridge_order_promos`. Joining all three tables directly produces `3 * 2 = 6` rows for order `101`. Calling `SUM(o.order_total)` reports `720.00` instead of `120.00`, and `SUM(i.item_subtotal)` is doubled because every line item repeats once per promo code.

## Broken Query (Direct Multi-Grain Join)

```sql
-- BUGGY: Cartesian fan-out across line items and promo codes inflates both sums.
SELECT
  COUNT(o.order_id) AS row_count,
  SUM(o.order_total) AS inflated_order_total,
  SUM(i.item_subtotal) AS inflated_item_subtotal
FROM fact_orders o
LEFT JOIN fact_order_items i ON i.order_id = o.order_id
LEFT JOIN bridge_order_promos p ON p.order_id = o.order_id;
```

## Fixed Pattern: Pre-Aggregate Each Branch to One Shared Grain

Before joining sibling child tables to `fact_orders`, aggregate every finer-grain or many-to-many table independently down to the exact `order_id` grain. Each join then becomes `1:1` (or `1:0..1` with `LEFT JOIN`), making row multiplication impossible.

```sql
-- SAFE: Aggregate items and promos to order_id grain separately before joining.
WITH items_by_order AS (
  SELECT
    order_id,
    COUNT(*) AS line_item_count,
    SUM(quantity) AS total_units,
    SUM(item_subtotal) AS item_subtotal_sum
  FROM fact_order_items
  GROUP BY order_id
),
promos_by_order AS (
  SELECT
    order_id,
    COUNT(*) AS promo_count,
    SUM(discount_usd) AS promo_discount_sum
  FROM bridge_order_promos
  GROUP BY order_id
)
SELECT
  o.order_id,
  o.order_total,
  COALESCE(i.line_item_count, 0) AS line_item_count,
  COALESCE(i.item_subtotal_sum, 0) AS item_subtotal_sum,
  COALESCE(p.promo_count, 0) AS promo_count,
  COALESCE(p.promo_discount_sum, 0) AS promo_discount_sum
FROM fact_orders o
LEFT JOIN items_by_order i ON i.order_id = o.order_id
LEFT JOIN promos_by_order p ON p.order_id = o.order_id;
```

## Schema-Level Prevention

Query-time pre-aggregation fixes reporting bugs, but schema design prevents analysts from hitting the trap in the first place:

1. **Keep order-level fees out of line-item facts:** Do not repeat `order_total` or `shipping_fee` on every row of `fact_order_items` unless allocated cleanly to line-item grain (so the line amounts sum back to the exact order total).
2. **Use drill-across queries for separate processes:** Query `fact_orders` and `fact_shipments` against conformed dimensions (`dim_date`, `dim_customer`) in separate CTEs and join on the shared dimension keys at the final aggregated grain, never directly fact-to-fact.
3. **Assert grain in CI and tests:** Check `COUNT(*) = COUNT(DISTINCT order_id)` on every intermediate model expected to sit at order grain.

## Executable Proof

- Local PostgreSQL 17 script (`make test`): [examples/02_fact_fanout_double_counting.sql](examples/02_fact_fanout_double_counting.sql) reproduces the 2x+ revenue inflation and verifies the grain-aligned fix.
- Browser sandbox (no install): [NormalForm Star Schema Fan-Out Checker](https://www.normalform.io/tools/star-schema-fanout-checker)
