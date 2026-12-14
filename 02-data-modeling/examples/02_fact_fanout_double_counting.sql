-- =============================================================================
-- 02. Star Schema Fan-Out: Preventing Multi-Grain Revenue Double-Counting
-- =============================================================================
-- Scenario:
--   Report order-level revenue alongside item counts and promo discounts across
--   three tables with different grains:
--     - fact_orders         : 1 row per order
--     - fact_order_items    : 1 row per order line item (1:N from orders)
--     - bridge_order_promos : 0..N rows per order (M:N promo bridge)
--
-- Trap demonstrated:
--   Joining fact_orders directly to fact_order_items and bridge_order_promos
--   creates a multiplicative fan-out (items * promos per order). True order
--   revenue is $300.00, while naive SUM(o.order_total) reports $1,000.00 (>3x).
--   Pre-aggregating each child table to order_id grain before joining restores
--   exact totals for both orders with multiple promos and orders with none.
-- =============================================================================

CREATE TABLE fact_orders (
    order_id     INT PRIMARY KEY,
    customer_id  INT NOT NULL,
    order_total  NUMERIC(10, 2) NOT NULL
);

CREATE TABLE fact_order_items (
    order_item_id INT PRIMARY KEY,
    order_id      INT NOT NULL REFERENCES fact_orders(order_id),
    sku_code      TEXT NOT NULL,
    quantity      INT NOT NULL,
    item_subtotal NUMERIC(10, 2) NOT NULL
);

CREATE TABLE bridge_order_promos (
    order_id     INT NOT NULL REFERENCES fact_orders(order_id),
    promo_code   TEXT NOT NULL,
    discount_usd NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (order_id, promo_code)
);

INSERT INTO fact_orders (order_id, customer_id, order_total) VALUES
    -- Order 101: $120.00 total, 3 line items, 2 promos -> 3 x 2 = 6 fanned-out rows ($720.00 naive)
    (101, 1, 120.00),
    -- Order 102: $100.00 total, 2 line items, 0 promos -> 2 x 1 = 2 fanned-out rows ($200.00 naive)
    (102, 2, 100.00),
    -- Order 103: $80.00 total,  1 line item,  1 promo  -> 1 x 1 = 1 row ($80.00)
    (103, 3,  80.00);
-- True totals across all 3 orders:
--   order_total       = 300.00
--   item_subtotal     = 330.00 (pre-discount merchandise subtotal)
--   promo_discount    =  30.00

INSERT INTO fact_order_items (order_item_id, order_id, sku_code, quantity, item_subtotal) VALUES
    (1, 101, 'SKU-A', 1, 50.00),
    (2, 101, 'SKU-B', 2, 60.00),
    (3, 101, 'SKU-C', 1, 30.00), -- Order 101 subtotal = 140.00 (minus 20.00 promos = 120.00)
    (4, 102, 'SKU-A', 1, 50.00),
    (5, 102, 'SKU-D', 1, 50.00), -- Order 102 subtotal = 100.00 (no promos = 100.00)
    (6, 103, 'SKU-E', 3, 90.00); -- Order 103 subtotal =  90.00 (minus 10.00 promo = 80.00)

INSERT INTO bridge_order_promos (order_id, promo_code, discount_usd) VALUES
    (101, 'WELCOME10', 10.00),
    (101, 'LOYALTY10', 10.00),
    (103, 'SAVE10',    10.00);

-- -----------------------------------------------------------------------------
-- BUGGY QUERY: Direct join across two child grains multiplies sums silently
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW buggy_fanned_out_totals AS
SELECT
    COUNT(*)                         AS joined_rows,
    SUM(o.order_total)               AS inflated_order_total,
    SUM(i.item_subtotal)             AS inflated_item_subtotal,
    COALESCE(SUM(p.discount_usd), 0) AS inflated_promo_discount
FROM fact_orders o
LEFT JOIN fact_order_items i    ON i.order_id = o.order_id
LEFT JOIN bridge_order_promos p ON p.order_id = o.order_id;

-- -----------------------------------------------------------------------------
-- FIXED QUERY: Pre-aggregate each child branch to order_id grain before joining
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW fixed_order_summary AS
WITH items_by_order AS (
    SELECT
        order_id,
        COUNT(*)::INT      AS line_item_count,
        SUM(quantity)::INT AS total_units,
        SUM(item_subtotal) AS item_subtotal_sum
    FROM fact_order_items
    GROUP BY order_id
),
promos_by_order AS (
    SELECT
        order_id,
        COUNT(*)::INT     AS promo_count,
        SUM(discount_usd) AS promo_discount_sum
    FROM bridge_order_promos
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.order_total,
    COALESCE(i.line_item_count, 0)         AS line_item_count,
    COALESCE(i.total_units, 0)             AS total_units,
    COALESCE(i.item_subtotal_sum, 0.00)    AS item_subtotal_sum,
    COALESCE(p.promo_count, 0)             AS promo_count,
    COALESCE(p.promo_discount_sum, 0.00)   AS promo_discount_sum
FROM fact_orders o
LEFT JOIN items_by_order i  ON i.order_id = o.order_id
LEFT JOIN promos_by_order p ON p.order_id = o.order_id;

-- -----------------------------------------------------------------------------
-- ASSERTIONS
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    v_true_order_total    NUMERIC(10, 2);
    v_true_item_subtotal  NUMERIC(10, 2);
    v_true_promo_discount NUMERIC(10, 2);

    v_buggy_rows          INT;
    v_buggy_order_total   NUMERIC(10, 2);
    v_buggy_item_subtotal NUMERIC(10, 2);
    v_buggy_promo_disc    NUMERIC(10, 2);

    v_fixed_rows          INT;
    v_fixed_distinct      INT;
    v_fixed_order_total   NUMERIC(10, 2);
    v_fixed_item_subtotal NUMERIC(10, 2);
    v_fixed_promo_disc    NUMERIC(10, 2);
    v_order_mismatch      INT;
BEGIN
    SELECT SUM(order_total)   INTO v_true_order_total    FROM fact_orders;
    SELECT SUM(item_subtotal) INTO v_true_item_subtotal  FROM fact_order_items;
    SELECT SUM(discount_usd)  INTO v_true_promo_discount FROM bridge_order_promos;

    -- 1. Prove naive join inflates order_total > 3x (300.00 -> 1000.00):
    --    order_total:    6 * 120 + 2 * 100 + 1 * 80 = 1000.00
    --    item_subtotal:  Order 101 doubled (280) + 100 + 90 = 470.00
    --    promo_discount: Order 101 tripled (60) + 10 = 70.00
    SELECT joined_rows, inflated_order_total, inflated_item_subtotal, inflated_promo_discount
    INTO v_buggy_rows, v_buggy_order_total, v_buggy_item_subtotal, v_buggy_promo_disc
    FROM buggy_fanned_out_totals;

    IF v_buggy_rows <> 9 OR v_buggy_order_total <> 1000.00 THEN
        RAISE EXCEPTION 'Expected buggy fan-out to produce 9 rows / 1000.00 order_total, got % rows / %',
            v_buggy_rows, v_buggy_order_total;
    END IF;

    IF v_buggy_order_total < 2 * v_true_order_total THEN
        RAISE EXCEPTION 'Expected fan-out inflation >= 2x true total (% vs %)',
            v_buggy_order_total, v_true_order_total;
    END IF;

    IF v_buggy_item_subtotal <> 470.00 OR v_buggy_promo_disc <> 70.00 THEN
        RAISE EXCEPTION 'Expected inflated item_subtotal=470.00 and promo_discount=70.00, got % and %',
            v_buggy_item_subtotal, v_buggy_promo_disc;
    END IF;

    -- 2. Verify fixed query preserves exact 1-row-per-order grain and exact totals across all 3 measures.
    SELECT
        COUNT(*),
        COUNT(DISTINCT order_id),
        SUM(order_total),
        SUM(item_subtotal_sum),
        SUM(promo_discount_sum)
    INTO
        v_fixed_rows,
        v_fixed_distinct,
        v_fixed_order_total,
        v_fixed_item_subtotal,
        v_fixed_promo_disc
    FROM fixed_order_summary;

    IF v_fixed_rows <> 3 OR v_fixed_distinct <> 3 THEN
        RAISE EXCEPTION 'Grain violation in fixed_order_summary: rows=%, distinct_orders=%',
            v_fixed_rows, v_fixed_distinct;
    END IF;

    IF v_fixed_order_total <> v_true_order_total
       OR v_fixed_item_subtotal <> v_true_item_subtotal
       OR v_fixed_promo_disc <> v_true_promo_discount THEN
        RAISE EXCEPTION 'Fixed totals mismatch: order=% (exp %), items=% (exp %), promos=% (exp %)',
            v_fixed_order_total, v_true_order_total,
            v_fixed_item_subtotal, v_true_item_subtotal,
            v_fixed_promo_disc, v_true_promo_discount;
    END IF;

    -- 3. Verify exact per-order breakdown including zero-promo Order 102.
    WITH expected (
        order_id, order_total, line_item_count, total_units, item_subtotal_sum, promo_count, promo_discount_sum
    ) AS (
        VALUES
            (101, 120.00::NUMERIC(10, 2), 3, 4, 140.00::NUMERIC(10, 2), 2, 20.00::NUMERIC(10, 2)),
            (102, 100.00::NUMERIC(10, 2), 2, 2, 100.00::NUMERIC(10, 2), 0,  0.00::NUMERIC(10, 2)),
            (103,  80.00::NUMERIC(10, 2), 1, 3,  90.00::NUMERIC(10, 2), 1, 10.00::NUMERIC(10, 2))
    ),
    diff AS (
        (SELECT * FROM fixed_order_summary EXCEPT SELECT * FROM expected)
        UNION ALL
        (SELECT * FROM expected EXCEPT SELECT * FROM fixed_order_summary)
    )
    SELECT COUNT(*) INTO v_order_mismatch FROM diff;

    IF v_order_mismatch <> 0 THEN
        RAISE EXCEPTION 'fixed_order_summary did not match expected per-order rows (% mismatches)', v_order_mismatch;
    END IF;
END $$;
