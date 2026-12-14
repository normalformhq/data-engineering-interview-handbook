-- =============================================================================
-- 01. SCD Type 2 Point-in-Time Join: Inclusive BETWEEN vs Half-Open [from, to)
-- =============================================================================
-- Scenario:
--   Attribute order revenue to the customer's tier at the exact time the order
--   was placed, using an SCD Type 2 dimension table with contiguous half-open
--   validity intervals [effective_from, effective_to).
--
-- Trap demonstrated:
--   Customer 10 upgrades from 'starter' to 'pro' at 2026-02-01 00:00:00+00.
--   Order 502 lands at that exact boundary timestamp (2026-02-01 00:00:00+00).
--   An inclusive BETWEEN join matches BOTH dimension versions, double-counting
--   Order 502 and inflating total revenue from $475.00 to $675.00.
-- =============================================================================

CREATE TABLE dim_customer_scd2 (
    customer_sk    BIGINT PRIMARY KEY,
    customer_id    INT NOT NULL,
    tier           TEXT NOT NULL,
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to   TIMESTAMPTZ,
    is_current     BOOLEAN NOT NULL,
    CHECK (effective_to IS NULL OR effective_to > effective_from)
);

-- Enforce at most one active version per business key.
CREATE UNIQUE INDEX uq_dim_customer_scd2_current
    ON dim_customer_scd2 (customer_id)
    WHERE is_current;

CREATE TABLE fact_orders (
    order_id     BIGINT PRIMARY KEY,
    customer_id  INT NOT NULL,
    ordered_at   TIMESTAMPTZ NOT NULL,
    order_amount NUMERIC(10, 2) NOT NULL
);

INSERT INTO dim_customer_scd2 (
    customer_sk, customer_id, tier, effective_from, effective_to, is_current
) VALUES
    -- Customer 10: starter in Jan, upgraded to pro at exact midnight Feb 1
    (1, 10, 'starter', TIMESTAMPTZ '2026-01-01 00:00:00+00', TIMESTAMPTZ '2026-02-01 00:00:00+00', FALSE),
    (2, 10, 'pro',     TIMESTAMPTZ '2026-02-01 00:00:00+00', NULL,                                 TRUE),
    -- Customer 20: enterprise throughout
    (3, 20, 'enterprise', TIMESTAMPTZ '2026-01-01 00:00:00+00', NULL,                              TRUE);

INSERT INTO fact_orders (order_id, customer_id, ordered_at, order_amount) VALUES
    -- Historical order before upgrade -> starter ($100.00)
    (501, 10, TIMESTAMPTZ '2026-01-15 10:00:00+00', 100.00),
    -- Exact boundary timestamp -> belongs strictly to pro ($200.00)
    (502, 10, TIMESTAMPTZ '2026-02-01 00:00:00+00', 200.00),
    -- Active-window order with effective_to IS NULL -> pro ($50.00)
    (503, 10, TIMESTAMPTZ '2026-02-15 14:30:00+00',  50.00),
    -- Second customer -> enterprise ($125.00)
    (504, 20, TIMESTAMPTZ '2026-02-10 08:00:00+00', 125.00);

-- -----------------------------------------------------------------------------
-- BUGGY JOIN: Inclusive BETWEEN double-counts boundary order 502
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW buggy_between_join AS
SELECT
    f.order_id,
    d.customer_sk,
    d.tier,
    f.order_amount
FROM fact_orders f
JOIN dim_customer_scd2 d
  ON d.customer_id = f.customer_id
 AND f.ordered_at BETWEEN d.effective_from AND COALESCE(d.effective_to, TIMESTAMPTZ 'infinity');

-- -----------------------------------------------------------------------------
-- FIXED JOIN: Half-open [effective_from, effective_to) matches exactly 1 row
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW fixed_half_open_join AS
SELECT
    f.order_id,
    d.customer_sk,
    d.tier,
    f.order_amount
FROM fact_orders f
JOIN dim_customer_scd2 d
  ON d.customer_id = f.customer_id
 AND f.ordered_at >= d.effective_from
 AND f.ordered_at < COALESCE(d.effective_to, TIMESTAMPTZ 'infinity');

-- -----------------------------------------------------------------------------
-- ASSERTIONS
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    v_true_order_count  INT;
    v_true_revenue      NUMERIC(10, 2);
    v_buggy_count       INT;
    v_buggy_revenue     NUMERIC(10, 2);
    v_fixed_count       INT;
    v_fixed_revenue     NUMERIC(10, 2);
    v_tier_mismatch     INT;
BEGIN
    SELECT COUNT(*), SUM(order_amount)
    INTO v_true_order_count, v_true_revenue
    FROM fact_orders;

    -- 1. Prove BETWEEN inflates row count from 4 to 5 and revenue from 475.00 to 675.00.
    SELECT COUNT(*), SUM(order_amount)
    INTO v_buggy_count, v_buggy_revenue
    FROM buggy_between_join;

    IF v_buggy_count <> 5 OR v_buggy_revenue <> 675.00 THEN
        RAISE EXCEPTION 'Expected buggy BETWEEN join to yield 5 rows / 675.00, got % rows / %',
            v_buggy_count, v_buggy_revenue;
    END IF;

    -- 2. Verify half-open join preserves exact order count (4) and exact total revenue (475.00).
    SELECT COUNT(*), SUM(order_amount)
    INTO v_fixed_count, v_fixed_revenue
    FROM fixed_half_open_join;

    IF v_fixed_count <> v_true_order_count OR v_fixed_revenue <> v_true_revenue THEN
        RAISE EXCEPTION 'Half-open join mismatch: expected % rows / %, got % rows / %',
            v_true_order_count, v_true_revenue, v_fixed_count, v_fixed_revenue;
    END IF;

    -- 3. Verify exact per-tier revenue attribution (starter: 100, pro: 250, enterprise: 125).
    WITH actual_by_tier AS (
        SELECT tier, COUNT(*)::INT AS order_count, SUM(order_amount) AS tier_revenue
        FROM fixed_half_open_join
        GROUP BY tier
    ),
    expected_by_tier (tier, order_count, tier_revenue) AS (
        VALUES
            ('starter',    1, 100.00::NUMERIC(10, 2)),
            ('pro',        2, 250.00::NUMERIC(10, 2)),
            ('enterprise', 1, 125.00::NUMERIC(10, 2))
    ),
    diff AS (
        (SELECT * FROM actual_by_tier EXCEPT SELECT * FROM expected_by_tier)
        UNION ALL
        (SELECT * FROM expected_by_tier EXCEPT SELECT * FROM actual_by_tier)
    )
    SELECT COUNT(*) INTO v_tier_mismatch FROM diff;

    IF v_tier_mismatch <> 0 THEN
        RAISE EXCEPTION 'Per-tier attribution did not match expected totals (% mismatches)', v_tier_mismatch;
    END IF;
END $$;
