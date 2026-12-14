-- =============================================================================
-- 02. Deduplication, Ties, NULLS LAST, and Ranking Functions
-- =============================================================================
-- Scenario:
--   Part A: Keep the single latest, highest-priority webhook event per order_id.
--           Incoming events can share identical event_ts values, and some rows
--           carry NULL priority_score from an older producer schema.
--   Part B: Compare ROW_NUMBER(), RANK(), and DENSE_RANK() on tied amounts.
--
-- Trap demonstrated:
--   PostgreSQL (and Snowflake / Oracle) sorts NULLs FIRST under DESC by default.
--   Without NULLS LAST, ORDER BY event_ts DESC, priority_score DESC picks a
--   NULL-scored row over a valid scored row with the same timestamp.
-- =============================================================================

CREATE TABLE raw_order_events (
    event_id       INT PRIMARY KEY,
    order_id       INT NOT NULL,
    event_ts       TIMESTAMPTZ NOT NULL,
    priority_score INT,
    status         TEXT NOT NULL
);

INSERT INTO raw_order_events (event_id, order_id, event_ts, priority_score, status) VALUES
    -- Order 1001: timestamp tie at 10:05Z; one row has NULL priority, one has priority 90
    (1, 1001, TIMESTAMPTZ '2026-03-01 10:00:00+00', 50,   'created'),
    (2, 1001, TIMESTAMPTZ '2026-03-01 10:05:00+00', NULL, 'paid_legacy'),
    (3, 1001, TIMESTAMPTZ '2026-03-01 10:05:00+00', 90,   'paid_v2'),
    -- Order 1002: exact tie on both event_ts and priority_score; break deterministically on event_id DESC
    (4, 1002, TIMESTAMPTZ '2026-03-01 11:00:00+00', 80,   'packed_attempt_1'),
    (5, 1002, TIMESTAMPTZ '2026-03-01 11:00:00+00', 80,   'packed_attempt_2'),
    -- Order 1003: all rows have NULL priority_score; newest event_ts must still win
    (6, 1003, TIMESTAMPTZ '2026-03-01 12:00:00+00', NULL, 'created'),
    (7, 1003, TIMESTAMPTZ '2026-03-01 12:15:00+00', NULL, 'cancelled');

-- -----------------------------------------------------------------------------
-- BUGGY DEDUP: Missing NULLS LAST on DESC tie-breaker
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW buggy_latest_events AS
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY event_ts DESC, priority_score DESC, event_id DESC
        ) AS rn
    FROM raw_order_events
)
SELECT order_id, event_id, status
FROM ranked
WHERE rn = 1;

-- -----------------------------------------------------------------------------
-- FIXED DEDUP: Explicit NULLS LAST + deterministic event_id tie-breaker
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW fixed_latest_events AS
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY event_ts DESC, priority_score DESC NULLS LAST, event_id DESC
        ) AS rn
    FROM raw_order_events
)
SELECT order_id, event_id, status
FROM ranked
WHERE rn = 1;

-- -----------------------------------------------------------------------------
-- PART B: ROW_NUMBER() vs RANK() vs DENSE_RANK() on tied leaderboard scores
-- -----------------------------------------------------------------------------
CREATE TABLE account_spend (
    account_id INT PRIMARY KEY,
    spend_usd  INT
);

INSERT INTO account_spend (account_id, spend_usd) VALUES
    (1, 500),
    (2, 500), -- tied for 1st
    (3, 300),
    (4, NULL); -- missing spend must rank last

CREATE TEMP VIEW spend_rankings AS
SELECT
    account_id,
    spend_usd,
    ROW_NUMBER() OVER (ORDER BY spend_usd DESC NULLS LAST, account_id ASC) AS rn,
    RANK()       OVER (ORDER BY spend_usd DESC NULLS LAST)                 AS rnk,
    DENSE_RANK() OVER (ORDER BY spend_usd DESC NULLS LAST)                 AS dense_rnk
FROM account_spend;

-- -----------------------------------------------------------------------------
-- ASSERTIONS
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    v_buggy_1001_id  INT;
    v_dedup_mismatch INT;
    v_rank_mismatch  INT;
BEGIN
    -- 1. Prove the buggy query picks event_id=2 (NULL priority_score) for order 1001.
    SELECT event_id INTO v_buggy_1001_id
    FROM buggy_latest_events
    WHERE order_id = 1001;

    IF v_buggy_1001_id <> 2 THEN
        RAISE EXCEPTION 'Expected buggy dedup to select NULL-priority event_id=2, got %', v_buggy_1001_id;
    END IF;

    -- 2. Verify fixed dedup selects the exact deterministic winner for all 3 orders.
    WITH expected (order_id, event_id, status) AS (
        VALUES
            (1001, 3, 'paid_v2'),
            (1002, 5, 'packed_attempt_2'),
            (1003, 7, 'cancelled')
    ),
    diff AS (
        (SELECT * FROM fixed_latest_events EXCEPT SELECT * FROM expected)
        UNION ALL
        (SELECT * FROM expected EXCEPT SELECT * FROM fixed_latest_events)
    )
    SELECT COUNT(*) INTO v_dedup_mismatch FROM diff;

    IF v_dedup_mismatch <> 0 THEN
        RAISE EXCEPTION 'fixed_latest_events did not match expected winners (% mismatches)', v_dedup_mismatch;
    END IF;

    -- 3. Verify ROW_NUMBER (1,2,3,4), RANK (1,1,3,4), and DENSE_RANK (1,1,2,3) with NULLS LAST.
    WITH expected_ranks (account_id, spend_usd, rn, rnk, dense_rnk) AS (
        VALUES
            (1, 500,  1::BIGINT, 1::BIGINT, 1::BIGINT),
            (2, 500,  2::BIGINT, 1::BIGINT, 1::BIGINT),
            (3, 300,  3::BIGINT, 3::BIGINT, 2::BIGINT),
            (4, NULL, 4::BIGINT, 4::BIGINT, 3::BIGINT)
    ),
    diff AS (
        (SELECT * FROM spend_rankings EXCEPT SELECT * FROM expected_ranks)
        UNION ALL
        (SELECT * FROM expected_ranks EXCEPT SELECT * FROM spend_rankings)
    )
    SELECT COUNT(*) INTO v_rank_mismatch FROM diff;

    IF v_rank_mismatch <> 0 THEN
        RAISE EXCEPTION 'spend_rankings did not match expected window outputs (% mismatches)', v_rank_mismatch;
    END IF;
END $$;
