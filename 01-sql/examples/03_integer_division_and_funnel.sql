-- =============================================================================
-- 03. Integer Division, Zero-Denominator Safety, and Ordered Funnel Math
-- =============================================================================
-- Scenario:
--   Compute daily cohort funnel conversion rates (viewed -> started -> paid).
--
-- Edge cases included in seed data:
--   1. Integer division trap: 1 / 3 silently truncates to 0 in PostgreSQL.
--   2. Zero-denominator cohort (2026-03-02): started_users = 0, so paid/started
--      must return NULL via NULLIF(started_users, 0) rather than raising error.
--   3. Out-of-order user (user 104): paid event occurred before viewed/started
--      (e.g. direct API billing). Under first-touch MIN(event_ts) attribution,
--      user 104 still counts in started_users (viewed <= started) but is
--      excluded from ordered paid conversion (first_paid_ts < first_started_ts).
--   4. Duplicate step retries (user 301): multiple 'viewed' and 'paid' events
--      for the same user must count once per user, never pushing rate > 100%.
-- =============================================================================

CREATE TABLE funnel_events (
    event_id    INT PRIMARY KEY,
    user_id     INT NOT NULL,
    cohort_date DATE NOT NULL,
    step_name   TEXT NOT NULL CHECK (step_name IN ('viewed', 'started', 'paid')),
    event_ts    TIMESTAMPTZ NOT NULL
);

INSERT INTO funnel_events (event_id, user_id, cohort_date, step_name, event_ts) VALUES
    -- Cohort 2026-03-01:
    --   u101: viewed -> started -> paid (valid full funnel)
    (1,  101, DATE '2026-03-01', 'viewed',  TIMESTAMPTZ '2026-03-01 09:00:00+00'),
    (2,  101, DATE '2026-03-01', 'started', TIMESTAMPTZ '2026-03-01 09:05:00+00'),
    (3,  101, DATE '2026-03-01', 'paid',    TIMESTAMPTZ '2026-03-01 09:10:00+00'),
    --   u102: viewed -> started (dropped before paid)
    (4,  102, DATE '2026-03-01', 'viewed',  TIMESTAMPTZ '2026-03-01 10:00:00+00'),
    (5,  102, DATE '2026-03-01', 'started', TIMESTAMPTZ '2026-03-01 10:04:00+00'),
    --   u103: viewed only
    (6,  103, DATE '2026-03-01', 'viewed',  TIMESTAMPTZ '2026-03-01 11:00:00+00'),
    --   u104: out-of-order (paid BEFORE viewed; counts in viewed -> started, excluded from ordered paid)
    (7,  104, DATE '2026-03-01', 'paid',    TIMESTAMPTZ '2026-03-01 08:00:00+00'),
    (8,  104, DATE '2026-03-01', 'viewed',  TIMESTAMPTZ '2026-03-01 12:00:00+00'),
    (9,  104, DATE '2026-03-01', 'started', TIMESTAMPTZ '2026-03-01 12:05:00+00'),

    -- Cohort 2026-03-02: 2 viewed, 0 started, 0 paid (zero-denominator test)
    (10, 201, DATE '2026-03-02', 'viewed',  TIMESTAMPTZ '2026-03-02 09:00:00+00'),
    (11, 202, DATE '2026-03-02', 'viewed',  TIMESTAMPTZ '2026-03-02 09:30:00+00'),

    -- Cohort 2026-03-03: 1 user with duplicate step events (retry test)
    (12, 301, DATE '2026-03-03', 'viewed',  TIMESTAMPTZ '2026-03-03 10:00:00+00'),
    (13, 301, DATE '2026-03-03', 'viewed',  TIMESTAMPTZ '2026-03-03 10:01:00+00'),
    (14, 301, DATE '2026-03-03', 'started', TIMESTAMPTZ '2026-03-03 10:05:00+00'),
    (15, 301, DATE '2026-03-03', 'paid',    TIMESTAMPTZ '2026-03-03 10:10:00+00'),
    (16, 301, DATE '2026-03-03', 'paid',    TIMESTAMPTZ '2026-03-03 10:11:00+00');

-- -----------------------------------------------------------------------------
-- BUGGY QUERY: Integer division + no step-order enforcement
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW buggy_funnel AS
SELECT
    cohort_date,
    COUNT(DISTINCT user_id) FILTER (WHERE step_name = 'viewed') AS viewed_users,
    COUNT(DISTINCT user_id) FILTER (WHERE step_name = 'paid')   AS paid_users,
    -- Silent truncation: BIGINT / BIGINT yields 0 whenever paid_users < viewed_users
    (COUNT(DISTINCT user_id) FILTER (WHERE step_name = 'paid'))
      / NULLIF(COUNT(DISTINCT user_id) FILTER (WHERE step_name = 'viewed'), 0) AS broken_ratio
FROM funnel_events
GROUP BY cohort_date;

-- -----------------------------------------------------------------------------
-- FIXED QUERY: Per-user first step timestamps, strict order, numeric cast, NULLIF
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW fixed_funnel AS
WITH user_steps AS (
    SELECT
        cohort_date,
        user_id,
        MIN(event_ts) FILTER (WHERE step_name = 'viewed')  AS first_viewed_ts,
        MIN(event_ts) FILTER (WHERE step_name = 'started') AS first_started_ts,
        MIN(event_ts) FILTER (WHERE step_name = 'paid')    AS first_paid_ts
    FROM funnel_events
    GROUP BY cohort_date, user_id
),
ordered_counts AS (
    SELECT
        cohort_date,
        COUNT(*) FILTER (
            WHERE first_viewed_ts IS NOT NULL
        ) AS viewed_users,
        COUNT(*) FILTER (
            WHERE first_viewed_ts IS NOT NULL
              AND first_started_ts >= first_viewed_ts
        ) AS started_users,
        COUNT(*) FILTER (
            WHERE first_viewed_ts IS NOT NULL
              AND first_started_ts >= first_viewed_ts
              AND first_paid_ts >= first_started_ts
        ) AS paid_users
    FROM user_steps
    GROUP BY cohort_date
)
SELECT
    cohort_date,
    viewed_users,
    started_users,
    paid_users,
    ROUND((paid_users::NUMERIC * 100) / NULLIF(viewed_users, 0), 2)  AS viewed_to_paid_pct,
    ROUND((paid_users::NUMERIC * 100) / NULLIF(started_users, 0), 2) AS started_to_paid_pct
FROM ordered_counts;

-- -----------------------------------------------------------------------------
-- ASSERTIONS
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    v_buggy_ratio    BIGINT;
    v_buggy_paid     BIGINT;
    v_fixed_mismatch INT;
BEGIN
    -- 1. Prove the buggy query both overcounts paid_users (2 instead of 1 due to
    --    out-of-order u104) AND silently truncates 2 / 4 to 0.
    SELECT paid_users, broken_ratio
    INTO v_buggy_paid, v_buggy_ratio
    FROM buggy_funnel
    WHERE cohort_date = DATE '2026-03-01';

    IF v_buggy_paid <> 2 OR v_buggy_ratio <> 0 THEN
        RAISE EXCEPTION 'Expected buggy_funnel on 2026-03-01 to have paid=2 and ratio=0, got paid=%, ratio=%',
            v_buggy_paid, v_buggy_ratio;
    END IF;

    -- 2. Verify fixed_funnel across all 3 cohorts:
    --    2026-03-01: 4 viewed (u101..u104), 3 ordered started (u101,u102,u104), 1 ordered paid (u101)
    --                -> viewed_to_paid_pct = 25.00, started_to_paid_pct = 33.33
    --    2026-03-02: 2 viewed, 0 started, 0 paid
    --                -> viewed_to_paid_pct = 0.00, started_to_paid_pct = NULL
    --    2026-03-03: 1 viewed, 1 started, 1 paid (retries deduped to 1 user)
    --                -> viewed_to_paid_pct = 100.00, started_to_paid_pct = 100.00
    WITH expected (
        cohort_date,
        viewed_users,
        started_users,
        paid_users,
        viewed_to_paid_pct,
        started_to_paid_pct
    ) AS (
        VALUES
            (DATE '2026-03-01', 4::BIGINT, 3::BIGINT, 1::BIGINT,  25.00::NUMERIC,  33.33::NUMERIC),
            (DATE '2026-03-02', 2::BIGINT, 0::BIGINT, 0::BIGINT,   0.00::NUMERIC,  NULL::NUMERIC),
            (DATE '2026-03-03', 1::BIGINT, 1::BIGINT, 1::BIGINT, 100.00::NUMERIC, 100.00::NUMERIC)
    ),
    diff AS (
        (SELECT * FROM fixed_funnel EXCEPT SELECT * FROM expected)
        UNION ALL
        (SELECT * FROM expected EXCEPT SELECT * FROM fixed_funnel)
    )
    SELECT COUNT(*) INTO v_fixed_mismatch FROM diff;

    IF v_fixed_mismatch <> 0 THEN
        RAISE EXCEPTION 'fixed_funnel did not match expected cohort metrics (% mismatches)', v_fixed_mismatch;
    END IF;
END $$;
