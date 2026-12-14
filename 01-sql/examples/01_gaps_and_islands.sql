-- =============================================================================
-- 01. Gaps and Islands: Consecutive User Activity Streaks
-- =============================================================================
-- Scenario:
--   Compute every contiguous daily activity streak (start date, end date,
--   length in days) per user from an event log.
--
-- Edge cases included in seed data:
--   1. Duplicate rows on the same (user_id, activity_date) from retry writes.
--      Applying ROW_NUMBER() before deduplicating shifts the offset by 1 and
--      fractures a contiguous streak into bogus islands.
--   2. Contiguous streak crossing a month boundary (2026-01-30 .. 2026-02-01).
--   3. Single-day isolated island (2026-02-10).
--   4. Multiple users with overlapping dates to verify PARTITION BY isolation.
-- =============================================================================

CREATE TABLE user_daily_activity (
    event_id      INT PRIMARY KEY,
    user_id       INT NOT NULL,
    activity_date DATE NOT NULL
);

INSERT INTO user_daily_activity (event_id, user_id, activity_date) VALUES
    -- User 1, Island A: 2026-01-30 to 2026-02-01 (3 days), with a duplicate on Jan 31
    (1, 101, DATE '2026-01-30'),
    (2, 101, DATE '2026-01-31'),
    (3, 101, DATE '2026-01-31'), -- duplicate event on same calendar day
    (4, 101, DATE '2026-02-01'),
    -- Gap on 2026-02-02
    -- User 1, Island B: 2026-02-03 to 2026-02-04 (2 days)
    (5, 101, DATE '2026-02-03'),
    (6, 101, DATE '2026-02-04'),
    -- Gap from 2026-02-05 to 2026-02-09
    -- User 1, Island C: 2026-02-10 (1 day)
    (7, 101, DATE '2026-02-10'),
    -- User 2, Island A: 2026-01-31 to 2026-02-02 (3 days), overlapping User 1
    (8, 202, DATE '2026-01-31'),
    (9, 202, DATE '2026-02-01'),
    (10, 202, DATE '2026-02-02');

-- -----------------------------------------------------------------------------
-- BUGGY APPROACH: ROW_NUMBER() directly on raw events without deduplicating dates
-- -----------------------------------------------------------------------------
-- Because (101, 2026-01-31) appears twice, rn shifts by +1 for every subsequent
-- row. That corrupts island_key in two ways at once:
--   1. Jan 30 (rn=1) and first Jan 31 (rn=2) get island_key = 2026-01-29.
--   2. Duplicate Jan 31 (rn=3) and Feb 01 (rn=4) get island_key = 2026-01-28,
--      splitting the contiguous Jan 30..Feb 01 streak in half.
--   3. After the 1-day gap on Feb 02, Feb 03 (rn=5) and Feb 04 (rn=6) land back
--      on island_key = 2026-01-29, silently merging them with Jan 30..Jan 31
--      into a bogus overlapping 2026-01-30..2026-02-04 span.
-- Worse, User 101 still ends up with 3 groups, so a row-count check misses it.
CREATE TEMP VIEW buggy_streaks AS
WITH numbered AS (
    SELECT
        user_id,
        activity_date,
        activity_date - (ROW_NUMBER() OVER (
            PARTITION BY user_id
            ORDER BY activity_date, event_id
        ))::INT AS island_key
    FROM user_daily_activity
)
SELECT
    user_id,
    MIN(activity_date) AS streak_start,
    MAX(activity_date) AS streak_end,
    COUNT(*) AS row_count
FROM numbered
GROUP BY user_id, island_key;

-- -----------------------------------------------------------------------------
-- FIXED APPROACH: Deduplicate to (user_id, activity_date) before ROW_NUMBER()
-- -----------------------------------------------------------------------------
CREATE TEMP VIEW fixed_streaks AS
WITH deduped_days AS (
    SELECT DISTINCT
        user_id,
        activity_date
    FROM user_daily_activity
),
tagged AS (
    SELECT
        user_id,
        activity_date,
        activity_date - (ROW_NUMBER() OVER (
            PARTITION BY user_id
            ORDER BY activity_date
        ))::INT AS island_key
    FROM deduped_days
)
SELECT
    user_id,
    MIN(activity_date) AS streak_start,
    MAX(activity_date) AS streak_end,
    (MAX(activity_date) - MIN(activity_date) + 1) AS streak_days
FROM tagged
GROUP BY user_id, island_key;

-- -----------------------------------------------------------------------------
-- ASSERTIONS
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    v_buggy_bridged    BOOLEAN;
    v_fixed_total      INT;
    v_mismatch_count   INT;
BEGIN
    -- 1. Prove the buggy query silently bridges across the 2026-02-02 gap,
    --    emitting a corrupted 2026-01-30..2026-02-04 group for User 101.
    SELECT EXISTS (
        SELECT 1
        FROM buggy_streaks
        WHERE user_id = 101
          AND streak_start = DATE '2026-01-30'
          AND streak_end = DATE '2026-02-04'
    ) INTO v_buggy_bridged;

    IF NOT v_buggy_bridged THEN
        RAISE EXCEPTION 'Expected buggy_streaks to emit corrupted bridged island 2026-01-30..2026-02-04 for User 101';
    END IF;

    -- 2. Verify fixed query produces exactly 4 islands across both users.
    SELECT COUNT(*) INTO v_fixed_total
    FROM fixed_streaks;

    IF v_fixed_total <> 4 THEN
        RAISE EXCEPTION 'Expected 4 total islands in fixed_streaks, got %', v_fixed_total;
    END IF;

    -- 3. Verify exact island boundaries and day counts via symmetric set difference.
    WITH expected (user_id, streak_start, streak_end, streak_days) AS (
        VALUES
            (101, DATE '2026-01-30', DATE '2026-02-01', 3),
            (101, DATE '2026-02-03', DATE '2026-02-04', 2),
            (101, DATE '2026-02-10', DATE '2026-02-10', 1),
            (202, DATE '2026-01-31', DATE '2026-02-02', 3)
    ),
    diff AS (
        (SELECT * FROM fixed_streaks EXCEPT SELECT * FROM expected)
        UNION ALL
        (SELECT * FROM expected EXCEPT SELECT * FROM fixed_streaks)
    )
    SELECT COUNT(*) INTO v_mismatch_count FROM diff;

    IF v_mismatch_count <> 0 THEN
        RAISE EXCEPTION 'fixed_streaks did not match expected islands (% mismatched rows)', v_mismatch_count;
    END IF;
END $$;
