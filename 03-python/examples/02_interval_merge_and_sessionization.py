#!/usr/bin/env python3
"""02. Event stream sessionization and interval merging.

Demonstrates two recurring DE Python interview bugs:
1. Sessionizing user events without sorting by (user_id, event_ts) first, which
   produces negative deltas or splits a single session into fragments.
2. Confusing half-open intervals [start, end) with inclusive intervals [start, end]
   when merging touching boundaries (for example, [10, 20) and [20, 30) are adjacent
   with zero gap, whereas [10, 20] and [21, 30] are disjoint in continuous time).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ClickEvent:
    user_id: int
    event_ts: int  # Unix epoch seconds
    event_id: str


@dataclass(frozen=True)
class Session:
    user_id: int
    session_index: int
    start_ts: int
    end_ts: int
    event_count: int


def naive_sessionize_unsorted(events: list[ClickEvent], timeout_sec: int = 1800) -> list[Session]:
    """BUGGY: assumes events arrive grouped by user and sorted by timestamp."""
    if not events:
        return []
    sessions: list[Session] = []
    last_by_user: dict[int, tuple[int, int, int, int]] = {}  # user -> (idx, start, end, count)

    for ev in events:
        prev = last_by_user.get(ev.user_id)
        if prev is None:
            last_by_user[ev.user_id] = (1, ev.event_ts, ev.event_ts, 1)
            continue
        idx, start_ts, end_ts, count = prev
        if ev.event_ts - end_ts > timeout_sec:
            sessions.append(Session(ev.user_id, idx, start_ts, end_ts, count))
            last_by_user[ev.user_id] = (idx + 1, ev.event_ts, ev.event_ts, 1)
        else:
            last_by_user[ev.user_id] = (idx, start_ts, ev.event_ts, count + 1)

    for user_id, (idx, start_ts, end_ts, count) in sorted(last_by_user.items()):
        sessions.append(Session(user_id, idx, start_ts, end_ts, count))
    return sorted(sessions, key=lambda s: (s.user_id, s.session_index))


def sessionize_events(events: list[ClickEvent], timeout_sec: int = 1800) -> list[Session]:
    """Group user clicks into sessions split by inactivity strictly > timeout_sec.

    Sorts deterministically by (user_id, event_ts, event_id) so out-of-order
    delivery and identical timestamps always produce identical sessions.
    """
    if timeout_sec < 0:
        raise ValueError("timeout_sec must be non-negative")
    if not events:
        return []

    ordered = sorted(events, key=lambda e: (e.user_id, e.event_ts, e.event_id))
    sessions: list[Session] = []

    cur_user = ordered[0].user_id
    cur_idx = 1
    cur_start = ordered[0].event_ts
    cur_end = ordered[0].event_ts
    cur_count = 1

    for ev in ordered[1:]:
        if ev.user_id != cur_user:
            sessions.append(Session(cur_user, cur_idx, cur_start, cur_end, cur_count))
            cur_user = ev.user_id
            cur_idx = 1
            cur_start = ev.event_ts
            cur_end = ev.event_ts
            cur_count = 1
        elif ev.event_ts - cur_end > timeout_sec:
            sessions.append(Session(cur_user, cur_idx, cur_start, cur_end, cur_count))
            cur_idx += 1
            cur_start = ev.event_ts
            cur_end = ev.event_ts
            cur_count = 1
        else:
            cur_end = ev.event_ts
            cur_count += 1

    sessions.append(Session(cur_user, cur_idx, cur_start, cur_end, cur_count))
    return sessions


def merge_intervals(
    intervals: list[tuple[int, int]],
    *,
    merge_touching: bool = True,
) -> list[tuple[int, int]]:
    """Merge overlapping intervals after sorting by (start, end).

    - merge_touching=True (default): merges touching half-open windows [a, b) and [b, c)
      into [a, c), and touching closed intervals [a, b] and [b, c] into [a, c].
    - merge_touching=False: merges strictly overlapping intervals (next_start < cur_end)
      while preserving adjacent half-open segments [a, b) and [b, c) as separate ranges.
    """
    if not intervals:
        return []

    for start, end in intervals:
        if start > end:
            raise ValueError(f"Invalid interval ({start}, {end}): start > end")

    ordered = sorted(intervals, key=lambda pair: (pair[0], pair[1]))
    merged: list[tuple[int, int]] = [ordered[0]]

    for start, end in ordered[1:]:
        prev_start, prev_end = merged[-1]
        should_merge = start <= prev_end if merge_touching else start < prev_end
        if should_merge:
            merged[-1] = (prev_start, max(prev_end, end))
        else:
            merged.append((start, end))

    return merged


def main() -> None:
    # Out-of-order click stream for user 1 (session 1: 0..1800, session 2: 3700..4000)
    # and user 2 (single session: 100..200).
    # Note: 1800 - 0 == 1800 is exact timeout boundary (stays in same session);
    # 3700 - 1800 == 1900 > 1800 starts session 2.
    unsorted_clicks = [
        ClickEvent(user_id=1, event_ts=3700, event_id="c3"),
        ClickEvent(user_id=1, event_ts=0, event_id="c1"),
        ClickEvent(user_id=2, event_ts=200, event_id="c6"),
        ClickEvent(user_id=1, event_ts=4000, event_id="c4"),
        ClickEvent(user_id=1, event_ts=1800, event_id="c2"),
        ClickEvent(user_id=2, event_ts=100, event_id="c5"),
    ]

    # 1. Prove naive unsorted sessionizer produces corrupted negative-duration sessions.
    naive_result = naive_sessionize_unsorted(unsorted_clicks, timeout_sec=1800)
    user1_naive = [s for s in naive_result if s.user_id == 1]
    assert len(user1_naive) == 2 and all(s.start_ts > s.end_ts for s in user1_naive), (
        f"Expected naive sessionizer to emit negative-duration sessions on unsorted input, got {user1_naive}"
    )

    # 2. Prove sorted deterministic sessionizer produces exact sessions.
    fixed_result = sessionize_events(unsorted_clicks, timeout_sec=1800)
    assert fixed_result == [
        Session(user_id=1, session_index=1, start_ts=0, end_ts=1800, event_count=2),
        Session(user_id=1, session_index=2, start_ts=3700, end_ts=4000, event_count=2),
        Session(user_id=2, session_index=1, start_ts=100, end_ts=200, event_count=2),
    ], f"Unexpected sessions: {fixed_result}"

    # 3. Prove interval merging handles unsorted input, nested spans, and touching boundaries.
    raw_windows = [(20, 30), (5, 12), (10, 20), (40, 50), (42, 45)]

    # Coalescing touching half-open windows [5, 12), [10, 20), [20, 30) -> [5, 30)
    assert merge_intervals(raw_windows, merge_touching=True) == [(5, 30), (40, 50)]

    # Strict-overlap mode preserves [5, 20) and [20, 30) as adjacent non-overlapping halves
    assert merge_intervals(raw_windows, merge_touching=False) == [(5, 20), (20, 30), (40, 50)]

    # 4. Empty input edge cases.
    assert sessionize_events([]) == []
    assert merge_intervals([]) == []


if __name__ == "__main__":
    main()
