#!/usr/bin/env python3
"""01. Constant-memory streaming chunking and bounded-window deduplication.

Demonstrates two classic DE Python interview traps:
1. Buffering an entire input stream with list() before chunking (O(N) memory)
   instead of pulling lazy slices with itertools.islice (O(chunk_size) memory).
2. Tracking deduplication keys in an unbounded set vs a bounded FIFO window
   (OrderedDict) that catches near-term out-of-order replays while capping
   resident memory to O(window_size).
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from itertools import islice


@dataclass(frozen=True)
class Event:
    event_id: str
    user_id: int
    ts: int
    amount_cents: int


class CountingStream:
    """Single-pass iterator that records how many items have been pulled."""

    def __init__(self, items: Iterable[Event]) -> None:
        self._iter = iter(items)
        self.consumed = 0

    def __iter__(self) -> Iterator[Event]:
        return self

    def __next__(self) -> Event:
        item = next(self._iter)
        self.consumed += 1
        return item


def naive_buffer_and_chunk(events: Iterable[Event], chunk_size: int) -> list[list[Event]]:
    """BUGGY for large streams: materializes the full dataset before yielding."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    all_rows = list(events)
    return [all_rows[i : i + chunk_size] for i in range(0, len(all_rows), chunk_size)]


def iter_chunks(events: Iterable[Event], chunk_size: int) -> Iterator[list[Event]]:
    """Yield fixed-size lists lazily while holding at most chunk_size rows."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    iterator = iter(events)
    while True:
        batch = list(islice(iterator, chunk_size))
        if not batch:
            break
        yield batch


def dedup_bounded_window(
    events: Iterable[Event],
    window_size: int,
    *,
    peak_state_out: list[int] | None = None,
) -> Iterator[Event]:
    """Emit first-seen events while bounding memory to window_size keys.

    Uses OrderedDict as an O(1) FIFO cache:
    - Duplicates arriving within the last `window_size` distinct event IDs
      (including out-of-order replays) are suppressed.
    - When capacity is exceeded, the oldest key is evicted so long-running
      workers never leak memory.
    """
    if window_size <= 0:
        raise ValueError("window_size must be positive")

    seen: OrderedDict[str, None] = OrderedDict()
    peak = 0

    for event in events:
        if event.event_id in seen:
            continue
        seen[event.event_id] = None
        if len(seen) > window_size:
            seen.popitem(last=False)
        if len(seen) > peak:
            peak = len(seen)
        yield event

    if peak_state_out is not None:
        peak_state_out.append(peak)


def main() -> None:
    # 1. Prove naive buffering consumes the entire stream before returning chunk 1,
    #    whereas iter_chunks pulls only chunk_size items per batch.
    raw_events = [Event(f"e{i}", user_id=i % 5, ts=1000 + i, amount_cents=100) for i in range(100)]

    naive_source = CountingStream(raw_events)
    naive_chunks = naive_buffer_and_chunk(naive_source, chunk_size=10)
    assert naive_source.consumed == 100, "Naive chunker materialized all 100 items eagerly"
    assert len(naive_chunks) == 10

    stream_source = CountingStream(raw_events)
    chunk_gen = iter_chunks(stream_source, chunk_size=10)
    first_chunk = next(chunk_gen)
    assert len(first_chunk) == 10
    assert stream_source.consumed == 10, (
        f"Streaming chunker pulled {stream_source.consumed} items for a 10-row chunk"
    )
    second_chunk = next(chunk_gen)
    assert len(second_chunk) == 10
    assert stream_source.consumed == 20

    # Drain remaining chunks and verify exact row preservation.
    remaining = [row for chunk in chunk_gen for row in chunk]
    assert len(first_chunk) + len(second_chunk) + len(remaining) == 100

    # 2. Prove bounded-window deduplication handles out-of-order replays inside the
    #    window and caps resident state strictly at window_size.
    replay_stream = [
        Event("evt_1", user_id=1, ts=100, amount_cents=500),
        Event("evt_2", user_id=2, ts=105, amount_cents=300),
        # Out-of-order replay of evt_1 (2 distinct keys seen -> inside window=3).
        Event("evt_1", user_id=1, ts=100, amount_cents=500),
        Event("evt_3", user_id=3, ts=102, amount_cents=700),
        # Replay of evt_2 while still in the 3-key window -> suppressed.
        Event("evt_2", user_id=2, ts=105, amount_cents=300),
        # evt_4 evicts evt_1 from the 3-key FIFO window (window now holds evt_2, evt_3, evt_4).
        Event("evt_4", user_id=4, ts=110, amount_cents=200),
        # evt_5 evicts evt_2 (window now holds evt_3, evt_4, evt_5).
        Event("evt_5", user_id=5, ts=112, amount_cents=400),
        # Replay of evt_4 (still inside window=3) -> suppressed.
        Event("evt_4", user_id=4, ts=110, amount_cents=200),
    ]

    peak_state: list[int] = []
    deduped_batches = list(
        iter_chunks(dedup_bounded_window(replay_stream, window_size=3, peak_state_out=peak_state), chunk_size=2)
    )

    emitted_ids = [ev.event_id for batch in deduped_batches for ev in batch]
    assert emitted_ids == ["evt_1", "evt_2", "evt_3", "evt_4", "evt_5"], (
        f"Unexpected deduped sequence: {emitted_ids}"
    )
    assert [len(b) for b in deduped_batches] == [2, 2, 1]
    assert peak_state == [3], f"Expected peak window size 3, got {peak_state}"

    # 3. Verify explicit window eviction semantics: a late replay arriving AFTER
    #    window_size newer distinct keys passes through (documenting the memory/accuracy tradeoff).
    late_replay = replay_stream + [Event("evt_1", user_id=1, ts=100, amount_cents=500)]
    late_ids = [ev.event_id for ev in dedup_bounded_window(late_replay, window_size=3)]
    assert late_ids == ["evt_1", "evt_2", "evt_3", "evt_4", "evt_5", "evt_1"]

    # 4. Empty input edge case.
    assert list(iter_chunks(dedup_bounded_window([], window_size=3), chunk_size=2)) == []


if __name__ == "__main__":
    main()
