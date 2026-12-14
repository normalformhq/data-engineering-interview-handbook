# 03. Applied Data Engineering Python

Production ingestion and transformation jobs have to survive unbounded streams, out-of-order timestamps, malformed records, and retried batches under strict memory limits. Many live data engineering screens disable `pandas` and `pyspark` so interviewers can observe how you handle iterators, hash maps, heaps, sorting keys, quarantine queues, and idempotent sinks directly with the Python standard library.

## What Interviewers Actually Test

| Pattern | Signal Tested | Common Failure Mode |
| --- | --- | --- |
| Streaming and chunking | Generator pipelines (`yield`), `O(k)` memory bounds | Calling `list(stream)` or `readlines()` and OOMing on a 20 GB file |
| Bounded deduplication | `OrderedDict` / `collections.deque` sliding state | Keeping an unbounded `seen` set that leaks memory across days |
| Interval and session logic | Sorting by `(entity, ts)`, half-open `[start, end)` bounds | Assuming input arrives sorted or misclassifying touching boundaries |
| Defensive JSONL/CSV parsing | Schema validation, type coercion, dead-letter quarantine | Letting one malformed row abort an entire batch or silently dropping it |
| Deterministic ordering | Multi-key sort tuples, stable tie-breakers, `heapq` top-K | Relying on arbitrary dict/set iteration order or unstable ties |
| Idempotent sinks | Content-derived keys (SHA-256) and upsert semantics | Blind append writes that double-count rows when a batch retries |

## Standard-Library Toolkit

Know these modules cold before a live screen:

- [`itertools`](https://docs.python.org/3/library/itertools.html): `islice` for constant-memory chunking, `groupby` (only on pre-sorted input), `chain` for streaming multiple sources.
- [`collections`](https://docs.python.org/3/library/collections.html): `OrderedDict` for LRU/FIFO bounded dedup caches, `defaultdict`, `Counter`, `deque(maxlen=...)`.
- [`heapq`](https://docs.python.org/3/library/heapq.html): `nlargest` / `nsmallest` for `O(n log k)` top-K without sorting the full stream, `heapq.merge` for k-way merge of pre-sorted files.
- [`csv`](https://docs.python.org/3/library/csv.html) and [`json`](https://docs.python.org/3/library/json.html): streaming `DictReader`, line-by-line JSONL parsing with explicit `json.JSONDecodeError` handling.
- [`hashlib`](https://docs.python.org/3/library/hashlib.html) and [`decimal`](https://docs.python.org/3/library/decimal.html): deterministic SHA-256 idempotency keys and exact currency arithmetic (never `float` for money).

## Executable Python Examples

Every script below uses only the Python 3.9+ standard library (CI tested on Python 3.12), demonstrates a real production failure mode, compares the naive implementation against the fixed implementation, and verifies exact invariants with assertions. Run all of them from the repository root with `make test-python` (or `make test`).

1. [examples/01_streaming_chunk_dedup.py](examples/01_streaming_chunk_dedup.py): Constant-memory generator chunking with a bounded FIFO deduplication window that handles out-of-order replays while keeping `O(window_size)` memory, contrasted with naive full-stream buffering.
2. [examples/02_interval_merge_and_sessionization.py](examples/02_interval_merge_and_sessionization.py): User event sessionization with a 30-minute inactivity timeout plus half-open `[start, end)` vs inclusive `[start, end]` interval merging on unsorted inputs with boundary-touching windows.
3. [examples/03_idempotent_jsonl_pipeline.py](examples/03_idempotent_jsonl_pipeline.py): Dirty JSONL ingestion with malformed-record quarantine (dead-letter queue), strict type coercion, deterministic SHA-256 idempotency keys, and retry-safe upsert proving replaying a batch twice produces zero duplicates.

## Pre-Submission Checklist

Before finishing a Python coding round, verify five edges out loud:

1. **Empty and single-element inputs:** Does the function handle `[]`, `iter([])`, and 1-row inputs without `IndexError` or `StopIteration`?
2. **Memory ceiling:** If the input has 100M rows instead of 100, what is the peak resident state?
3. **Dirty records:** What happens on missing keys, `None`, empty strings, negative amounts, or malformed JSON?
4. **Input order:** Did you assume timestamps arrive sorted, or do you sort/window explicitly?
5. **Replay safety:** If the caller runs your pipeline twice on the same batch, do metrics stay identical?
