#!/usr/bin/env python3
"""01. Mathematical invariant proof for Spark skew salting.

Simulates hash-partitioned join execution (like Spark's Exchange hashpartitioning
feeding SortMergeJoin) on a heavily skewed fact table (1 hot merchant accounts for
80% of 10,000 orders) joined against a small merchant dimension table.

Proves three production facts with exact assertions:
1. Unsalted hash join: 100% accurate results, but 1 straggler partition receives
   > 80% of all fact rows (skew ratio > 12x vs average).
2. Broken salting (salting BOTH sides independently without replicating the
   dimension): silently drops ~(N - 1) / N of rows (~87.5% for N = 8) and
   corrupts total revenue.
3. Correct salting (salt fact key with 0..N-1, replicate dimension N times with
   0..N-1): preserves 100% exact join row count and 100% exact revenue totals
   while reducing peak partition load by ~Nx.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import hashlib


@dataclass(frozen=True)
class OrderFact:
    order_id: int
    merchant_id: str
    amount_cents: int


@dataclass(frozen=True)
class MerchantDim:
    merchant_id: str
    tier: str


def stable_partition(key: str, num_partitions: int) -> int:
    """Deterministic partition hash (analogous to Spark Murmur3 hashpartitioning)."""
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % num_partitions


def deterministic_salt(order_id: int, salt_buckets: int) -> int:
    """Deterministic uniform bucket assignment in [0, salt_buckets).

    Deterministic hash/modulo salting beats non-deterministic rand() on Spark
    task retries because re-running a failed map task maps each row to the exact
    same salt bucket instead of duplicating or dropping join matches.
    """
    return order_id % salt_buckets


def build_skewed_dataset(
    total_orders: int = 10_000,
    hot_share: float = 0.80,
    num_normal_merchants: int = 200,
) -> tuple[list[OrderFact], list[MerchantDim]]:
    hot_count = int(total_orders * hot_share)
    orders: list[OrderFact] = []
    for oid in range(total_orders):
        if oid < hot_count:
            merchant_id = "m_hot_000"
            amount_cents = 1500
        else:
            merchant_id = f"m_{(oid % num_normal_merchants) + 1:03d}"
            amount_cents = 2500
        orders.append(OrderFact(order_id=oid, merchant_id=merchant_id, amount_cents=amount_cents))

    merchants = [MerchantDim("m_hot_000", "enterprise")] + [
        MerchantDim(f"m_{i:03d}", "growth" if i % 2 == 0 else "starter")
        for i in range(1, num_normal_merchants + 1)
    ]
    return orders, merchants


def hash_join(
    fact_pairs: list[tuple[str, OrderFact]],
    dim_pairs: list[tuple[str, MerchantDim]],
    num_partitions: int,
) -> tuple[dict[str, int], int, list[int]]:
    """Simulate a Spark SortMergeJoin / hash-partitioned join across partitions.

    Returns:
      - revenue_by_tier: exact cents summed per merchant tier
      - joined_row_count: total output rows
      - fact_partition_loads: number of fact rows routed to each reduce partition
    """
    fact_parts: list[list[tuple[str, OrderFact]]] = [[] for _ in range(num_partitions)]
    dim_parts: list[dict[str, list[MerchantDim]]] = [defaultdict(list) for _ in range(num_partitions)]

    for join_key, order in fact_pairs:
        p = stable_partition(join_key, num_partitions)
        fact_parts[p].append((join_key, order))

    for join_key, merchant in dim_pairs:
        p = stable_partition(join_key, num_partitions)
        dim_parts[p][join_key].append(merchant)

    revenue_by_tier: dict[str, int] = defaultdict(int)
    joined_rows = 0
    for p in range(num_partitions):
        dim_index = dim_parts[p]
        for join_key, order in fact_parts[p]:
            for merchant in dim_index.get(join_key, ()):
                revenue_by_tier[merchant.tier] += order.amount_cents
                joined_rows += 1

    loads = [len(part) for part in fact_parts]
    return dict(revenue_by_tier), joined_rows, loads


def main() -> None:
    num_partitions = 16
    salt_buckets = 8
    orders, merchants = build_skewed_dataset(total_orders=10_000, hot_share=0.80)

    expected_total_rows = len(orders)
    expected_total_revenue = sum(o.amount_cents for o in orders)

    # 1. Unsalted join: exact output, severe partition skew.
    unsalted_fact = [(o.merchant_id, o) for o in orders]
    unsalted_dim = [(m.merchant_id, m) for m in merchants]
    unsalted_rev, unsalted_rows, unsalted_loads = hash_join(
        unsalted_fact, unsalted_dim, num_partitions
    )

    assert unsalted_rows == expected_total_rows
    assert sum(unsalted_rev.values()) == expected_total_revenue
    max_unsalted_load = max(unsalted_loads)
    avg_load = expected_total_rows / num_partitions
    assert max_unsalted_load >= 8_000, (
        f"Expected hot partition to hold >= 8000 rows, got {max_unsalted_load}"
    )
    assert max_unsalted_load / avg_load > 12.0

    # 2. Broken salting: salting BOTH sides independently without replicating dimension.
    #    Roughly (salt_buckets - 1) / salt_buckets = 87.5% of rows fail to match.
    broken_fact = [
        (f"{o.merchant_id}#{deterministic_salt(o.order_id, salt_buckets)}", o)
        for o in orders
    ]
    broken_dim = [
        (f"{m.merchant_id}#{idx % salt_buckets}", m)
        for idx, m in enumerate(merchants)
    ]
    broken_rev, broken_rows, _ = hash_join(broken_fact, broken_dim, num_partitions)
    assert broken_rows < expected_total_rows * 0.20, (
        f"Expected broken salting to silently drop >80% of rows, got {broken_rows}"
    )
    assert sum(broken_rev.values()) < expected_total_revenue * 0.20

    # 3. Correct salting: salt fact with 0..N-1 AND replicate dimension N times (0..N-1).
    salted_fact = [
        (f"{o.merchant_id}#{deterministic_salt(o.order_id, salt_buckets)}", o)
        for o in orders
    ]
    replicated_dim = [
        (f"{m.merchant_id}#{s}", m)
        for m in merchants
        for s in range(salt_buckets)
    ]
    salted_rev, salted_rows, salted_loads = hash_join(
        salted_fact, replicated_dim, num_partitions
    )

    # Exact output invariants: zero dropped rows, zero duplicated rows, identical tier revenue.
    assert salted_rows == expected_total_rows, (
        f"Row count drift: expected {expected_total_rows}, got {salted_rows}"
    )
    assert salted_rev == unsalted_rev, (
        f"Revenue by tier drift: expected {unsalted_rev}, got {salted_rev}"
    )

    # Load reduction: max partition load drops dramatically (~4x-8x depending on hash collisions).
    max_salted_load = max(salted_loads)
    assert max_salted_load < max_unsalted_load / 3.0, (
        f"Expected salting to cut peak load sharply: unsalted={max_unsalted_load}, salted={max_salted_load}"
    )


if __name__ == "__main__":
    main()
