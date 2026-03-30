"""Bloom filter for event deduplication.

At-least-once delivery from Kafka means duplicate events can arrive.
For ad click counting (which is a billing concern), we need to deduplicate.

This bloom filter provides O(1) probabilistic membership testing with
configurable false positive rate. False positives mean we drop a valid
event (under-count), which is safer than false negatives (over-count)
for billing.
"""

import hashlib
import math
from typing import Optional


class BloomFilter:
    def __init__(self, expected_items: int = 1_000_000, fp_rate: float = 0.01):
        """Initialize bloom filter.

        Args:
            expected_items: Expected number of unique items (default 1M)
            fp_rate: Acceptable false positive rate (default 1%)
        """
        self.expected_items = expected_items
        self.fp_rate = fp_rate
        # Optimal bit array size: m = -n*ln(p) / (ln(2))^2
        self.size = self._optimal_size(expected_items, fp_rate)
        # Optimal hash count: k = (m/n) * ln(2)
        self.hash_count = self._optimal_hash_count(self.size, expected_items)
        self.bit_array = bytearray(self.size // 8 + 1)
        self.count = 0

    @staticmethod
    def _optimal_size(n: int, p: float) -> int:
        m = -(n * math.log(p)) / (math.log(2) ** 2)
        return int(m)

    @staticmethod
    def _optimal_hash_count(m: int, n: int) -> int:
        k = (m / n) * math.log(2)
        return max(1, int(k))

    def _get_hashes(self, item: str) -> list[int]:
        """Generate k hash positions using double hashing technique.
        h(i) = (h1 + i*h2) mod m — avoids computing k independent hashes."""
        h1 = int(hashlib.md5(item.encode()).hexdigest(), 16)
        h2 = int(hashlib.sha1(item.encode()).hexdigest(), 16)
        return [(h1 + i * h2) % self.size for i in range(self.hash_count)]

    def _set_bit(self, pos: int):
        byte_idx = pos // 8
        bit_idx = pos % 8
        self.bit_array[byte_idx] |= (1 << bit_idx)

    def _get_bit(self, pos: int) -> bool:
        byte_idx = pos // 8
        bit_idx = pos % 8
        return bool(self.bit_array[byte_idx] & (1 << bit_idx))

    def add(self, item: str) -> bool:
        """Add item to the filter. Returns True if item was already present (probable)."""
        hashes = self._get_hashes(item)
        was_present = all(self._get_bit(h) for h in hashes)
        for h in hashes:
            self._set_bit(h)
        if not was_present:
            self.count += 1
        return was_present

    def contains(self, item: str) -> bool:
        """Check if item might be in the filter.
        False -> definitely not present.
        True -> probably present (with fp_rate probability of being wrong)."""
        return all(self._get_bit(h) for h in self._get_hashes(item))

    def add_if_absent(self, item: str) -> bool:
        """Add item only if not already present. Returns True if item is new."""
        if self.contains(item):
            return False
        self.add(item)
        return True
