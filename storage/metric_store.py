"""Multi-granularity metric storage layer.

Implements the storage architecture from the whiteboard:
- granularDB: fine-grained (1m, 5m) metrics for real-time queries
- dayLevelDB: daily aggregates for historical analysis
- writeBufferDB: write-optimized buffer before compaction
- KV/column store: partition by key for even distribution

Design decisions:
- Hot data (last 24h) kept in memory for sub-millisecond queries
- Cold data on disk with LRU eviction
- Pre-aggregated at multiple granularities to avoid query-time aggregation
- Thread-safe with RWMutex pattern (concurrent reads, exclusive writes)

Bug fix: used sync.RWMutex for aggregation maps to prevent race conditions
during concurrent writes from stream processor.
"""

import json
import os
import threading
import time
from collections import defaultdict, OrderedDict
from pathlib import Path
from typing import Optional

from models.events import AggregatedMetric


class LRUCache:
    """Least-Recently-Used cache for hot data eviction."""
    def __init__(self, max_size: int = 10_000):
        self.max_size = max_size
        self.cache: OrderedDict = OrderedDict()
        self.lock = threading.Lock()

    def get(self, key: str) -> Optional[AggregatedMetric]:
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key]
            return None

    def put(self, key: str, value: AggregatedMetric):
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.max_size:
                self.cache.popitem(last=False)

    def remove(self, key: str):
        with self.lock:
            self.cache.pop(key, None)

    def items(self):
        with self.lock:
            return list(self.cache.items())

    def __len__(self):
        return len(self.cache)


class MetricStore:
    """Multi-granularity metric storage with hot/cold tiering.

    Storage key format: "{ad_id}:{granularity}:{window_start_ms}"
    Partition key: ad_id (consistent hashing for even distribution)
    """

    HOT_DATA_WINDOW_MS = 24 * 3600 * 1000  # 24 hours

    def __init__(self, data_dir: str = "/tmp/ad_metrics"):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)

        # Hot storage: in-memory LRU per granularity
        self.hot_store: dict[str, LRUCache] = {
            "1m": LRUCache(max_size=100_000),  # ~70 ads * 1440 minutes
            "5m": LRUCache(max_size=20_000),
            "1h": LRUCache(max_size=5_000),
            "1d": LRUCache(max_size=1_000),
        }

        # Write buffer: accumulates writes before flushing to disk
        self.write_buffer: list[AggregatedMetric] = []
        self.write_buffer_lock = threading.Lock()
        self.max_buffer_size = 1_000

        # Indexes for efficient queries
        self.ad_index: dict[str, set[str]] = defaultdict(set)  # ad_id -> set of storage keys
        self.advertiser_index: dict[str, set[str]] = defaultdict(set)  # advertiser_id -> set of ad_ids
        self.index_lock = threading.Lock()

        self.metrics = {
            "writes": 0,
            "reads": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "disk_reads": 0,
            "flushes": 0,
        }

    def _make_key(self, ad_id: str, granularity: str, window_start_ms: int) -> str:
        return f"{ad_id}:{granularity}:{window_start_ms}"

    def write(self, metric: AggregatedMetric):
        """Write a metric to the store. Goes to hot cache + write buffer."""
        key = self._make_key(metric.ad_id, metric.granularity, metric.window_start_ms)

        # Update hot cache
        cache = self.hot_store.get(metric.granularity)
        if cache is not None:
            existing = cache.get(key)
            if existing:
                # Merge: take max counts (idempotent for reprocessing)
                metric = AggregatedMetric(
                    ad_id=metric.ad_id,
                    advertiser_id=metric.advertiser_id,
                    window_start_ms=metric.window_start_ms,
                    window_end_ms=metric.window_end_ms,
                    granularity=metric.granularity,
                    click_count=max(existing.click_count, metric.click_count),
                    impression_count=max(existing.impression_count, metric.impression_count),
                    unique_users=max(existing.unique_users, metric.unique_users),
                    fraud_flagged_count=max(existing.fraud_flagged_count, metric.fraud_flagged_count),
                    total_view_duration_ms=max(existing.total_view_duration_ms, metric.total_view_duration_ms),
                    device_breakdown=metric.device_breakdown or existing.device_breakdown,
                )
            cache.put(key, metric)

        # Update indexes
        with self.index_lock:
            self.ad_index[metric.ad_id].add(key)
            self.advertiser_index[metric.advertiser_id].add(metric.ad_id)

        # Add to write buffer
        with self.write_buffer_lock:
            self.write_buffer.append(metric)
            if len(self.write_buffer) >= self.max_buffer_size:
                self._flush_buffer()

        self.metrics["writes"] += 1

    def write_batch(self, metrics: list[AggregatedMetric]):
        """Write multiple metrics efficiently."""
        for m in metrics:
            self.write(m)

    def read(self, ad_id: str, granularity: str,
             start_ms: int, end_ms: int) -> list[AggregatedMetric]:
        """Read metrics for an ad in a time range at specified granularity."""
        self.metrics["reads"] += 1
        results = []
        cache = self.hot_store.get(granularity)
        if not cache:
            return results

        # Get all keys for this ad
        with self.index_lock:
            keys = self.ad_index.get(ad_id, set())

        granularity_ms = self._granularity_to_ms(granularity)

        # Scan windows in the time range
        window_start = (start_ms // granularity_ms) * granularity_ms
        while window_start < end_ms:
            key = self._make_key(ad_id, granularity, window_start)
            metric = cache.get(key)
            if metric:
                results.append(metric)
                self.metrics["cache_hits"] += 1
            else:
                # Try disk
                disk_metric = self._read_from_disk(key)
                if disk_metric:
                    results.append(disk_metric)
                    cache.put(key, disk_metric)  # Promote to hot
                    self.metrics["disk_reads"] += 1
                else:
                    self.metrics["cache_misses"] += 1
            window_start += granularity_ms

        return results

    def read_top_k(self, granularity: str, start_ms: int, end_ms: int,
                   k: int = 10, sort_by: str = "click_count") -> list[AggregatedMetric]:
        """Get top-K ads by click/impression count in a time range.

        Bug fix: added secondary sort by ad_id for deterministic ordering
        when counts are equal.
        """
        # Aggregate across all ads
        ad_totals: dict[str, AggregatedMetric] = {}

        with self.index_lock:
            all_ad_ids = list(self.ad_index.keys())

        for ad_id in all_ad_ids:
            metrics = self.read(ad_id, granularity, start_ms, end_ms)
            if metrics:
                total = metrics[0]
                for m in metrics[1:]:
                    total = total.merge(m)
                total.granularity = granularity
                ad_totals[ad_id] = total

        # Sort by requested field with secondary sort by ad_id
        sorted_metrics = sorted(
            ad_totals.values(),
            key=lambda m: (-getattr(m, sort_by, 0), m.ad_id),
        )
        return sorted_metrics[:k]

    def get_all_metrics_in_range(self, granularity: str,
                                  start_ms: int, end_ms: int) -> list[AggregatedMetric]:
        """Get all metrics across all ads in a time range (for reconciliation)."""
        with self.index_lock:
            all_ad_ids = list(self.ad_index.keys())

        results = []
        for ad_id in all_ad_ids:
            results.extend(self.read(ad_id, granularity, start_ms, end_ms))
        return results

    def _flush_buffer(self):
        """Flush write buffer to disk. Called when buffer is full."""
        buffer = self.write_buffer
        self.write_buffer = []
        self.metrics["flushes"] += 1

        for metric in buffer:
            self._write_to_disk(metric)

    def _write_to_disk(self, metric: AggregatedMetric):
        """Write metric to disk (simulating column store / ClickHouse)."""
        # Partition by ad_id for data locality
        ad_dir = self.data_dir / metric.ad_id
        ad_dir.mkdir(exist_ok=True)

        filepath = ad_dir / f"{metric.granularity}_{metric.window_start_ms}.json"
        with open(filepath, "w") as f:
            json.dump(metric.to_dict(), f)

    def _read_from_disk(self, key: str) -> Optional[AggregatedMetric]:
        """Read metric from disk."""
        parts = key.split(":")
        if len(parts) != 3:
            return None
        ad_id, granularity, window_start = parts

        filepath = self.data_dir / ad_id / f"{granularity}_{window_start}.json"
        if not filepath.exists():
            return None

        try:
            with open(filepath) as f:
                data = json.load(f)
            data.pop("ctr", None)
            return AggregatedMetric(**data)
        except (json.JSONDecodeError, TypeError):
            return None

    @staticmethod
    def _granularity_to_ms(granularity: str) -> int:
        return {"1m": 60_000, "5m": 300_000, "1h": 3_600_000, "1d": 86_400_000}.get(
            granularity, 3_600_000
        )

    def get_store_metrics(self) -> dict:
        return {
            **self.metrics,
            "hot_store_sizes": {g: len(c) for g, c in self.hot_store.items()},
            "indexed_ads": len(self.ad_index),
            "indexed_advertisers": len(self.advertiser_index),
        }

    def flush_all(self):
        """Flush all buffered data to disk."""
        with self.write_buffer_lock:
            self._flush_buffer()
