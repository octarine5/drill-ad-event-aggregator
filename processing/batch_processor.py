"""Batch processing path — hourly and daily rollup aggregation.

Implements the batch path from the whiteboard:
log files -> aggregation (5 min cadence) -> batch files -> spark/hadoop -> dayLevelDB

Key design decisions:
- Batch re-aggregates from raw events (source of truth)
- Stream results are "best effort fast", batch results correct them
- Reconciliation compares stream vs batch, alerts on >0.1% divergence

This solves the "no overlap counter" challenge by using event_timestamp
(not processing_timestamp) for window assignment, avoiding double-counting
events that span time boundaries.
"""

import json
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Optional

from models.events import AdClickEvent, AdImpressionEvent, AggregatedMetric


@dataclass
class ReconciliationResult:
    ad_id: str
    window_start_ms: int
    granularity: str
    stream_count: int
    batch_count: int
    divergence_pct: float
    needs_correction: bool

    def to_dict(self) -> dict:
        return {
            "ad_id": self.ad_id,
            "window_start_ms": self.window_start_ms,
            "granularity": self.granularity,
            "stream_count": self.stream_count,
            "batch_count": self.batch_count,
            "divergence_pct": round(self.divergence_pct, 4),
            "needs_correction": self.needs_correction,
        }


class BatchProcessor:
    """Batch aggregation engine for hourly and daily rollups.

    Re-processes raw events to produce authoritative aggregated metrics.
    These override stream-computed metrics when divergence is detected.
    """

    DIVERGENCE_THRESHOLD = 0.001  # 0.1% — alert if stream vs batch differ more

    def __init__(self):
        self.metrics = {
            "batches_processed": 0,
            "events_aggregated": 0,
            "reconciliations_run": 0,
            "corrections_applied": 0,
        }

    def aggregate_events(self, events: list[dict], granularity: str = "1h") -> list[AggregatedMetric]:
        """Aggregate raw events into metrics at the specified granularity.

        Granularity options: "5m", "1h", "1d"
        Uses event_timestamp for window assignment (not processing time).
        Bug fix: previously used processing_timestamp which double-counted
        events spanning midnight.
        """
        window_ms = self._granularity_to_ms(granularity)
        # {(ad_id, window_start): WindowAccumulator}
        accumulators: dict[tuple[str, int], dict] = defaultdict(lambda: {
            "ad_id": "",
            "advertiser_id": "",
            "click_count": 0,
            "impression_count": 0,
            "unique_users": set(),
            "fraud_flagged": 0,
            "device_counts": defaultdict(int),
            "total_view_duration_ms": 0,
        })

        for event_data in events:
            event_type = event_data.get("event_type", "click")
            timestamp_ms = event_data.get("timestamp_ms", 0)
            ad_id = event_data.get("ad_id", "")
            if not ad_id or timestamp_ms <= 0:
                continue

            window_start = (timestamp_ms // window_ms) * window_ms
            key = (ad_id, window_start)
            acc = accumulators[key]
            acc["ad_id"] = ad_id
            acc["advertiser_id"] = event_data.get("advertiser_id", "")

            if event_type == "click":
                acc["click_count"] += 1
            elif event_type == "impression":
                acc["impression_count"] += 1
                acc["total_view_duration_ms"] += event_data.get("view_duration_ms", 0)

            acc["unique_users"].add(event_data.get("user_id", ""))
            acc["device_counts"][event_data.get("device_type", "unknown")] += 1
            self.metrics["events_aggregated"] += 1

        # Convert accumulators to AggregatedMetric
        results = []
        for (ad_id, window_start), acc in accumulators.items():
            metric = AggregatedMetric(
                ad_id=ad_id,
                advertiser_id=acc["advertiser_id"],
                window_start_ms=window_start,
                window_end_ms=window_start + window_ms,
                granularity=granularity,
                click_count=acc["click_count"],
                impression_count=acc["impression_count"],
                unique_users=len(acc["unique_users"]),
                fraud_flagged_count=acc["fraud_flagged"],
                total_view_duration_ms=acc["total_view_duration_ms"],
                device_breakdown=dict(acc["device_counts"]),
            )
            results.append(metric)

        self.metrics["batches_processed"] += 1
        return results

    def reconcile(self, stream_metrics: list[AggregatedMetric],
                  batch_metrics: list[AggregatedMetric]) -> list[ReconciliationResult]:
        """Compare stream vs batch aggregation results.

        Batch is source of truth. If divergence exceeds threshold, flag
        for correction. Returns list of reconciliation results.
        """
        # Index batch metrics by (ad_id, window_start, granularity)
        batch_index: dict[tuple, AggregatedMetric] = {}
        for m in batch_metrics:
            key = (m.ad_id, m.window_start_ms, m.granularity)
            batch_index[key] = m

        results = []
        for stream_m in stream_metrics:
            key = (stream_m.ad_id, stream_m.window_start_ms, stream_m.granularity)
            batch_m = batch_index.get(key)

            if not batch_m:
                # Stream has data that batch doesn't — suspicious
                results.append(ReconciliationResult(
                    ad_id=stream_m.ad_id,
                    window_start_ms=stream_m.window_start_ms,
                    granularity=stream_m.granularity,
                    stream_count=stream_m.click_count,
                    batch_count=0,
                    divergence_pct=1.0,
                    needs_correction=True,
                ))
                continue

            # Compare click counts
            total = max(batch_m.click_count, 1)
            divergence = abs(stream_m.click_count - batch_m.click_count) / total

            results.append(ReconciliationResult(
                ad_id=stream_m.ad_id,
                window_start_ms=stream_m.window_start_ms,
                granularity=stream_m.granularity,
                stream_count=stream_m.click_count,
                batch_count=batch_m.click_count,
                divergence_pct=divergence,
                needs_correction=divergence > self.DIVERGENCE_THRESHOLD,
            ))

        self.metrics["reconciliations_run"] += 1
        self.metrics["corrections_applied"] += sum(1 for r in results if r.needs_correction)
        return results

    def rollup(self, fine_metrics: list[AggregatedMetric],
               target_granularity: str) -> list[AggregatedMetric]:
        """Roll up fine-grained metrics to coarser granularity.
        e.g., 1m -> 5m, 5m -> 1h, 1h -> 1d"""
        target_ms = self._granularity_to_ms(target_granularity)
        accumulators: dict[tuple[str, int], AggregatedMetric] = {}

        for m in fine_metrics:
            target_window_start = (m.window_start_ms // target_ms) * target_ms
            key = (m.ad_id, target_window_start)

            if key not in accumulators:
                accumulators[key] = AggregatedMetric(
                    ad_id=m.ad_id,
                    advertiser_id=m.advertiser_id,
                    window_start_ms=target_window_start,
                    window_end_ms=target_window_start + target_ms,
                    granularity=target_granularity,
                )

            acc = accumulators[key]
            acc.click_count += m.click_count
            acc.impression_count += m.impression_count
            acc.unique_users += m.unique_users  # Approximation: may over-count
            acc.fraud_flagged_count += m.fraud_flagged_count
            acc.total_view_duration_ms += m.total_view_duration_ms

        return list(accumulators.values())

    @staticmethod
    def _granularity_to_ms(granularity: str) -> int:
        mapping = {
            "1m": 60_000,
            "5m": 300_000,
            "1h": 3_600_000,
            "1d": 86_400_000,
        }
        return mapping.get(granularity, 3_600_000)

    def get_metrics(self) -> dict:
        return self.metrics.copy()
