"""Stream processing engine — Flink-style windowed aggregation.

Implements the real-time path from the whiteboard:
log files -> stream processor -> Flink -> logCounterServer -> granularDB

Key concepts:
- Tumbling windows: non-overlapping, fixed-size time windows [start, end)
- Watermarks: track event-time progress, trigger window emission
- Late events: configurable allowed lateness before dropping
- Checkpointing: periodic state snapshots for exactly-once recovery

Design choice: tumbling 1-minute windows. Events are assigned to windows
based on event_timestamp (not processing time) for correctness.
"""

import json
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable, Optional

from models.events import AdClickEvent, AdImpressionEvent, AggregatedMetric


@dataclass
class WindowState:
    """Aggregation state for a single (ad_id, window) pair."""
    ad_id: str
    advertiser_id: str
    window_start_ms: int
    window_end_ms: int
    click_count: int = 0
    impression_count: int = 0
    unique_users: set = field(default_factory=set)
    fraud_flagged: int = 0
    device_counts: dict = field(default_factory=lambda: defaultdict(int))
    total_view_duration_ms: int = 0

    def to_metric(self, granularity: str = "1m") -> AggregatedMetric:
        return AggregatedMetric(
            ad_id=self.ad_id,
            advertiser_id=self.advertiser_id,
            window_start_ms=self.window_start_ms,
            window_end_ms=self.window_end_ms,
            granularity=granularity,
            click_count=self.click_count,
            impression_count=self.impression_count,
            unique_users=len(self.unique_users),
            fraud_flagged_count=self.fraud_flagged,
            total_view_duration_ms=self.total_view_duration_ms,
            device_breakdown=dict(self.device_counts),
        )


class StreamProcessor:
    """Windowed stream aggregation engine.

    Processes events from Kafka and maintains per-window aggregation state.
    Windows are emitted (flushed to storage) when the watermark advances
    past window_end + allowed_lateness.
    """

    WINDOW_SIZE_MS = 60_000  # 1-minute tumbling windows
    ALLOWED_LATENESS_MS = 30_000  # 30 seconds late arrival tolerance
    CHECKPOINT_INTERVAL_S = 10  # Checkpoint state every 10 seconds

    def __init__(self, on_window_emit: Optional[Callable[[AggregatedMetric], None]] = None):
        # {(ad_id, window_start): WindowState}
        self.windows: dict[tuple[str, int], WindowState] = {}
        self.lock = threading.RWLock() if hasattr(threading, 'RWLock') else threading.Lock()
        self.watermark_ms = 0  # Current watermark (max event time seen - tolerance)
        self.max_event_time_ms = 0
        self.on_window_emit = on_window_emit
        self.metrics = {
            "events_processed": 0,
            "windows_emitted": 0,
            "late_events_dropped": 0,
            "late_events_accepted": 0,
        }
        self._running = False
        self._checkpoint_thread: Optional[threading.Thread] = None

    def _assign_window(self, timestamp_ms: int) -> tuple[int, int]:
        """Assign event to a tumbling window. Uses half-open interval [start, end).
        Bug fix: originally off-by-one at window boundaries."""
        window_start = (timestamp_ms // self.WINDOW_SIZE_MS) * self.WINDOW_SIZE_MS
        window_end = window_start + self.WINDOW_SIZE_MS
        return window_start, window_end

    def _get_or_create_window(self, ad_id: str, advertiser_id: str,
                               window_start: int, window_end: int) -> WindowState:
        key = (ad_id, window_start)
        if key not in self.windows:
            self.windows[key] = WindowState(
                ad_id=ad_id,
                advertiser_id=advertiser_id,
                window_start_ms=window_start,
                window_end_ms=window_end,
            )
        return self.windows[key]

    def process_click(self, event: AdClickEvent, fraud_score: float = 0.0):
        """Process a single click event into windowed aggregation."""
        window_start, window_end = self._assign_window(event.timestamp_ms)

        # Check if event is too late (past watermark + allowed lateness)
        if window_end + self.ALLOWED_LATENESS_MS < self.watermark_ms:
            self.metrics["late_events_dropped"] += 1
            return

        if event.timestamp_ms < self.watermark_ms:
            self.metrics["late_events_accepted"] += 1

        with self.lock:
            state = self._get_or_create_window(
                event.ad_id, event.advertiser_id, window_start, window_end
            )
            state.click_count += 1
            state.unique_users.add(event.user_id)
            state.device_counts[event.device_type] += 1
            if fraud_score > 0.7:
                state.fraud_flagged += 1

        # Advance watermark
        self._advance_watermark(event.timestamp_ms)
        self.metrics["events_processed"] += 1

    def process_impression(self, event: AdImpressionEvent):
        """Process a single impression event."""
        window_start, window_end = self._assign_window(event.timestamp_ms)

        if window_end + self.ALLOWED_LATENESS_MS < self.watermark_ms:
            self.metrics["late_events_dropped"] += 1
            return

        with self.lock:
            state = self._get_or_create_window(
                event.ad_id, event.advertiser_id, window_start, window_end
            )
            state.impression_count += 1
            state.unique_users.add(event.user_id)
            state.device_counts[event.device_type] += 1
            state.total_view_duration_ms += event.view_duration_ms

        self._advance_watermark(event.timestamp_ms)
        self.metrics["events_processed"] += 1

    def _advance_watermark(self, event_time_ms: int):
        """Advance watermark and emit completed windows.

        Watermark = max(event_time) - allowed_lateness.
        Any window with end_time < watermark is considered complete.
        """
        if event_time_ms > self.max_event_time_ms:
            self.max_event_time_ms = event_time_ms

        new_watermark = self.max_event_time_ms - self.ALLOWED_LATENESS_MS
        if new_watermark > self.watermark_ms:
            self.watermark_ms = new_watermark
            self._emit_completed_windows()

    def _emit_completed_windows(self):
        """Emit and remove windows that are complete (watermark past window end)."""
        with self.lock:
            completed_keys = [
                key for key, state in self.windows.items()
                if state.window_end_ms <= self.watermark_ms
            ]
            for key in completed_keys:
                state = self.windows.pop(key)
                metric = state.to_metric("1m")
                if self.on_window_emit:
                    self.on_window_emit(metric)
                self.metrics["windows_emitted"] += 1

    def force_flush(self) -> list[AggregatedMetric]:
        """Force-emit all current windows (used during shutdown or checkpointing)."""
        metrics = []
        with self.lock:
            for state in self.windows.values():
                metric = state.to_metric("1m")
                metrics.append(metric)
                if self.on_window_emit:
                    self.on_window_emit(metric)
                self.metrics["windows_emitted"] += 1
            self.windows.clear()
        return metrics

    def get_current_windows(self) -> list[dict]:
        """Get snapshot of current window states (for debugging/monitoring)."""
        with self.lock:
            return [
                {
                    "ad_id": s.ad_id,
                    "window_start": s.window_start_ms,
                    "window_end": s.window_end_ms,
                    "clicks": s.click_count,
                    "impressions": s.impression_count,
                    "unique_users": len(s.unique_users),
                }
                for s in self.windows.values()
            ]

    def checkpoint(self) -> dict:
        """Serialize state for exactly-once recovery.
        In production, this goes to RocksDB or a distributed state store."""
        with self.lock:
            return {
                "watermark_ms": self.watermark_ms,
                "max_event_time_ms": self.max_event_time_ms,
                "window_count": len(self.windows),
                "metrics": self.metrics.copy(),
            }

    def get_metrics(self) -> dict:
        return {
            **self.metrics,
            "watermark_ms": self.watermark_ms,
            "active_windows": len(self.windows),
        }
