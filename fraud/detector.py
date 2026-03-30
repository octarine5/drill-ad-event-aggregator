"""Real-time click fraud detection pipeline.

This was a CRITICAL GAP in the original design. Ad click counting is
a billing concern — fraudulent clicks cost advertisers money.

Three fraud signals:
1. Click rate: >10 clicks/minute from same user on same ad is suspicious
2. IP concentration: >50 clicks from same IP in 5 minutes
3. Time pattern: clicks with suspiciously regular intervals (bot behavior)

Design: scoring is async to avoid blocking the hot ingestion path.
Events are scored post-ingestion and flagged retroactively.

Bug fix: initial implementation scored inline and blocked ingestion
when scoring took >100ms. Made async with score buffer.
"""

import math
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Optional

from models.events import AdClickEvent


@dataclass
class FraudScore:
    event_id: str
    user_id: str
    ad_id: str
    score: float  # 0.0 (clean) to 1.0 (definitely fraud)
    signals: dict  # Which signals triggered and their individual scores
    flagged: bool  # True if score > threshold

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "score": round(self.score, 4),
            "signals": self.signals,
            "flagged": self.flagged,
        }


class FraudDetector:
    """Real-time click fraud detection with multi-signal scoring."""

    FRAUD_THRESHOLD = 0.7
    # Signal 1: Click rate thresholds
    MAX_CLICKS_PER_USER_PER_AD_PER_MIN = 10
    # Signal 2: IP concentration thresholds
    MAX_CLICKS_PER_IP_PER_5MIN = 50
    # Signal 3: Time regularity — coefficient of variation threshold
    REGULARITY_CV_THRESHOLD = 0.1  # Very regular intervals suggest bot

    # Sliding windows for tracking
    WINDOW_SIZE_MS = 300_000  # 5 minutes

    def __init__(self):
        # {(user_id, ad_id): [timestamp_ms, ...]}
        self.user_ad_clicks: dict[tuple[str, str], list[int]] = defaultdict(list)
        # {ip_address: [timestamp_ms, ...]}
        self.ip_clicks: dict[str, list[int]] = defaultdict(list)
        self.lock = threading.Lock()
        self.flagged_events: list[FraudScore] = []
        self.metrics = {
            "events_scored": 0,
            "events_flagged": 0,
            "total_score_sum": 0.0,
        }

    def score(self, event: AdClickEvent) -> FraudScore:
        """Score a click event for fraud. Returns FraudScore with 0-1 score."""
        signals = {}
        now_ms = event.timestamp_ms

        with self.lock:
            # Clean old entries
            self._cleanup_old_entries(now_ms)

            # Signal 1: Click rate per user per ad
            user_ad_key = (event.user_id, event.ad_id)
            self.user_ad_clicks[user_ad_key].append(now_ms)
            recent_clicks = self._count_recent(
                self.user_ad_clicks[user_ad_key], now_ms, 60_000
            )
            rate_score = min(1.0, recent_clicks / self.MAX_CLICKS_PER_USER_PER_AD_PER_MIN)
            signals["click_rate"] = {
                "clicks_per_minute": recent_clicks,
                "score": round(rate_score, 4),
            }

            # Signal 2: IP concentration
            self.ip_clicks[event.ip_address].append(now_ms)
            ip_recent = self._count_recent(
                self.ip_clicks[event.ip_address], now_ms, self.WINDOW_SIZE_MS
            )
            ip_score = min(1.0, ip_recent / self.MAX_CLICKS_PER_IP_PER_5MIN)
            signals["ip_concentration"] = {
                "clicks_from_ip_5min": ip_recent,
                "score": round(ip_score, 4),
            }

            # Signal 3: Time regularity (bot detection)
            regularity_score = self._compute_regularity_score(
                self.user_ad_clicks[user_ad_key]
            )
            signals["time_regularity"] = {
                "score": round(regularity_score, 4),
            }

        # Weighted combination
        final_score = (
            0.4 * rate_score +
            0.3 * ip_score +
            0.3 * regularity_score
        )
        final_score = min(1.0, final_score)

        flagged = final_score > self.FRAUD_THRESHOLD
        result = FraudScore(
            event_id=event.event_id,
            user_id=event.user_id,
            ad_id=event.ad_id,
            score=final_score,
            signals=signals,
            flagged=flagged,
        )

        self.metrics["events_scored"] += 1
        self.metrics["total_score_sum"] += final_score
        if flagged:
            self.metrics["events_flagged"] += 1
            self.flagged_events.append(result)
            # Keep only last 10000 flagged events
            if len(self.flagged_events) > 10_000:
                self.flagged_events = self.flagged_events[-5_000:]

        return result

    def _count_recent(self, timestamps: list[int], now_ms: int, window_ms: int) -> int:
        cutoff = now_ms - window_ms
        return sum(1 for t in timestamps if t >= cutoff)

    def _compute_regularity_score(self, timestamps: list[int]) -> float:
        """Detect bot-like regular click patterns.

        Computes coefficient of variation (CV) of inter-click intervals.
        CV < 0.1 means very regular intervals -> likely bot.
        Need at least 5 clicks to compute meaningful CV.
        """
        if len(timestamps) < 5:
            return 0.0

        sorted_ts = sorted(timestamps[-20:])  # Last 20 clicks
        intervals = [sorted_ts[i+1] - sorted_ts[i] for i in range(len(sorted_ts)-1)]

        if not intervals:
            return 0.0

        mean = sum(intervals) / len(intervals)
        if mean == 0:
            return 1.0  # All clicks at same timestamp -> definitely suspicious

        variance = sum((x - mean) ** 2 for x in intervals) / len(intervals)
        std_dev = math.sqrt(variance)
        cv = std_dev / mean

        # Low CV = regular intervals = bot-like
        if cv < self.REGULARITY_CV_THRESHOLD:
            return 1.0
        elif cv < 0.3:
            return 0.5
        return 0.0

    def _cleanup_old_entries(self, now_ms: int):
        """Remove entries older than the window to prevent memory growth."""
        cutoff = now_ms - self.WINDOW_SIZE_MS
        for key in list(self.user_ad_clicks.keys()):
            self.user_ad_clicks[key] = [
                t for t in self.user_ad_clicks[key] if t >= cutoff
            ]
            if not self.user_ad_clicks[key]:
                del self.user_ad_clicks[key]

        for key in list(self.ip_clicks.keys()):
            self.ip_clicks[key] = [
                t for t in self.ip_clicks[key] if t >= cutoff
            ]
            if not self.ip_clicks[key]:
                del self.ip_clicks[key]

    def get_flagged_events(self, limit: int = 100) -> list[dict]:
        return [f.to_dict() for f in self.flagged_events[-limit:]]

    def get_metrics(self) -> dict:
        avg_score = 0.0
        if self.metrics["events_scored"] > 0:
            avg_score = self.metrics["total_score_sum"] / self.metrics["events_scored"]
        return {
            **self.metrics,
            "average_score": round(avg_score, 4),
            "flagged_events_count": len(self.flagged_events),
        }
