"""Monitoring and observability layer.

Another CRITICAL GAP in the original design. At staff level, you need to
explain how you detect:
- Pipeline lag (events stuck in Kafka, consumers falling behind)
- Data quality issues (null rates, cardinality drift, volume anomalies)
- SLA breaches (data freshness > 5 minutes)
- End-to-end latency (event timestamp -> query-available timestamp)

Metrics exposed in Prometheus-style format for scraping.
"""

import time
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Optional

from ingestion.kafka_simulator import kafka


@dataclass
class LatencyTracker:
    """Tracks end-to-end latency percentiles using a sliding window."""
    window_size: int = 1000
    values: deque = field(default_factory=lambda: deque(maxlen=1000))

    def record(self, latency_ms: float):
        self.values.append(latency_ms)

    def percentile(self, p: float) -> float:
        if not self.values:
            return 0.0
        sorted_vals = sorted(self.values)
        idx = int(len(sorted_vals) * p / 100)
        return sorted_vals[min(idx, len(sorted_vals) - 1)]

    def to_dict(self) -> dict:
        return {
            "count": len(self.values),
            "p50": round(self.percentile(50), 2),
            "p95": round(self.percentile(95), 2),
            "p99": round(self.percentile(99), 2),
            "max": round(max(self.values), 2) if self.values else 0,
        }


class Monitor:
    """Central monitoring hub. Aggregates metrics from all components."""

    DATA_FRESHNESS_SLA_MS = 300_000  # 5 minutes

    def __init__(self):
        self.ingestion_latency = LatencyTracker()
        self.query_latency = LatencyTracker()
        self.processing_latency = LatencyTracker()
        self.start_time = time.time()
        self.alerts: list[dict] = []
        self.lock = threading.Lock()

        # Data quality counters
        self.data_quality = {
            "null_user_id": 0,
            "null_ad_id": 0,
            "future_timestamps": 0,
            "negative_timestamps": 0,
            "invalid_events": 0,
        }

        # Volume tracking (per-minute event counts for anomaly detection)
        self.volume_per_minute: dict[int, int] = defaultdict(int)

        # Component references (set by main app)
        self._components: dict[str, object] = {}

    def register_component(self, name: str, component: object):
        self._components[name] = component

    def record_ingestion_latency(self, event_timestamp_ms: int):
        """Record time from event creation to ingestion acceptance."""
        now_ms = int(time.time() * 1000)
        latency = now_ms - event_timestamp_ms
        self.ingestion_latency.record(latency)

        # Track volume
        minute_bucket = now_ms // 60_000
        self.volume_per_minute[minute_bucket] += 1

    def record_processing_latency(self, event_timestamp_ms: int):
        """Record time from event creation to aggregation completion."""
        now_ms = int(time.time() * 1000)
        latency = now_ms - event_timestamp_ms
        self.processing_latency.record(latency)

    def record_query_latency(self, latency_ms: float):
        self.query_latency.record(latency_ms)

    def record_data_quality_issue(self, issue_type: str):
        if issue_type in self.data_quality:
            self.data_quality[issue_type] += 1

    def check_freshness_sla(self) -> dict:
        """Check if data freshness meets the 5-minute SLA."""
        p99_processing = self.processing_latency.percentile(99)
        sla_met = p99_processing < self.DATA_FRESHNESS_SLA_MS
        return {
            "sla_target_ms": self.DATA_FRESHNESS_SLA_MS,
            "p99_processing_latency_ms": round(p99_processing, 2),
            "sla_met": sla_met,
        }

    def check_kafka_lag(self) -> dict:
        """Check Kafka consumer lag across all topics and consumer groups."""
        lag_info = {}
        for topic_name in kafka.topics:
            for group_id in kafka.consumer_offsets:
                lag = kafka.get_lag(topic_name, group_id)
                total_lag = sum(lag.values())
                lag_info[f"{topic_name}/{group_id}"] = {
                    "per_partition": lag,
                    "total": total_lag,
                    "healthy": total_lag < 10_000,
                }
        return lag_info

    def detect_volume_anomaly(self) -> dict:
        """Detect unusual traffic patterns (possible DDoS or data loss)."""
        if len(self.volume_per_minute) < 5:
            return {"status": "insufficient_data"}

        recent_minutes = sorted(self.volume_per_minute.keys())[-10:]
        volumes = [self.volume_per_minute[m] for m in recent_minutes]
        avg = sum(volumes) / len(volumes)
        current = volumes[-1] if volumes else 0

        anomaly = False
        anomaly_type = ""
        if avg > 0:
            ratio = current / avg
            if ratio > 3.0:
                anomaly = True
                anomaly_type = "traffic_spike"
            elif ratio < 0.1:
                anomaly = True
                anomaly_type = "traffic_drop"

        return {
            "current_volume": current,
            "average_volume": round(avg, 1),
            "anomaly_detected": anomaly,
            "anomaly_type": anomaly_type,
        }

    def health_check(self) -> dict:
        """Deep health check with dependency verification."""
        checks = {
            "kafka": {"status": "healthy", "topics": len(kafka.topics)},
            "uptime_seconds": round(time.time() - self.start_time, 1),
        }

        # Check each registered component
        for name, component in self._components.items():
            try:
                if hasattr(component, "get_metrics"):
                    component.get_metrics()
                checks[name] = {"status": "healthy"}
            except Exception as e:
                checks[name] = {"status": "unhealthy", "error": str(e)}

        freshness = self.check_freshness_sla()
        checks["data_freshness"] = freshness

        all_healthy = all(
            c.get("status") == "healthy"
            for c in checks.values()
            if isinstance(c, dict) and "status" in c
        )
        checks["status"] = "healthy" if all_healthy else "degraded"

        return checks

    def get_all_metrics(self) -> dict:
        """Get comprehensive metrics from all components."""
        result = {
            "uptime_seconds": round(time.time() - self.start_time, 1),
            "latency": {
                "ingestion": self.ingestion_latency.to_dict(),
                "processing": self.processing_latency.to_dict(),
                "query": self.query_latency.to_dict(),
            },
            "data_quality": self.data_quality.copy(),
            "kafka_lag": self.check_kafka_lag(),
            "freshness_sla": self.check_freshness_sla(),
            "volume_anomaly": self.detect_volume_anomaly(),
        }

        for name, component in self._components.items():
            if hasattr(component, "get_metrics"):
                result[name] = component.get_metrics()
            elif hasattr(component, "get_store_metrics"):
                result[name] = component.get_store_metrics()

        return result

    def add_alert(self, severity: str, message: str, source: str):
        with self.lock:
            self.alerts.append({
                "timestamp": int(time.time() * 1000),
                "severity": severity,
                "message": message,
                "source": source,
            })
            # Keep last 1000 alerts
            if len(self.alerts) > 1000:
                self.alerts = self.alerts[-500:]

    def get_alerts(self, limit: int = 50) -> list[dict]:
        return self.alerts[-limit:]
