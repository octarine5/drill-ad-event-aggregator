"""Main application — wires all components together.

Architecture (from whiteboard, improved):

  [Client] -> [API Server] -> [IngestService]
                                  |
                         [Bloom Filter Dedup]
                                  |
                         [File Buffer (WAL)]
                                  |
                           [Kafka Queue]
                          /              \\
              [Stream Processor]    [Batch Processor]
              (1-min windows)       (hourly rollups)
                    |                     |
              [Fraud Detector]      [Reconciliation]
                    |                     |
              [MetricStore] <-------------+
                    |
              [Query API] -> [Client]
                    |
              [Monitor] -> [Alerts/Dashboards]
"""

import json
import sys
import time

from models.events import AdClickEvent, AdImpressionEvent
from ingestion.ingest_service import IngestService
from ingestion.kafka_simulator import kafka
from processing.stream_processor import StreamProcessor
from processing.batch_processor import BatchProcessor
from storage.metric_store import MetricStore
from fraud.detector import FraudDetector
from monitoring.monitor import Monitor
from api.routes import create_api


def build_app():
    """Build and wire all application components."""
    # Initialize components
    ingest_service = IngestService()
    metric_store = MetricStore()
    fraud_detector = FraudDetector()
    batch_processor = BatchProcessor()
    monitor = Monitor()

    # Stream processor writes to metric store on window emit
    def on_window_emit(metric):
        metric_store.write(metric)
        # Also roll up to coarser granularities
        rollups_5m = batch_processor.rollup([metric], "5m")
        for r in rollups_5m:
            metric_store.write(r)

    stream_processor = StreamProcessor(on_window_emit=on_window_emit)

    # Wire Kafka consumers to stream processor
    def on_click_message(msg):
        try:
            data = json.loads(msg.value)
            event = AdClickEvent.from_dict(data)

            # Score for fraud (async in production)
            fraud_score = fraud_detector.score(event)

            # Process through stream aggregation
            stream_processor.process_click(event, fraud_score.score)

            # Record monitoring metrics
            monitor.record_ingestion_latency(event.timestamp_ms)
        except Exception as e:
            monitor.record_data_quality_issue("invalid_events")

    def on_impression_message(msg):
        try:
            data = json.loads(msg.value)
            event = AdImpressionEvent.from_dict(data)
            stream_processor.process_impression(event)
            monitor.record_ingestion_latency(event.timestamp_ms)
        except Exception:
            monitor.record_data_quality_issue("invalid_events")

    kafka.subscribe("ad_clicks", on_click_message)
    kafka.subscribe("ad_impressions", on_impression_message)

    # Register components with monitor
    monitor.register_component("ingest", ingest_service)
    monitor.register_component("stream_processor", stream_processor)
    monitor.register_component("batch_processor", batch_processor)
    monitor.register_component("fraud_detector", fraud_detector)
    monitor.register_component("metric_store", metric_store)

    # Create Flask API
    app = create_api(ingest_service, metric_store, fraud_detector, monitor)

    # Attach components to app for testing access
    app.ingest_service = ingest_service
    app.metric_store = metric_store
    app.fraud_detector = fraud_detector
    app.stream_processor = stream_processor
    app.batch_processor = batch_processor
    app.monitor = monitor

    return app


def demo():
    """Run a demo showing the full pipeline in action."""
    app = build_app()
    now = int(time.time() * 1000)

    print("=" * 60)
    print("AD EVENT AGGREGATOR - DEMO")
    print("=" * 60)

    # Simulate click events
    print("\n--- Ingesting 20 click events ---")
    for i in range(20):
        event = {
            "user_id": f"user_{i % 5}",
            "ad_id": f"ad_{i % 3}",
            "advertiser_id": f"advertiser_{i % 2}",
            "timestamp_ms": now - (20 - i) * 1000,
            "page_url": f"https://example.com/page_{i % 4}",
            "position": i % 5,
            "device_type": ["desktop", "mobile", "tablet"][i % 3],
            "ip_address": f"192.168.1.{i % 10}",
            "user_agent": "Mozilla/5.0",
        }
        result = app.ingest_service.ingest_click(event)
        status = "DUP" if result.duplicate else "OK" if result.success else "ERR"
        print(f"  Event {i+1}: {status} (id={result.event_id[:12]}...)")

    # Simulate duplicate
    print("\n--- Sending duplicate event ---")
    dup_result = app.ingest_service.ingest_click({
        "user_id": "user_0",
        "ad_id": "ad_0",
        "advertiser_id": "advertiser_0",
        "timestamp_ms": now - 20 * 1000,
        "page_url": "https://example.com/page_0",
        "position": 0,
        "device_type": "desktop",
        "ip_address": "192.168.1.0",
        "user_agent": "Mozilla/5.0",
    })
    print(f"  Duplicate detected: {dup_result.duplicate}")

    # Force flush stream processor to emit windows
    print("\n--- Flushing stream processor ---")
    metrics = app.stream_processor.force_flush()
    print(f"  Emitted {len(metrics)} window metrics")
    for m in metrics:
        print(f"    ad={m.ad_id} clicks={m.click_count} "
              f"impressions={m.impression_count} users={m.unique_users}")

    # Query top ads
    print("\n--- Top ads by clicks ---")
    top = app.metric_store.read_top_k("1m", now - 3600_000, now + 60_000, k=5)
    for i, m in enumerate(top, 1):
        print(f"  #{i} ad={m.ad_id} clicks={m.click_count} ctr={m.ctr:.2%}")

    # Simulate fraud
    print("\n--- Simulating click fraud (rapid clicks from same user) ---")
    for i in range(15):
        fraud_event = AdClickEvent(
            user_id="bot_user",
            ad_id="ad_target",
            advertiser_id="advertiser_victim",
            timestamp_ms=now + i * 100,  # 100ms apart (very regular)
            page_url="https://example.com/target",
            position=1,
            device_type="desktop",
            ip_address="10.0.0.1",
            user_agent="BotBrowser/1.0",
        )
        score = app.fraud_detector.score(fraud_event)
    print(f"  Last fraud score: {score.score:.4f} (flagged={score.flagged})")
    print(f"  Signals: {json.dumps(score.signals, indent=4)}")

    # Pipeline metrics
    print("\n--- Pipeline Metrics ---")
    metrics = app.monitor.get_all_metrics()
    print(f"  Uptime: {metrics['uptime_seconds']:.1f}s")
    print(f"  Ingestion latency p99: {metrics['latency']['ingestion']['p99']}ms")
    print(f"  Freshness SLA met: {metrics['freshness_sla']['sla_met']}")
    print(f"  Fraud flagged: {app.fraud_detector.get_metrics()['events_flagged']}")

    # Health check
    print("\n--- Health Check ---")
    health = app.monitor.health_check()
    print(f"  Status: {health['status']}")

    print("\n" + "=" * 60)
    print("DEMO COMPLETE")
    print("=" * 60)
    return app


if __name__ == "__main__":
    if "--demo" in sys.argv:
        demo()
    else:
        app = build_app()
        print("Starting ad event aggregator on http://localhost:8080")
        app.run(host="0.0.0.0", port=8080, debug=True)
