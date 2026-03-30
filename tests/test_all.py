"""Comprehensive tests for all phases of the ad event aggregator."""

import json
import time
import unittest
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from models.events import AdClickEvent, AdImpressionEvent, AggregatedMetric
from ingestion.bloom_filter import BloomFilter
from ingestion.ingest_service import IngestService
from processing.stream_processor import StreamProcessor
from processing.batch_processor import BatchProcessor
from storage.metric_store import MetricStore
from fraud.detector import FraudDetector
from monitoring.monitor import Monitor


class TestPhase1Models(unittest.TestCase):
    """Phase 1: Core Data Models & Event Schema"""

    def test_click_event_idempotency_key(self):
        """Same inputs produce same event_id (deterministic)."""
        e1 = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        e2 = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        self.assertEqual(e1.event_id, e2.event_id)

    def test_click_event_different_inputs_different_id(self):
        e1 = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        e2 = AdClickEvent(
            user_id="u2", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        self.assertNotEqual(e1.event_id, e2.event_id)

    def test_click_event_validation(self):
        valid_event = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=int(time.time() * 1000), page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        ok, err = valid_event.validate()
        self.assertTrue(ok)

    def test_click_event_validation_fails(self):
        bad_event = AdClickEvent(
            user_id="", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        ok, err = bad_event.validate()
        self.assertFalse(ok)
        self.assertIn("user_id", err)

    def test_serialization_roundtrip(self):
        e = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=1000, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        data = json.loads(e.to_json())
        e2 = AdClickEvent.from_dict(data)
        self.assertEqual(e.event_id, e2.event_id)
        self.assertEqual(e.user_id, e2.user_id)

    def test_aggregated_metric_ctr(self):
        m = AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=60000,
            granularity="1m", click_count=10, impression_count=100,
        )
        self.assertAlmostEqual(m.ctr, 0.1)

    def test_aggregated_metric_ctr_zero_impressions(self):
        m = AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=60000,
            granularity="1m",
        )
        self.assertEqual(m.ctr, 0.0)


class TestPhase2Ingestion(unittest.TestCase):
    """Phase 2: Ingestion Layer"""

    def test_bloom_filter_basic(self):
        bf = BloomFilter(expected_items=1000, fp_rate=0.01)
        self.assertFalse(bf.contains("item1"))
        bf.add("item1")
        self.assertTrue(bf.contains("item1"))
        self.assertFalse(bf.contains("item2"))

    def test_bloom_filter_add_if_absent(self):
        bf = BloomFilter(expected_items=1000)
        self.assertTrue(bf.add_if_absent("item1"))
        self.assertFalse(bf.add_if_absent("item1"))  # Already present

    def test_ingest_click_valid(self):
        service = IngestService()
        result = service.ingest_click({
            "user_id": "u1", "ad_id": "a1", "advertiser_id": "adv1",
            "timestamp_ms": int(time.time() * 1000),
            "page_url": "http://test.com", "position": 1,
            "device_type": "desktop", "ip_address": "1.2.3.4",
            "user_agent": "test",
        })
        self.assertTrue(result.success)
        self.assertFalse(result.duplicate)
        service.shutdown()

    def test_ingest_click_duplicate(self):
        service = IngestService()
        event = {
            "user_id": "u1", "ad_id": "a1", "advertiser_id": "adv1",
            "timestamp_ms": int(time.time() * 1000),
            "page_url": "http://test.com", "position": 1,
            "device_type": "desktop", "ip_address": "1.2.3.4",
            "user_agent": "test",
        }
        r1 = service.ingest_click(event)
        r2 = service.ingest_click(event)
        self.assertTrue(r1.success)
        self.assertTrue(r2.success)
        self.assertTrue(r2.duplicate)
        service.shutdown()

    def test_ingest_click_invalid(self):
        service = IngestService()
        result = service.ingest_click({"user_id": "", "ad_id": "a1"})
        self.assertFalse(result.success)
        service.shutdown()


class TestPhase3StreamProcessing(unittest.TestCase):
    """Phase 3: Stream Processing"""

    def test_window_assignment(self):
        sp = StreamProcessor()
        start, end = sp._assign_window(60_000)
        self.assertEqual(start, 60_000)
        self.assertEqual(end, 120_000)

    def test_window_boundary(self):
        """Bug fix test: events at exact boundary go to correct window."""
        sp = StreamProcessor()
        # Event at exactly 60000ms should be in [60000, 120000)
        start, end = sp._assign_window(60_000)
        self.assertEqual(start, 60_000)

        # Event at 59999ms should be in [0, 60000)
        start, end = sp._assign_window(59_999)
        self.assertEqual(start, 0)

    def test_process_click_aggregation(self):
        emitted = []
        sp = StreamProcessor(on_window_emit=lambda m: emitted.append(m))

        now = int(time.time() * 1000)
        # Round to window boundary
        window_start = (now // 60_000) * 60_000

        for i in range(5):
            event = AdClickEvent(
                user_id=f"u{i}", ad_id="a1", advertiser_id="adv1",
                timestamp_ms=window_start + i * 100,
                page_url="http://test.com", position=1,
                device_type="desktop", ip_address="1.2.3.4",
                user_agent="test",
            )
            sp.process_click(event)

        # Force flush to get results
        metrics = sp.force_flush()
        self.assertEqual(len(metrics), 1)
        self.assertEqual(metrics[0].click_count, 5)
        self.assertEqual(metrics[0].unique_users, 5)

    def test_late_event_handling(self):
        sp = StreamProcessor()
        now = int(time.time() * 1000)

        # Process a current event to advance watermark
        current = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=now, page_url="http://test.com",
            position=1, device_type="desktop",
            ip_address="1.2.3.4", user_agent="test",
        )
        sp.process_click(current)

        # Process a very late event (should be dropped)
        very_late = AdClickEvent(
            user_id="u2", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=now - 200_000,  # 200 seconds ago
            page_url="http://test.com", position=1,
            device_type="desktop", ip_address="1.2.3.4",
            user_agent="test",
        )
        sp.process_click(very_late)
        self.assertEqual(sp.metrics["late_events_dropped"], 1)


class TestPhase4BatchProcessing(unittest.TestCase):
    """Phase 4: Batch Processing & Reconciliation"""

    def test_batch_aggregation(self):
        bp = BatchProcessor()
        events = [
            {"event_type": "click", "ad_id": "a1", "advertiser_id": "adv1",
             "user_id": f"u{i}", "timestamp_ms": 1000 + i * 100,
             "device_type": "desktop"}
            for i in range(10)
        ]
        metrics = bp.aggregate_events(events, "1h")
        self.assertEqual(len(metrics), 1)
        self.assertEqual(metrics[0].click_count, 10)

    def test_reconciliation_no_divergence(self):
        bp = BatchProcessor()
        stream = [AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=3600000,
            granularity="1h", click_count=100,
        )]
        batch = [AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=3600000,
            granularity="1h", click_count=100,
        )]
        results = bp.reconcile(stream, batch)
        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].needs_correction)

    def test_reconciliation_with_divergence(self):
        bp = BatchProcessor()
        stream = [AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=3600000,
            granularity="1h", click_count=100,
        )]
        batch = [AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=3600000,
            granularity="1h", click_count=50,
        )]
        results = bp.reconcile(stream, batch)
        self.assertTrue(results[0].needs_correction)
        self.assertGreater(results[0].divergence_pct, 0.001)

    def test_rollup(self):
        bp = BatchProcessor()
        fine_metrics = [
            AggregatedMetric(
                ad_id="a1", advertiser_id="adv1",
                window_start_ms=i * 60_000, window_end_ms=(i + 1) * 60_000,
                granularity="1m", click_count=10,
            )
            for i in range(60)
        ]
        rolled = bp.rollup(fine_metrics, "1h")
        self.assertEqual(len(rolled), 1)
        self.assertEqual(rolled[0].click_count, 600)


class TestPhase5Storage(unittest.TestCase):
    """Phase 5: Storage Layer"""

    def test_write_and_read(self):
        store = MetricStore(data_dir="/tmp/test_metrics_wr")
        metric = AggregatedMetric(
            ad_id="a1", advertiser_id="adv1",
            window_start_ms=0, window_end_ms=60000,
            granularity="1m", click_count=42,
        )
        store.write(metric)
        results = store.read("a1", "1m", 0, 60000)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].click_count, 42)

    def test_top_k(self):
        store = MetricStore(data_dir="/tmp/test_metrics_topk")
        for i in range(5):
            store.write(AggregatedMetric(
                ad_id=f"a{i}", advertiser_id="adv1",
                window_start_ms=0, window_end_ms=60000,
                granularity="1m", click_count=(i + 1) * 10,
            ))
        top = store.read_top_k("1m", 0, 60000, k=3)
        self.assertEqual(len(top), 3)
        self.assertEqual(top[0].ad_id, "a4")  # Highest clicks
        self.assertEqual(top[0].click_count, 50)


class TestPhase7FraudDetection(unittest.TestCase):
    """Phase 7: Fraud Detection"""

    def test_normal_click_not_flagged(self):
        fd = FraudDetector()
        event = AdClickEvent(
            user_id="u1", ad_id="a1", advertiser_id="adv1",
            timestamp_ms=int(time.time() * 1000),
            page_url="http://test.com", position=1,
            device_type="desktop", ip_address="1.2.3.4",
            user_agent="test",
        )
        score = fd.score(event)
        self.assertFalse(score.flagged)
        self.assertLess(score.score, 0.7)

    def test_rapid_clicks_flagged(self):
        fd = FraudDetector()
        now = int(time.time() * 1000)
        for i in range(15):
            event = AdClickEvent(
                user_id="bot", ad_id="a1", advertiser_id="adv1",
                timestamp_ms=now + i * 100,
                page_url="http://test.com", position=1,
                device_type="desktop", ip_address="10.0.0.1",
                user_agent="BotBrowser",
            )
            score = fd.score(event)
        # After 15 rapid clicks, should be flagged
        self.assertTrue(score.flagged)
        self.assertGreater(score.score, 0.7)

    def test_fraud_metrics(self):
        fd = FraudDetector()
        metrics = fd.get_metrics()
        self.assertIn("events_scored", metrics)
        self.assertIn("events_flagged", metrics)


class TestPhase8Monitoring(unittest.TestCase):
    """Phase 8: Monitoring & Observability"""

    def test_latency_tracking(self):
        from monitoring.monitor import LatencyTracker
        lt = LatencyTracker()
        for i in range(100):
            lt.record(float(i))
        self.assertGreater(lt.percentile(50), 0)
        self.assertGreater(lt.percentile(99), lt.percentile(50))

    def test_health_check(self):
        m = Monitor()
        health = m.health_check()
        self.assertIn("status", health)

    def test_volume_anomaly_insufficient_data(self):
        m = Monitor()
        result = m.detect_volume_anomaly()
        self.assertEqual(result["status"], "insufficient_data")


class TestIntegration(unittest.TestCase):
    """End-to-end integration test."""

    def test_full_pipeline(self):
        """Ingest -> Process -> Store -> Query (without Flask API layer)."""
        import json as _json
        from ingestion.ingest_service import IngestService
        from ingestion.kafka_simulator import kafka, Message
        from processing.stream_processor import StreamProcessor
        from processing.batch_processor import BatchProcessor
        from storage.metric_store import MetricStore
        from fraud.detector import FraudDetector
        from models.events import AdClickEvent

        ingest = IngestService()
        store = MetricStore(data_dir="/tmp/test_integration")
        fraud = FraudDetector()
        sp = StreamProcessor(on_window_emit=lambda m: store.write(m))

        now = int(time.time() * 1000)

        # Ingest events and manually feed to stream processor
        for i in range(10):
            event_data = {
                "user_id": f"u{i}", "ad_id": "a1", "advertiser_id": "adv1",
                "timestamp_ms": now + i * 100,
                "page_url": "http://test.com", "position": 1,
                "device_type": "desktop", "ip_address": f"1.2.3.{i}",
                "user_agent": "test",
            }
            result = ingest.ingest_click(event_data)
            self.assertTrue(result.success)

            event = AdClickEvent.from_dict(event_data)
            score = fraud.score(event)
            sp.process_click(event, score.score)

        # Flush stream processor
        metrics = sp.force_flush()
        self.assertGreater(len(metrics), 0)

        # Verify metrics were stored
        stored = store.read("a1", "1m", now - 60_000, now + 60_000)
        total_clicks = sum(m.click_count for m in stored)
        self.assertEqual(total_clicks, 10)

        # Verify fraud detector was invoked
        self.assertGreater(fraud.get_metrics()["events_scored"], 0)
        ingest.shutdown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
