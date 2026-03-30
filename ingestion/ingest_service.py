"""Ingestion service: validates, deduplicates, buffers, and publishes events.

This is the entry point for all ad events. The flow:
1. Validate event schema
2. Check bloom filter for duplicates (idempotency key)
3. Write to local file buffer (WAL for durability)
4. Publish to Kafka topic
5. Return acknowledgment

Handles the "ad clicks logging ingestion" component from the whiteboard.
"""

import json
import time
from dataclasses import dataclass
from typing import Optional

from models.events import AdClickEvent, AdImpressionEvent
from ingestion.bloom_filter import BloomFilter
from ingestion.kafka_simulator import kafka
from ingestion.file_buffer import FileBuffer


@dataclass
class IngestResult:
    success: bool
    event_id: str = ""
    error: str = ""
    duplicate: bool = False


class IngestService:
    def __init__(self):
        self.dedup_filter = BloomFilter(expected_items=1_000_000, fp_rate=0.01)
        self.file_buffer = FileBuffer()
        self.metrics = {
            "events_received": 0,
            "events_accepted": 0,
            "events_rejected": 0,
            "events_deduplicated": 0,
            "events_published": 0,
        }

    def ingest_click(self, event_data: dict) -> IngestResult:
        """Ingest a single ad click event."""
        self.metrics["events_received"] += 1

        try:
            event = AdClickEvent.from_dict(event_data)
        except (TypeError, KeyError) as e:
            self.metrics["events_rejected"] += 1
            return IngestResult(success=False, error=f"Invalid event format: {e}")

        valid, error = event.validate()
        if not valid:
            self.metrics["events_rejected"] += 1
            return IngestResult(success=False, error=error)

        # Dedup check
        if not self.dedup_filter.add_if_absent(event.event_id):
            self.metrics["events_deduplicated"] += 1
            return IngestResult(success=True, event_id=event.event_id, duplicate=True)

        # Write to local buffer (WAL)
        event_json = event.to_json()
        self.file_buffer.write(event_json)

        # Publish to Kafka — key is ad_id for partition co-location
        kafka.produce("ad_clicks", key=event.ad_id, value=event_json)

        self.metrics["events_accepted"] += 1
        self.metrics["events_published"] += 1
        return IngestResult(success=True, event_id=event.event_id)

    def ingest_impression(self, event_data: dict) -> IngestResult:
        """Ingest a single ad impression event."""
        self.metrics["events_received"] += 1

        try:
            event = AdImpressionEvent.from_dict(event_data)
        except (TypeError, KeyError) as e:
            self.metrics["events_rejected"] += 1
            return IngestResult(success=False, error=f"Invalid event format: {e}")

        valid, error = event.validate()
        if not valid:
            self.metrics["events_rejected"] += 1
            return IngestResult(success=False, error=error)

        if not self.dedup_filter.add_if_absent(event.event_id):
            self.metrics["events_deduplicated"] += 1
            return IngestResult(success=True, event_id=event.event_id, duplicate=True)

        event_json = event.to_json()
        self.file_buffer.write(event_json)
        kafka.produce("ad_impressions", key=event.ad_id, value=event_json)

        self.metrics["events_accepted"] += 1
        self.metrics["events_published"] += 1
        return IngestResult(success=True, event_id=event.event_id)

    def ingest_batch(self, events: list[dict], event_type: str = "click") -> list[IngestResult]:
        """Ingest a batch of events. Returns results for each event."""
        handler = self.ingest_click if event_type == "click" else self.ingest_impression
        return [handler(e) for e in events]

    def get_metrics(self) -> dict:
        return {
            **self.metrics,
            "dedup_filter_size": self.dedup_filter.count,
            "buffer_total": self.file_buffer.total_buffered,
        }

    def shutdown(self):
        self.file_buffer.close()
