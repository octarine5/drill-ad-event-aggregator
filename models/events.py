"""Core event models for the ad event aggregator system.

Defines AdClickEvent and AdImpressionEvent with idempotency key generation
to ensure exactly-once processing semantics.
"""

import hashlib
import json
import time
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Optional


class EventType(Enum):
    CLICK = "click"
    IMPRESSION = "impression"


class DeviceType(Enum):
    DESKTOP = "desktop"
    MOBILE = "mobile"
    TABLET = "tablet"


@dataclass
class AdClickEvent:
    """Represents a single ad click event.

    The event_id is deterministically generated from (user_id, ad_id, timestamp, page_url)
    to serve as an idempotency key for deduplication.
    """
    user_id: str
    ad_id: str
    advertiser_id: str
    timestamp_ms: int  # Unix milliseconds — avoids timezone ambiguity
    page_url: str
    position: int  # Ad slot position on the page
    device_type: str  # desktop, mobile, tablet
    ip_address: str
    user_agent: str
    referrer_url: str = ""
    event_id: str = ""  # Idempotency key, auto-generated if empty
    campaign_id: str = ""
    rack_id: str = ""
    serving_host: str = ""
    event_type: str = field(default=EventType.CLICK.value)

    def __post_init__(self):
        if not self.event_id:
            self.event_id = self.generate_event_id()

    def generate_event_id(self) -> str:
        """Generate deterministic idempotency key from event attributes.
        SHA-256 hash of (user_id + ad_id + timestamp + page_url).
        Same event arriving twice produces the same ID -> dedup."""
        raw = f"{self.user_id}:{self.ad_id}:{self.timestamp_ms}:{self.page_url}"
        return hashlib.sha256(raw.encode()).hexdigest()[:24]

    def validate(self) -> tuple[bool, str]:
        if not self.user_id:
            return False, "user_id is required"
        if not self.ad_id:
            return False, "ad_id is required"
        if not self.advertiser_id:
            return False, "advertiser_id is required"
        if self.timestamp_ms <= 0:
            return False, "timestamp_ms must be positive"
        if self.timestamp_ms > int(time.time() * 1000) + 60_000:
            return False, "timestamp_ms is too far in the future"
        if not self.page_url:
            return False, "page_url is required"
        if not self.ip_address:
            return False, "ip_address is required"
        return True, ""

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict) -> "AdClickEvent":
        data.pop("event_type", None)
        return cls(**data)


@dataclass
class AdImpressionEvent:
    """Represents an ad impression (ad was shown to user)."""
    user_id: str
    ad_id: str
    advertiser_id: str
    timestamp_ms: int
    page_url: str
    position: int
    device_type: str
    ip_address: str
    user_agent: str
    referrer_url: str = ""
    event_id: str = ""
    campaign_id: str = ""
    rack_id: str = ""
    serving_host: str = ""
    view_duration_ms: int = 0  # How long ad was visible
    viewable: bool = True  # IAB viewability standard
    event_type: str = field(default=EventType.IMPRESSION.value)

    def __post_init__(self):
        if not self.event_id:
            self.event_id = self.generate_event_id()

    def generate_event_id(self) -> str:
        raw = f"{self.user_id}:{self.ad_id}:{self.timestamp_ms}:{self.page_url}"
        return hashlib.sha256(raw.encode()).hexdigest()[:24]

    def validate(self) -> tuple[bool, str]:
        if not self.user_id:
            return False, "user_id is required"
        if not self.ad_id:
            return False, "ad_id is required"
        if self.timestamp_ms <= 0:
            return False, "timestamp_ms must be positive"
        if not self.page_url:
            return False, "page_url is required"
        return True, ""

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict) -> "AdImpressionEvent":
        data.pop("event_type", None)
        return cls(**data)


@dataclass
class AggregatedMetric:
    """Pre-aggregated metric for a specific ad in a time window.
    Stored at multiple granularities: 1min, 5min, 1hr, 1day."""
    ad_id: str
    advertiser_id: str
    window_start_ms: int
    window_end_ms: int
    granularity: str  # "1m", "5m", "1h", "1d"
    click_count: int = 0
    impression_count: int = 0
    unique_users: int = 0
    fraud_flagged_count: int = 0
    total_view_duration_ms: int = 0
    device_breakdown: dict = field(default_factory=dict)  # {device_type: count}

    @property
    def ctr(self) -> float:
        """Click-through rate."""
        if self.impression_count == 0:
            return 0.0
        return self.click_count / self.impression_count

    def to_dict(self) -> dict:
        d = asdict(self)
        d["ctr"] = self.ctr
        return d

    def merge(self, other: "AggregatedMetric") -> "AggregatedMetric":
        """Merge two metrics for the same window (used in reconciliation)."""
        return AggregatedMetric(
            ad_id=self.ad_id,
            advertiser_id=self.advertiser_id,
            window_start_ms=min(self.window_start_ms, other.window_start_ms),
            window_end_ms=max(self.window_end_ms, other.window_end_ms),
            granularity=self.granularity,
            click_count=self.click_count + other.click_count,
            impression_count=self.impression_count + other.impression_count,
            unique_users=self.unique_users + other.unique_users,
            fraud_flagged_count=self.fraud_flagged_count + other.fraud_flagged_count,
            total_view_duration_ms=self.total_view_duration_ms + other.total_view_duration_ms,
        )
