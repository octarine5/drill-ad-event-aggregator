"""REST API for the ad event aggregator.

Implements the API layer from the whiteboard, with improvements:
- Versioned endpoints (v1)
- Cursor-based pagination (not offset-based — offset breaks with real-time inserts)
- Rate limiting with token bucket algorithm
- Clear resource hierarchy: /v1/ads/{ad_id}/clicks

Original whiteboard APIs:
  GET /logs/ads_clicks/add?start_item<>?end_item
  GET /logs/ad_clicks/top_k_inlast_1hr
  GET /logs/ad_clicks/rack_id?starttime=<>&endtime=<>
  GET /logs/ad_clicks/user_id?starttime=<>&endtime=<>

Improved to:
  POST /v1/events/clicks          — ingest click event
  POST /v1/events/impressions     — ingest impression event
  GET  /v1/ads/{ad_id}/metrics    — get metrics for an ad
  GET  /v1/ads/top                — top-K ads by clicks
  GET  /v1/metrics/query          — flexible query endpoint
  GET  /v1/health                 — health check
  GET  /v1/metrics/pipeline       — pipeline metrics
"""

import base64
import json
import time
import threading
from functools import wraps
from http import HTTPStatus
from typing import Optional


class TokenBucket:
    """Rate limiter using token bucket algorithm.
    100 requests/second per API key, burst of 200."""

    def __init__(self, rate: float = 100.0, burst: int = 200):
        self.rate = rate
        self.burst = burst
        self.buckets: dict[str, tuple[float, float]] = {}  # api_key -> (tokens, last_time)
        self.lock = threading.Lock()

    def allow(self, api_key: str) -> bool:
        with self.lock:
            now = time.time()
            tokens, last_time = self.buckets.get(api_key, (self.burst, now))
            elapsed = now - last_time
            tokens = min(self.burst, tokens + elapsed * self.rate)
            if tokens >= 1:
                self.buckets[api_key] = (tokens - 1, now)
                return True
            self.buckets[api_key] = (tokens, now)
            return False


class Cursor:
    """Cursor-based pagination using base64-encoded (timestamp, ad_id) tuples."""

    @staticmethod
    def encode(timestamp_ms: int, ad_id: str) -> str:
        raw = json.dumps({"t": timestamp_ms, "a": ad_id})
        return base64.urlsafe_b64encode(raw.encode()).decode()

    @staticmethod
    def decode(cursor: str) -> tuple[int, str]:
        try:
            raw = base64.urlsafe_b64decode(cursor.encode()).decode()
            data = json.loads(raw)
            return data["t"], data["a"]
        except (json.JSONDecodeError, KeyError, Exception):
            return 0, ""


def create_api(ingest_service, metric_store, fraud_detector, monitor):
    """Create Flask API application with all routes."""
    from flask import Flask, request, jsonify

    app = Flask(__name__)
    rate_limiter = TokenBucket(rate=100, burst=200)

    def rate_limit(f):
        @wraps(f)
        def decorated(*args, **kwargs):
            api_key = request.headers.get("X-API-Key", "anonymous")
            if not rate_limiter.allow(api_key):
                return jsonify({"error": "Rate limit exceeded"}), HTTPStatus.TOO_MANY_REQUESTS
            return f(*args, **kwargs)
        return decorated

    # ---- Ingestion Endpoints ----

    @app.route("/v1/events/clicks", methods=["POST"])
    @rate_limit
    def ingest_click():
        data = request.get_json()
        if not data:
            return jsonify({"error": "Request body required"}), HTTPStatus.BAD_REQUEST

        if isinstance(data, list):
            results = ingest_service.ingest_batch(data, "click")
            return jsonify({
                "results": [{"event_id": r.event_id, "success": r.success,
                             "duplicate": r.duplicate, "error": r.error} for r in results]
            }), HTTPStatus.OK

        result = ingest_service.ingest_click(data)
        if not result.success:
            return jsonify({"error": result.error}), HTTPStatus.BAD_REQUEST
        status = HTTPStatus.OK if result.duplicate else HTTPStatus.CREATED
        return jsonify({
            "event_id": result.event_id,
            "duplicate": result.duplicate,
        }), status

    @app.route("/v1/events/impressions", methods=["POST"])
    @rate_limit
    def ingest_impression():
        data = request.get_json()
        if not data:
            return jsonify({"error": "Request body required"}), HTTPStatus.BAD_REQUEST

        result = ingest_service.ingest_impression(data)
        if not result.success:
            return jsonify({"error": result.error}), HTTPStatus.BAD_REQUEST
        status = HTTPStatus.OK if result.duplicate else HTTPStatus.CREATED
        return jsonify({
            "event_id": result.event_id,
            "duplicate": result.duplicate,
        }), status

    # ---- Query Endpoints ----

    @app.route("/v1/ads/<ad_id>/metrics", methods=["GET"])
    @rate_limit
    def get_ad_metrics(ad_id):
        granularity = request.args.get("granularity", "1h")
        start_ms = int(request.args.get("start_ms", 0))
        end_ms = int(request.args.get("end_ms", int(time.time() * 1000)))
        limit = min(int(request.args.get("limit", 100)), 1000)
        cursor_str = request.args.get("cursor", "")

        if granularity not in ("1m", "5m", "1h", "1d"):
            return jsonify({"error": "granularity must be 1m, 5m, 1h, or 1d"}), HTTPStatus.BAD_REQUEST

        # Apply cursor if present
        if cursor_str:
            cursor_ts, _ = Cursor.decode(cursor_str)
            if cursor_ts > start_ms:
                start_ms = cursor_ts

        metrics = metric_store.read(ad_id, granularity, start_ms, end_ms)
        metrics.sort(key=lambda m: m.window_start_ms)

        # Paginate
        page = metrics[:limit]
        next_cursor = ""
        if len(metrics) > limit:
            last = page[-1]
            next_cursor = Cursor.encode(last.window_end_ms, ad_id)

        return jsonify({
            "ad_id": ad_id,
            "granularity": granularity,
            "count": len(page),
            "metrics": [m.to_dict() for m in page],
            "next_cursor": next_cursor,
        })

    @app.route("/v1/ads/top", methods=["GET"])
    @rate_limit
    def get_top_ads():
        k = min(int(request.args.get("k", 10)), 100)
        granularity = request.args.get("granularity", "1h")
        start_ms = int(request.args.get("start_ms", int(time.time() * 1000) - 3_600_000))
        end_ms = int(request.args.get("end_ms", int(time.time() * 1000)))
        sort_by = request.args.get("sort_by", "click_count")

        if sort_by not in ("click_count", "impression_count", "unique_users"):
            return jsonify({"error": "sort_by must be click_count, impression_count, or unique_users"}), HTTPStatus.BAD_REQUEST

        top_metrics = metric_store.read_top_k(granularity, start_ms, end_ms, k, sort_by)

        return jsonify({
            "k": k,
            "granularity": granularity,
            "time_range": {"start_ms": start_ms, "end_ms": end_ms},
            "results": [m.to_dict() for m in top_metrics],
        })

    @app.route("/v1/metrics/query", methods=["GET"])
    @rate_limit
    def query_metrics():
        """Flexible query endpoint supporting multiple filters."""
        ad_id = request.args.get("ad_id")
        advertiser_id = request.args.get("advertiser_id")
        granularity = request.args.get("granularity", "1h")
        start_ms = int(request.args.get("start_ms", 0))
        end_ms = int(request.args.get("end_ms", int(time.time() * 1000)))

        if ad_id:
            metrics = metric_store.read(ad_id, granularity, start_ms, end_ms)
        elif advertiser_id:
            # Get all ads for this advertiser
            with metric_store.index_lock:
                ad_ids = list(metric_store.advertiser_index.get(advertiser_id, set()))
            metrics = []
            for aid in ad_ids:
                metrics.extend(metric_store.read(aid, granularity, start_ms, end_ms))
        else:
            metrics = metric_store.get_all_metrics_in_range(granularity, start_ms, end_ms)

        return jsonify({
            "count": len(metrics),
            "metrics": [m.to_dict() for m in metrics],
        })

    # ---- System Endpoints ----

    @app.route("/v1/health", methods=["GET"])
    def health_check():
        health = monitor.health_check()
        status = HTTPStatus.OK if health["status"] == "healthy" else HTTPStatus.SERVICE_UNAVAILABLE
        return jsonify(health), status

    @app.route("/v1/metrics/pipeline", methods=["GET"])
    def pipeline_metrics():
        return jsonify(monitor.get_all_metrics())

    @app.route("/v1/metrics/ingestion", methods=["GET"])
    def ingestion_metrics():
        return jsonify(ingest_service.get_metrics())

    return app
