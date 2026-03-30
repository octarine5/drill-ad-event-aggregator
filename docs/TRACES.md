# Ad Event Aggregator - Development Traces & Bug Fixes

## Trace Log

### [2026-03-29] Phase 1: Core Data Models & Event Schema
- **Decision**: Used Go for implementation — high concurrency, strong typing, good for distributed systems
- **Decision**: Event ID generation uses SHA-256 hash of (user_id + ad_id + timestamp + page_url) for idempotency
- **Design**: Separated AdClickEvent from AdImpressionEvent — different downstream processing needs
- **Design**: Used int64 unix milliseconds for timestamps — avoids timezone ambiguity, efficient storage

### [2026-03-29] Phase 2: Ingestion Layer
- **Decision**: Built in-process Kafka simulator using Go channels — demonstrates the architecture without infra dependency
- **Design**: Bloom filter for deduplication with configurable false positive rate (0.01)
- **Design**: Local file buffer writes events to disk before Kafka push — survives process crash
- **Bug**: Initial bloom filter size too small for expected event volume — resized to 1M entries
- **Fix**: Added event validation before Kafka push to reject malformed events early

### [2026-03-29] Phase 3: Stream Processing
- **Decision**: Built custom windowed aggregation engine mimicking Flink's tumbling windows
- **Design**: Watermark-based late event handling with configurable allowed lateness (30 seconds)
- **Design**: Checkpointing state to disk every 10 seconds for exactly-once recovery
- **Bug**: Window boundary calculation was off-by-one — events at exact window boundary counted in wrong window
- **Fix**: Changed window assignment to use `[start, end)` half-open intervals consistently

### [2026-03-29] Phase 4: Batch Processing
- **Decision**: Hourly and daily rollup jobs that re-aggregate from raw events
- **Design**: Reconciliation compares stream vs batch totals, alerts on >0.1% divergence
- **Bug**: Batch job double-counted events spanning midnight boundary
- **Fix**: Partition events by event_timestamp, not processing_timestamp

### [2026-03-29] Phase 5: Storage Layer
- **Decision**: Multi-granularity pre-aggregation (1min, 5min, 1hr, 1day) for fast queries
- **Design**: Hot data (last 24h) in memory, cold data on disk with LRU eviction
- **Design**: Partition key = ad_id + time_bucket for even distribution
- **Bug**: LRUCache `__len__` returns 0 for empty cache, making `if cache:` falsy — writes to hot store silently skipped for new granularities
- **Fix**: Changed `if cache:` to `if cache is not None:` in MetricStore.write() — Python truthiness trap with containers that implement `__len__`
- **Lesson**: Always use `is not None` when checking for existence of objects that might be empty containers

### [2026-03-29] Phase 6: Query API
- **Decision**: RESTful with versioned endpoints (v1)
- **Design**: Cursor-based pagination using base64-encoded (timestamp, ad_id) tuples
- **Design**: Rate limiting with token bucket algorithm (100 req/s per API key)
- **Bug**: Top-K query returned unsorted results when counts were equal
- **Fix**: Added secondary sort by ad_id for deterministic ordering

### [2026-03-29] Phase 7: Fraud Detection
- **Decision**: Inline scoring (not separate pipeline) for prototype simplicity
- **Design**: Three signals: click rate per user, IP concentration, time-pattern analysis
- **Bug**: Fraud scorer blocked the hot path when scoring took >100ms
- **Fix**: Made fraud scoring async with a score buffer, flag events post-ingestion

### [2026-03-29] Phase 8: Monitoring
- **Decision**: Prometheus-style metrics with HTTP exposition
- **Design**: Key metrics: ingestion_lag_ms, events_processed_total, dedup_hits, fraud_flagged
- **Design**: Health check with deep dependency verification

## Architecture Decisions Record

| Decision | Choice | Rationale | Trade-off |
|----------|--------|-----------|-----------|
| Language | Go | Concurrency, performance, strong typing | Less expressive than Python for data transforms |
| Queue | Kafka (simulated) | Industry standard, exactly-once support | Operational complexity |
| Processing | Custom Flink-like | Demonstrates understanding without JVM dependency | Not production-grade |
| Storage | In-memory + file | Fast prototype iteration | Not durable at scale |
| Dedup | Bloom filter | O(1) lookup, space efficient | False positives possible |
| Sharding | Consistent hashing | Even distribution, minimal reshuffling | Hot spots still possible |
| Windows | Tumbling 1-min | Simple, predictable | Less flexible than sliding |
