# Ad Event Aggregator - System Design Evaluation (Senior Staff Level)

## Design Summary (From Whiteboard)

### System 1: Ad Click Event System
- **Scale**: 2B users, 1% active (20M QPS), 0.2B daily visits, 100 log entries/view
- **Architecture**: Web Server -> API Servers -> Fleet -> Ad Clicks Logging Ingestion
- **Ingestion Pipeline**: Local file writer -> Push/grab from hosts -> Kafka Queue -> OLTP DB + Real-time Flink Queue
- **APIs**: HTTP GET for logs, ad_clicks by time range, top-k in last 1hr, by rack_id, by user_id
- **DB Schema**: log(service, user, time), ad_click(timestamp, user, page, rack_id, backend_host, message)
- **Sharding**: Heuristic-based on ad_id, hot ad handling
- **Queue**: Kafka with at-least-once vs exactly-once semantics

### System 2: Distributed Log System
- **Requirements**: Data retention, top-k search, ranking, query support
- **NFR**: Few-second query latency, 99.99% availability, TB-scale throughput, 5-min data freshness
- **Storage**: ~9TB/day, ~25PB/year
- **Architecture**: Lambda (batch + stream)
  - Batch: log files -> parsing -> logCounterServer -> writeDB
  - Stream: log files -> 5-min aggregation -> Flink -> logCounterServer -> granularDB
  - Day-level: Kafka -> Spark/Hadoop -> dayLevelDB
- **Storage layers**: writeBufferDB, granularDB, dayLevelDB, KV/column store, partition by key
- **Reconciliation** between batch and stream paths

---

## Evaluation: Strengths

### 1. Solid Scale Estimation (8/10)
- Correctly identified 20M QPS from 2B users at 1% active
- Storage calculation (9TB/day, 25PB/year) is reasonable
- Shows understanding of capacity planning

### 2. Lambda Architecture Choice (7/10)
- Dual batch + stream processing is appropriate for this scale
- Flink for real-time, Spark/Hadoop for batch is a solid combination
- 5-minute aggregation cadence is a reasonable freshness target

### 3. Hot/Cold Data Awareness (8/10)
- Identified hot vs not-hot data distinction
- This is critical for ad systems where a small % of ads get most traffic

### 4. Key Challenges Identification (7/10)
- Trace ID across systems, ingestion, reporting, time consistency, no overlap counter
- Shows awareness of distributed systems challenges

---

## Evaluation: Gaps & Improvements Needed for Staff+

### 1. MISSING: Deduplication Strategy (Critical Gap)
**Problem**: At-least-once delivery means duplicate events. For ad billing (money), this is a P0 issue.
**Expected Answer**:
- Idempotency keys (event_id = hash(user_id + ad_id + timestamp + nonce))
- Exactly-once semantics via Kafka transactions + Flink checkpointing
- Dedup window with bloom filters or Redis sets for recent event IDs

### 2. MISSING: Click Fraud Detection (Critical for Ad Systems)
**Problem**: No mention of bot detection, click farms, or anomaly detection.
**Expected Answer**:
- Real-time fraud scoring pipeline (parallel to aggregation)
- IP/user-agent/behavioral fingerprinting
- Rate limiting per user per ad
- Delayed attribution window (don't count clicks immediately)

### 3. WEAK: API Design
**Problem**: APIs are too loosely defined. `/logs/ads_clicks/add?start_item<>?end_item` is ambiguous.
**Expected Answer**:
- RESTful with clear resource hierarchy: `GET /v1/ads/{ad_id}/clicks?start=&end=&granularity=1m|5m|1h`
- Pagination with cursors, not offsets
- Rate limiting and API key scoping per advertiser
- Async APIs for large time-range queries (job-based)

### 4. MISSING: Exactly-Once Aggregation Semantics
**Problem**: "No overlap counter" is mentioned as a challenge but not solved.
**Expected Answer**:
- Flink's exactly-once with checkpointing + 2PC Kafka sink
- Watermarks for handling late-arriving events
- Tumbling/sliding windows with allowed lateness
- State backend (RocksDB) for large-scale windowed aggregation

### 5. WEAK: Database Choice & Schema
**Problem**: "OLTP DB" is too vague. Schema lacks indexes, partitioning strategy.
**Expected Answer**:
- Time-series DB (ClickHouse/Druid) for aggregated metrics — not OLTP
- Raw events in object storage (S3/GCS) partitioned by date/hour
- Pre-aggregated rollups at 1min, 5min, 1hr, 1day granularities
- Column-oriented storage for analytical queries

### 6. MISSING: Data Consistency & Reconciliation Details
**Problem**: "Reconciliation" is shown but not explained.
**Expected Answer**:
- End-of-day batch job compares stream aggregates vs batch recomputation
- Drift detection with alerting threshold (e.g., >0.1% divergence)
- Batch results are source of truth; stream results are "best effort fast"
- Backfill mechanism when stream results are incorrect

### 7. MISSING: Multi-Region / Availability Architecture
**Problem**: 99.99% availability target but no redundancy design.
**Expected Answer**:
- Multi-AZ Kafka clusters with rack-aware replication
- Flink job HA with ZooKeeper-based leader election
- Read replicas for query serving
- Graceful degradation (serve stale data vs no data)

### 8. MISSING: Monitoring & Observability
**Problem**: No mention of how to detect pipeline lag, data loss, or SLA breaches.
**Expected Answer**:
- End-to-end latency tracking (event timestamp -> query-available timestamp)
- Pipeline lag dashboards (Kafka consumer lag, Flink checkpoint duration)
- Data quality checks (null rates, cardinality drift, volume anomalies)
- Alerting on freshness SLA breaches

### 9. WEAK: Sharding Strategy
**Problem**: "Heuristic based, ad_id and hot ad" lacks detail.
**Expected Answer**:
- Consistent hashing on ad_id for even distribution
- Hot-ad detection with dynamic repartitioning
- Separate hot-ad shard pool with higher resources
- Time-based partitioning for historical queries

### 10. MISSING: Back-pressure & Flow Control
**Problem**: What happens when Kafka consumers can't keep up during traffic spikes?
**Expected Answer**:
- Kafka consumer group auto-scaling
- Flink back-pressure propagation
- Spillover to batch processing for burst traffic
- Circuit breaker pattern for downstream DB writes

---

## Overall Score: 6.5/10 for Staff Level

### What's Good
- Understands scale and can do back-of-envelope math
- Knows the right technology choices (Kafka, Flink, Spark)
- Identifies key distributed systems challenges
- Lambda architecture is appropriate

### What's Missing for Staff+
- **Depth**: Concepts are named but not solved (e.g., "no overlap counter" without solution)
- **Money implications**: Ad click counting is a billing concern — needs exactness guarantees
- **Operational maturity**: No monitoring, alerting, runbook thinking
- **Trade-off articulation**: Should explicitly discuss CAP trade-offs, cost vs latency vs accuracy
- **Security**: No mention of data privacy, GDPR, user consent for tracking

---

## Implementation Plan

We will build a working prototype that demonstrates the core architecture with proper solutions to the gaps identified above.
