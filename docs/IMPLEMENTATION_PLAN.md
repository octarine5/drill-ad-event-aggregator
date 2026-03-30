# Ad Event Aggregator - Implementation Plan

## Phase 1: Core Data Models & Event Schema
- Define event schemas (AdClickEvent, AdImpressionEvent)
- Idempotency key generation
- Event validation
- Protobuf/JSON serialization

## Phase 2: Ingestion Layer
- HTTP API server for receiving ad events
- Event validation & deduplication (bloom filter)
- Kafka producer with exactly-once semantics
- Local file buffering for reliability

## Phase 3: Stream Processing (Real-time Path)
- Kafka consumer with consumer group management
- Flink-style windowed aggregation (tumbling windows)
- Watermark handling for late events
- Exactly-once aggregation with checkpointing
- Write to real-time aggregation store

## Phase 4: Batch Processing Path
- Batch file reader from object storage
- MapReduce-style aggregation (hourly/daily rollups)
- Write to batch aggregation store
- Reconciliation between stream and batch results

## Phase 5: Storage Layer
- Time-series storage for aggregated metrics (multi-granularity: 1min, 5min, 1hr, 1day)
- Raw event storage with partitioning
- Hot/cold data tiering
- Query-optimized read path

## Phase 6: Query API
- RESTful API for querying aggregated metrics
- Top-K queries with ranking
- Time-range queries with granularity selection
- Pagination with cursor-based navigation
- Rate limiting

## Phase 7: Fraud Detection
- Real-time click fraud scoring
- Rate limiting per user/ad
- IP-based anomaly detection
- Flagging pipeline

## Phase 8: Monitoring & Observability
- Pipeline lag tracking
- Data quality checks
- End-to-end latency metrics
- Health check endpoints

## Technology Choices (Prototype)
- **Language**: Go (performance, concurrency)
- **Message Queue**: Kafka (simulated with in-process channels for prototype)
- **Stream Processing**: Custom Flink-like engine
- **Storage**: In-memory + file-based (simulating ClickHouse/Druid patterns)
- **API**: HTTP REST with gin/standard library
