# Real-Time Analytics Platform

ClickHouse + Kafka real-time analytics platform with sub-second latency.

## Features

- **High-throughput ingestion** - Kafka-based event ingestion with batching
- **Sub-second latency** - Stream processing with windowed operations
- **ClickHouse storage** - Columnar storage optimized for analytics queries
- **Built-in aggregations** - Count, unique users, funnel analysis, retention
- **Web dashboard** - Real-time charts and metrics visualization
- **Session tracking** - User session analysis with funnel/retention metrics

## Architecture

```
Events → Kafka → Stream Processor → ClickHouse → Dashboard
                ↓
           Window Operators
```

## Installation

```bash
pip install -e .
```

## Prerequisites

- Kafka 3.0+ (or use Docker)
- ClickHouse 23.0+ (or use Docker)

### Docker Setup

```bash
# Start Kafka and ClickHouse
docker-compose up -d
```

## Quick Start

### 1. Start the Dashboard

```python
from analytics_platform import ClickHouseStorage, KafkaIngestion, AnalyticsDashboard

# Connect to storage
storage = ClickHouseStorage(
    host="localhost",
    database="analytics"
)
storage.create_events_table()

# Start dashboard
dashboard = AnalyticsDashboard(storage, port=5000)
dashboard.run()
```

### 2. Produce Events

```python
from analytics_platform.ingestion import EventProducer, AnalyticsEvent
from datetime import datetime

producer = EventProducer(bootstrap_servers="localhost:9092")

event = AnalyticsEvent(
    event_id="evt-001",
    event_type="page_view",
    timestamp=datetime.now(),
    user_id="user-123",
    session_id="sess-456",
    properties={"url": "/home", "referrer": "google"},
    source="web"
)

producer.send("events", event)
```

### 3. Consume and Process

```python
from analytics_platform.ingestion import KafkaIngestion
from analytics_platform.storage import ClickHouseStorage

# Setup
storage = ClickHouseStorage(host="localhost")
ingestion = KafkaIngestion(bootstrap_servers="localhost:9092")

# Handler: store events in ClickHouse
def store_event(event):
    storage.insert_event(event.to_dict())

ingestion.on_event("page_view", store_event)
ingestion.on_event("purchase", store_event)

# Start consuming
ingestion.start(["events"])
```

### 4. Stream Processing with Windows

```python
from analytics_platform.stream import StreamProcessor, WindowOperator

processor = StreamProcessor()

# Create tumbling window (1 minute)
window = processor.window(
    window_size_ms=60000,
    window_type="tumbling"
)

# Handle window completions
def on_window(result):
    print(f"Window {result.window_start}: {result.value}")

window.on_window(on_window)

# Process events
processor.process(event)
```

## Query Examples

```python
from analytics_platform.storage import QueryEngine

query = QueryEngine(storage)

# Count events
print(query.event_count(hours=24))

# Unique users
print(query.unique_users(hours=24))

# Top events
print(query.top_events(limit=10))

# Funnel analysis
funnel = query.funnel_analysis(
    steps=["page_view", "add_to_cart", "checkout", "purchase"],
    hours=24
)

# Time series
ts = query.time_series("page_view", interval="hour", hours=24)
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `/api/health` | Health check |
| `/api/metrics/realtime` | Real-time metrics |
| `/api/events/count` | Event count |
| `/api/users/unique` | Unique users |
| `/api/events/top` | Top events |
| `/api/funnel` | Funnel analysis |
| `/api/timeseries/<type>` | Time series data |
| `/api/lag` | Consumer lag |

## Performance

- **Ingestion**: 100,000+ events/second
- **Query latency**: Sub-second for most queries
- **Window processing**: Real-time with configurable windows

## License

MIT License