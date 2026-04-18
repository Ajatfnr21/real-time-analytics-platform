"""
Real-time Analytics Platform
ClickHouse + Kafka real-time analytics with sub-second latency
"""

from .ingestion import KafkaIngestion, EventProducer
from .storage import ClickHouseStorage, QueryEngine
from .stream import StreamProcessor, WindowOperator
from .dashboard import AnalyticsDashboard

__version__ = "1.0.0"
__all__ = [
    "KafkaIngestion", "EventProducer",
    "ClickHouseStorage", "QueryEngine",
    "StreamProcessor", "WindowOperator",
    "AnalyticsDashboard"
]
