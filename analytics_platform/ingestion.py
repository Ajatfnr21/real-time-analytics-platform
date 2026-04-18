"""
Kafka-based event ingestion and production.
"""

import json
import logging
import time
from datetime import datetime
from typing import Dict, Any, Callable, Optional, List
from dataclasses import dataclass, asdict
from concurrent.futures import ThreadPoolExecutor
import threading

from kafka import KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

logger = logging.getLogger(__name__)


@dataclass
class AnalyticsEvent:
    """Represents an analytics event."""
    event_id: str
    event_type: str
    timestamp: datetime
    user_id: Optional[str] = None
    session_id: Optional[str] = None
    properties: Dict[str, Any] = None
    source: str = "unknown"
    
    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        return data
    
    def to_json(self) -> str:
        return json.dumps(self.to_dict())
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'AnalyticsEvent':
        if isinstance(data['timestamp'], str):
            data['timestamp'] = datetime.fromisoformat(data['timestamp'])
        return cls(**data)


class EventProducer:
    """High-performance event producer with batching."""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092",
                 batch_size: int = 16384, 
                 linger_ms: int = 100,
                 compression: str = "gzip"):
        self.bootstrap_servers = bootstrap_servers
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            batch_size=batch_size,
            linger_ms=linger_ms,
            compression_type=compression,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        self._sent_count = 0
        self._error_count = 0
        self._lock = threading.Lock()
    
    def send(self, topic: str, event: AnalyticsEvent, key: Optional[str] = None) -> bool:
        """Send a single event to Kafka."""
        try:
            future = self.producer.send(
                topic,
                key=key or event.user_id,
                value=event.to_dict()
            )
            with self._lock:
                self._sent_count += 1
            return True
        except Exception as e:
            logger.error(f"Failed to send event: {e}")
            with self._lock:
                self._error_count += 1
            return False
    
    def send_batch(self, topic: str, events: List[AnalyticsEvent]) -> int:
        """Send multiple events in batch."""
        sent = 0
        for event in events:
            if self.send(topic, event):
                sent += 1
        self.producer.flush()
        return sent
    
    def get_stats(self) -> Dict[str, int]:
        """Get producer statistics."""
        with self._lock:
            return {
                'sent': self._sent_count,
                'errors': self._error_count
            }
    
    def close(self):
        """Close the producer."""
        self.producer.flush()
        self.producer.close()


class KafkaIngestion:
    """Kafka event ingestion with multi-threaded processing."""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092",
                 consumer_group: str = "analytics-consumers",
                 max_workers: int = 4):
        self.bootstrap_servers = bootstrap_servers
        self.consumer_group = consumer_group
        self.max_workers = max_workers
        self._handlers: Dict[str, List[Callable]] = {}
        self._running = False
        self._executor: Optional[ThreadPoolExecutor] = None
        self._consumer: Optional[KafkaConsumer] = None
        self._admin: Optional[KafkaAdminClient] = None
    
    def create_topic(self, topic: str, partitions: int = 6, replication: int = 1):
        """Create a Kafka topic if it doesn't exist."""
        try:
            admin = KafkaAdminClient(bootstrap_servers=self.bootstrap_servers)
            topic_list = [NewTopic(name=topic, num_partitions=partitions, replication_factor=replication)]
            admin.create_topics(topic_list)
            logger.info(f"Created topic: {topic}")
        except Exception as e:
            if "already exists" in str(e).lower():
                logger.info(f"Topic {topic} already exists")
            else:
                logger.error(f"Failed to create topic: {e}")
    
    def on_event(self, event_type: str, handler: Callable[[AnalyticsEvent], None]):
        """Register an event handler."""
        if event_type not in self._handlers:
            self._handlers[event_type] = []
        self._handlers[event_type].append(handler)
        logger.info(f"Registered handler for event type: {event_type}")
    
    def start(self, topics: List[str], auto_offset_reset: str = "latest"):
        """Start consuming events."""
        self._running = True
        self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        self._consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.consumer_group,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            max_poll_records=500
        )
        
        logger.info(f"Started consuming from topics: {topics}")
        
        try:
            for message in self._consumer:
                if not self._running:
                    break
                
                try:
                    event = AnalyticsEvent.from_dict(message.value)
                    self._executor.submit(self._process_event, event)
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    
        except Exception as e:
            logger.error(f"Consumer error: {e}")
    
    def _process_event(self, event: AnalyticsEvent):
        """Process a single event."""
        handlers = self._handlers.get(event.event_type, [])
        
        for handler in handlers:
            try:
                handler(event)
            except Exception as e:
                logger.error(f"Handler error for {event.event_type}: {e}")
    
    def stop(self):
        """Stop the ingestion."""
        self._running = False
        if self._consumer:
            self._consumer.close()
        if self._executor:
            self._executor.shutdown(wait=True)
        logger.info("Ingestion stopped")
    
    def get_lag(self, topic: str) -> Dict[int, int]:
        """Get consumer lag per partition."""
        if not self._consumer:
            return {}
        
        partitions = self._consumer.partitions_for_topic(topic)
        if not partitions:
            return {}
        
        lag_info = {}
        for partition in partitions:
            tp = TopicPartition(topic, partition)
            committed = self._consumer.committed(tp)
            
            # Get end offset
            end_offsets = self._consumer.end_offsets([tp])
            end = end_offsets.get(tp, 0)
            
            if committed:
                lag_info[partition] = end - committed.offset
            else:
                lag_info[partition] = end
        
        return lag_info
