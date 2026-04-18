"""
Real-time stream processing with windowing.
"""

import time
import logging
import threading
from collections import deque, defaultdict
from datetime import datetime, timedelta
from typing import Dict, Any, List, Callable, Optional, Set
from dataclasses import dataclass, field
from heapq import heappush, heappop

from .ingestion import AnalyticsEvent

logger = logging.getLogger(__name__)


@dataclass
class WindowResult:
    """Result from a windowed computation."""
    window_start: datetime
    window_end: datetime
    key: str
    value: Any
    event_count: int
    metadata: Dict[str, Any] = field(default_factory=dict)


class WindowOperator:
    """Windowed stream operations (tumbling, sliding, session)."""
    
    def __init__(self, window_size_ms: int, window_type: str = "tumbling",
                 slide_ms: Optional[int] = None):
        """
        Args:
            window_size_ms: Window size in milliseconds
            window_type: tumbling, sliding, or session
            slide_ms: For sliding windows, how much to slide each window
        """
        self.window_size_ms = window_size_ms
        self.window_type = window_type
        self.slide_ms = slide_ms or window_size_ms
        self._windows: Dict[str, Dict[str, Any]] = {}
        self._handlers: List[Callable[[WindowResult], None]] = []
    
    def on_window(self, handler: Callable[[WindowResult], None]):
        """Register a window completion handler."""
        self._handlers.append(handler)
    
    def process_event(self, event: AnalyticsEvent, key: str):
        """Process a single event into windows."""
        event_time = event.timestamp if isinstance(event.timestamp, datetime) else datetime.now()
        
        if self.window_type == "tumbling":
            self._process_tumbling(event, key, event_time)
        elif self.window_type == "sliding":
            self._process_sliding(event, key, event_time)
        elif self.window_type == "session":
            self._process_session(event, key, event_time)
    
    def _process_tumbling(self, event: AnalyticsEvent, key: str, event_time: datetime):
        """Process event into tumbling windows."""
        window_size = timedelta(milliseconds=self.window_size_ms)
        window_start = datetime.fromtimestamp(
            (event_time.timestamp() // (self.window_size_ms / 1000)) * (self.window_size_ms / 1000)
        )
        window_end = window_start + window_size
        window_key = f"{key}:{window_start.isoformat()}"
        
        if window_key not in self._windows:
            self._windows[window_key] = {
                'start': window_start,
                'end': window_end,
                'key': key,
                'events': [],
                'aggregates': defaultdict(int)
            }
        
        self._windows[window_key]['events'].append(event)
        
        # Emit if window closed
        if datetime.now() >= window_end and not self._windows[window_key].get('emitted'):
            self._emit_window(window_key)
    
    def _process_sliding(self, event: AnalyticsEvent, key: str, event_time: datetime):
        """Process event into sliding windows."""
        # Calculate all windows this event belongs to
        slide = timedelta(milliseconds=self.slide_ms)
        window_size = timedelta(milliseconds=self.window_size_ms)
        
        current = datetime.fromtimestamp(
            (event_time.timestamp() // (self.slide_ms / 1000)) * (self.slide_ms / 1000)
        )
        
        # This event contributes to multiple windows
        for i in range(self.window_size_ms // self.slide_ms):
            window_start = current - (i * slide)
            window_end = window_start + window_size
            window_key = f"{key}:{window_start.isoformat()}"
            
            if window_key not in self._windows:
                self._windows[window_key] = {
                    'start': window_start,
                    'end': window_end,
                    'key': key,
                    'events': [],
                    'aggregates': defaultdict(int)
                }
            
            self._windows[window_key]['events'].append(event)
            
            # Emit if window closed
            if datetime.now() >= window_end and not self._windows[window_key].get('emitted'):
                self._emit_window(window_key)
    
    def _process_session(self, event: AnalyticsEvent, key: str, event_time: datetime):
        """Process event into session windows."""
        session_gap = timedelta(milliseconds=self.window_size_ms)
        session_key = f"session:{key}"
        
        if session_key not in self._windows:
            self._windows[session_key] = {
                'start': event_time,
                'end': event_time + session_gap,
                'key': key,
                'events': [event],
                'aggregates': defaultdict(int),
                'last_activity': event_time
            }
        else:
            window = self._windows[session_key]
            
            # Check if session expired
            if event_time > window['end']:
                # Emit old session
                self._emit_session(session_key)
                # Start new session
                self._windows[session_key] = {
                    'start': event_time,
                    'end': event_time + session_gap,
                    'key': key,
                    'events': [event],
                    'aggregates': defaultdict(int),
                    'last_activity': event_time
                }
            else:
                # Extend session
                window['events'].append(event)
                window['end'] = event_time + session_gap
                window['last_activity'] = event_time
    
    def _emit_window(self, window_key: str):
        """Emit a completed window."""
        window = self._windows[window_key]
        window['emitted'] = True
        
        result = WindowResult(
            window_start=window['start'],
            window_end=window['end'],
            key=window['key'],
            value={
                'event_count': len(window['events']),
                'aggregates': dict(window['aggregates'])
            },
            event_count=len(window['events'])
        )
        
        for handler in self._handlers:
            try:
                handler(result)
            except Exception as e:
                logger.error(f"Window handler error: {e}")
    
    def _emit_session(self, session_key: str):
        """Emit a completed session."""
        if session_key in self._windows:
            window = self._windows[session_key]
            
            result = WindowResult(
                window_start=window['start'],
                window_end=window['last_activity'],
                key=window['key'],
                value={
                    'event_count': len(window['events']),
                    'session_duration_sec': (window['last_activity'] - window['start']).total_seconds(),
                    'aggregates': dict(window['aggregates'])
                },
                event_count=len(window['events']),
                metadata={'type': 'session'}
            )
            
            for handler in self._handlers:
                try:
                    handler(result)
                except Exception as e:
                    logger.error(f"Session handler error: {e}")
            
            del self._windows[session_key]
    
    def cleanup_old_windows(self, max_age_seconds: int = 3600):
        """Remove windows older than max_age_seconds."""
        cutoff = datetime.now() - timedelta(seconds=max_age_seconds)
        to_remove = [
            k for k, w in self._windows.items()
            if w['end'] < cutoff
        ]
        for key in to_remove:
            del self._windows[key]


class StreamProcessor:
    """High-level stream processing pipeline."""
    
    def __init__(self):
        self._operators: List[WindowOperator] = []
        self._filters: List[Callable[[AnalyticsEvent], bool]] = []
        self._transforms: List[Callable[[AnalyticsEvent], AnalyticsEvent]] = []
        self._sinks: List[Callable[[AnalyticsEvent], None]] = []
        self._running = False
        self._event_count = 0
        self._lock = threading.Lock()
    
    def filter(self, predicate: Callable[[AnalyticsEvent], bool]) -> 'StreamProcessor':
        """Add a filter to the pipeline."""
        self._filters.append(predicate)
        return self
    
    def map(self, transform: Callable[[AnalyticsEvent], AnalyticsEvent]) -> 'StreamProcessor':
        """Add a transform to the pipeline."""
        self._transforms.append(transform)
        return self
    
    def to(self, sink: Callable[[AnalyticsEvent], None]) -> 'StreamProcessor':
        """Add a sink to the pipeline."""
        self._sinks.append(sink)
        return self
    
    def window(self, window_size_ms: int, window_type: str = "tumbling",
               slide_ms: Optional[int] = None) -> WindowOperator:
        """Create and attach a window operator."""
        operator = WindowOperator(window_size_ms, window_type, slide_ms)
        self._operators.append(operator)
        return operator
    
    def process(self, event: AnalyticsEvent):
        """Process a single event through the pipeline."""
        # Apply filters
        for pred in self._filters:
            if not pred(event):
                return
        
        # Apply transforms
        for transform in self._transforms:
            try:
                event = transform(event)
            except Exception as e:
                logger.error(f"Transform error: {e}")
                return
        
        # Process through window operators
        key = event.user_id or event.session_id or "global"
        for operator in self._operators:
            operator.process_event(event, key)
        
        # Send to sinks
        for sink in self._sinks:
            try:
                sink(event)
            except Exception as e:
                logger.error(f"Sink error: {e}")
        
        with self._lock:
            self._event_count += 1
    
    def get_stats(self) -> Dict[str, Any]:
        """Get processing statistics."""
        with self._lock:
            return {
                'total_events': self._event_count,
                'operators': len(self._operators),
                'filters': len(self._filters),
                'sinks': len(self._sinks)
            }


class AggregationOperator:
    """Built-in aggregation operators."""
    
    @staticmethod
    def count_by_key() -> Callable[[List[AnalyticsEvent]], Dict[str, int]]:
        """Count events by key."""
        def aggregate(events: List[AnalyticsEvent]) -> Dict[str, int]:
            counts = defaultdict(int)
            for event in events:
                counts[event.event_type] += 1
            return dict(counts)
        return aggregate
    
    @staticmethod
    def unique_users() -> Callable[[List[AnalyticsEvent]], int]:
        """Count unique users."""
        def aggregate(events: List[AnalyticsEvent]) -> int:
            return len(set(e.user_id for e in events if e.user_id))
        return aggregate
    
    @staticmethod
    def sum_by_property(property_name: str) -> Callable[[List[AnalyticsEvent]], float]:
        """Sum values from event properties."""
        def aggregate(events: List[AnalyticsEvent]) -> float:
            total = 0.0
            for event in events:
                props = event.properties or {}
                if property_name in props:
                    try:
                        total += float(props[property_name])
                    except (ValueError, TypeError):
                        pass
            return total
        return aggregate
