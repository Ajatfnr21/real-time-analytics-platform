"""
ClickHouse storage and query engine.
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass

import clickhouse_connect
from clickhouse_connect.driver.client import Client

logger = logging.getLogger(__name__)


@dataclass
class QueryResult:
    """Query execution result."""
    query: str
    rows: List[Dict[str, Any]]
    columns: List[str]
    execution_time_ms: float
    rows_read: int


class ClickHouseStorage:
    """ClickHouse storage backend for analytics data."""
    
    def __init__(self, host: str = "localhost", port: int = 8123,
                 database: str = "analytics", username: str = "default",
                 password: str = ""):
        self.host = host
        self.port = port
        self.database = database
        self.client: Optional[Client] = None
        self._connect(username, password)
    
    def _connect(self, username: str, password: str):
        """Establish ClickHouse connection."""
        try:
            self.client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=username,
                password=password,
                database=self.database,
                compress=True
            )
            logger.info(f"Connected to ClickHouse at {self.host}:{self.port}")
        except Exception as e:
            logger.error(f"Failed to connect to ClickHouse: {e}")
            raise
    
    def create_events_table(self, table_name: str = "events"):
        """Create the events table with proper schema."""
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {self.database}.{table_name} (
            event_id String,
            event_type LowCardinality(String),
            timestamp DateTime64(3),
            user_id String,
            session_id String,
            properties String,
            source LowCardinality(String),
            date Date DEFAULT toDate(timestamp)
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMM(date)
        ORDER BY (event_type, timestamp)
        TTL date + INTERVAL 90 DAY
        SETTINGS index_granularity = 8192
        """
        
        self.client.command(ddl)
        logger.info(f"Created table: {self.database}.{table_name}")
    
    def insert_event(self, event: Dict[str, Any], table: str = "events") -> bool:
        """Insert a single event."""
        try:
            self.client.insert(
                table=f"{self.database}.{table}",
                data=[[
                    event.get('event_id'),
                    event.get('event_type'),
                    event.get('timestamp'),
                    event.get('user_id'),
                    event.get('session_id'),
                    json.dumps(event.get('properties', {})),
                    event.get('source', 'unknown')
                ]],
                database=self.database
            )
            return True
        except Exception as e:
            logger.error(f"Insert failed: {e}")
            return False
    
    def insert_batch(self, events: List[Dict[str, Any]], table: str = "events") -> int:
        """Insert multiple events in batch."""
        if not events:
            return 0
        
        try:
            data = []
            for event in events:
                data.append([
                    event.get('event_id'),
                    event.get('event_type'),
                    event.get('timestamp'),
                    event.get('user_id'),
                    event.get('session_id'),
                    json.dumps(event.get('properties', {})),
                    event.get('source', 'unknown')
                ])
            
            result = self.client.insert(
                table=f"{self.database}.{table}",
                data=data
            )
            return result.written_rows
        except Exception as e:
            logger.error(f"Batch insert failed: {e}")
            return 0
    
    def query(self, sql: str, parameters: Optional[Dict] = None) -> QueryResult:
        """Execute a SQL query."""
        start = datetime.now()
        
        try:
            result = self.client.query(sql, parameters=parameters)
            
            execution_time = (datetime.now() - start).total_seconds() * 1000
            
            rows = []
            for row in result.result_rows:
                row_dict = {}
                for i, col in enumerate(result.column_names):
                    row_dict[col] = row[i]
                rows.append(row_dict)
            
            return QueryResult(
                query=sql,
                rows=rows,
                columns=result.column_names,
                execution_time_ms=execution_time,
                rows_read=result.summary.get('read_rows', 0) if result.summary else 0
            )
        except Exception as e:
            logger.error(f"Query failed: {e}")
            raise


class QueryEngine:
    """High-level query interface for common analytics queries."""
    
    def __init__(self, storage: ClickHouseStorage):
        self.storage = storage
    
    def event_count(self, event_type: Optional[str] = None,
                    start: Optional[datetime] = None,
                    end: Optional[datetime] = None) -> int:
        """Count events with optional filters."""
        conditions = []
        params = {}
        
        if event_type:
            conditions.append("event_type = %(event_type)s")
            params['event_type'] = event_type
        if start:
            conditions.append("timestamp >= %(start)s")
            params['start'] = start
        if end:
            conditions.append("timestamp <= %(end)s")
            params['end'] = end
        
        where_clause = " AND ".join(conditions) if conditions else "1=1"
        
        sql = f"SELECT count() as cnt FROM events WHERE {where_clause}"
        result = self.storage.query(sql, params)
        
        return result.rows[0]['cnt'] if result.rows else 0
    
    def unique_users(self, hours: int = 24) -> int:
        """Count unique users in the last N hours."""
        sql = """
        SELECT uniqExact(user_id) as unique_users 
        FROM events 
        WHERE timestamp >= now() - INTERVAL %(hours)s HOUR
        """
        result = self.storage.query(sql, {'hours': hours})
        return result.rows[0]['unique_users'] if result.rows else 0
    
    def top_events(self, limit: int = 10, hours: int = 24) -> List[Dict]:
        """Get top events by volume."""
        sql = """
        SELECT 
            event_type,
            count() as count,
            uniqExact(user_id) as unique_users
        FROM events 
        WHERE timestamp >= now() - INTERVAL %(hours)s HOUR
        GROUP BY event_type
        ORDER BY count DESC
        LIMIT %(limit)s
        """
        result = self.storage.query(sql, {'hours': hours, 'limit': limit})
        return result.rows
    
    def funnel_analysis(self, steps: List[str], hours: int = 24) -> List[Dict]:
        """Simple funnel analysis."""
        results = []
        
        for i, step in enumerate(steps):
            sql = """
            SELECT 
                count() as total,
                uniqExact(user_id) as unique_users
            FROM events 
            WHERE event_type = %(step)s
            AND timestamp >= now() - INTERVAL %(hours)s HOUR
            """
            result = self.storage.query(sql, {'step': step, 'hours': hours})
            
            step_data = result.rows[0] if result.rows else {'total': 0, 'unique_users': 0}
            step_data['step'] = step
            step_data['step_number'] = i + 1
            
            if i > 0 and results:
                prev_users = results[i-1]['unique_users']
                step_data['conversion_rate'] = (
                    step_data['unique_users'] / prev_users * 100
                ) if prev_users > 0 else 0
            else:
                step_data['conversion_rate'] = 100.0
            
            results.append(step_data)
        
        return results
    
    def time_series(self, event_type: str, interval: str = 'hour',
                    hours: int = 24) -> List[Dict]:
        """Get time series data for an event type."""
        interval_map = {
            'minute': 'toStartOfMinute(timestamp)',
            'hour': 'toStartOfHour(timestamp)',
            'day': 'toStartOfDay(timestamp)'
        }
        
        bucket_expr = interval_map.get(interval, 'toStartOfHour(timestamp)')
        
        sql = f"""
        SELECT 
            {bucket_expr} as time_bucket,
            count() as count,
            uniqExact(user_id) as unique_users
        FROM events 
        WHERE event_type = %(event_type)s
        AND timestamp >= now() - INTERVAL %(hours)s HOUR
        GROUP BY time_bucket
        ORDER BY time_bucket
        """
        
        result = self.storage.query(sql, {'event_type': event_type, 'hours': hours})
        return result.rows
    
    def retention(self, days: int = 7) -> Dict[str, List[float]]:
        """Calculate retention cohorts."""
        sql = """
        SELECT 
            toDate(min_timestamp) as cohort_date,
            day,
            countDistinct(user_id) as retained_users,
            initial_users
        FROM (
            SELECT 
                user_id,
                min(timestamp) as min_timestamp
            FROM events
            WHERE timestamp >= now() - INTERVAL %(days)s DAY
            GROUP BY user_id
        ) as first_events
        JOIN (
            SELECT 
                user_id,
                toDate(timestamp) as activity_date
            FROM events
            WHERE timestamp >= now() - INTERVAL %(days)s DAY
        ) as activity ON first_events.user_id = activity.user_id
        JOIN (
            SELECT 
                toDate(min_timestamp) as cohort_date,
                countDistinct(user_id) as initial_users
            FROM (
                SELECT user_id, min(timestamp) as min_timestamp
                FROM events
                WHERE timestamp >= now() - INTERVAL %(days)s DAY
                GROUP BY user_id
            )
            GROUP BY toDate(min_timestamp)
        ) as cohort_sizes ON toDate(min_timestamp) = cohort_sizes.cohort_date
        GROUP BY cohort_date, day, initial_users
        ORDER BY cohort_date, day
        """
        
        result = self.storage.query(sql, {'days': days})
        
        # Process into retention matrix
        cohorts = {}
        for row in result.rows:
            date = row['cohort_date'].strftime('%Y-%m-%d')
            day = row['day']
            retention_pct = (row['retained_users'] / row['initial_users']) * 100
            
            if date not in cohorts:
                cohorts[date] = {'initial': row['initial_users'], 'retention': []}
            
            cohorts[date]['retention'].append({
                'day': day,
                'percentage': round(retention_pct, 2),
                'users': row['retained_users']
            })
        
        return cohorts

import json
