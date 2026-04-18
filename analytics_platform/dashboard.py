"""
Web dashboard for real-time analytics.
"""

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, Optional

from flask import Flask, render_template, jsonify, request
from flask_cors import CORS

from .storage import ClickHouseStorage, QueryEngine
from .ingestion import KafkaIngestion

logger = logging.getLogger(__name__)


class AnalyticsDashboard:
    """Real-time analytics dashboard server."""
    
    def __init__(self, storage: ClickHouseStorage, ingestion: Optional[KafkaIngestion] = None,
                 port: int = 5000, debug: bool = False):
        self.storage = storage
        self.query_engine = QueryEngine(storage)
        self.ingestion = ingestion
        self.port = port
        self.debug = debug
        self.app = Flask(__name__)
        CORS(self.app)
        self._setup_routes()
        self._realtime_metrics: Dict[str, Any] = {
            'events_per_second': 0,
            'total_events': 0,
            'active_users': 0
        }
    
    def _setup_routes(self):
        """Setup dashboard API routes."""
        
        @self.app.route('/')
        def index():
            return render_template_string(DASHBOARD_HTML)
        
        @self.app.route('/api/health')
        def health():
            return jsonify({
                'status': 'healthy',
                'timestamp': datetime.now().isoformat(),
                'storage_connected': self.storage.client is not None
            })
        
        @self.app.route('/api/metrics/realtime')
        def realtime_metrics():
            return jsonify(self._realtime_metrics)
        
        @self.app.route('/api/events/count')
        def event_count():
            hours = request.args.get('hours', 24, type=int)
            event_type = request.args.get('type')
            count = self.query_engine.event_count(
                event_type=event_type,
                start=datetime.now() - timedelta(hours=hours)
            )
            return jsonify({'count': count, 'hours': hours, 'type': event_type})
        
        @self.app.route('/api/users/unique')
        def unique_users():
            hours = request.args.get('hours', 24, type=int)
            count = self.query_engine.unique_users(hours=hours)
            return jsonify({'unique_users': count, 'hours': hours})
        
        @self.app.route('/api/events/top')
        def top_events():
            limit = request.args.get('limit', 10, type=int)
            hours = request.args.get('hours', 24, type=int)
            events = self.query_engine.top_events(limit=limit, hours=hours)
            return jsonify({'events': events, 'hours': hours})
        
        @self.app.route('/api/funnel')
        def funnel():
            steps = request.args.getlist('step')
            hours = request.args.get('hours', 24, type=int)
            if not steps:
                steps = ['page_view', 'signup', 'purchase']
            funnel_data = self.query_engine.funnel_analysis(steps, hours=hours)
            return jsonify({'funnel': funnel_data, 'hours': hours})
        
        @self.app.route('/api/timeseries/<event_type>')
        def timeseries(event_type: str):
            interval = request.args.get('interval', 'hour')
            hours = request.args.get('hours', 24, type=int)
            data = self.query_engine.time_series(event_type, interval, hours)
            return jsonify({'data': data, 'event_type': event_type, 'interval': interval})
        
        @self.app.route('/api/lag')
        def consumer_lag():
            if not self.ingestion:
                return jsonify({'error': 'Ingestion not configured'}), 400
            
            topic = request.args.get('topic', 'events')
            lag = self.ingestion.get_lag(topic)
            total_lag = sum(lag.values()) if lag else 0
            
            return jsonify({
                'topic': topic,
                'lag_by_partition': lag,
                'total_lag': total_lag
            })
    
    def run(self):
        """Start the dashboard server."""
        logger.info(f"Starting dashboard on port {self.port}")
        self.app.run(host='0.0.0.0', port=self.port, debug=self.debug)
    
    def update_realtime_metrics(self, metrics: Dict[str, Any]):
        """Update real-time metrics for display."""
        self._realtime_metrics.update(metrics)


# Simple dashboard HTML template
DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Real-Time Analytics Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; margin: 0; padding: 20px; background: #f5f5f5; }
        .header { background: #fff; padding: 20px; border-radius: 8px; margin-bottom: 20px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .header h1 { margin: 0; color: #333; }
        .metrics { display: grid; grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); gap: 20px; margin-bottom: 20px; }
        .metric-card { background: #fff; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .metric-value { font-size: 32px; font-weight: bold; color: #4CAF50; }
        .metric-label { color: #666; margin-top: 5px; }
        .chart-container { background: #fff; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 20px; }
        .chart-title { font-size: 18px; font-weight: 600; margin-bottom: 15px; color: #333; }
        .status { display: inline-block; padding: 4px 12px; border-radius: 12px; font-size: 12px; font-weight: 600; }
        .status-healthy { background: #d4edda; color: #155724; }
        .status-degraded { background: #fff3cd; color: #856404; }
        .refresh-btn { background: #4CAF50; color: white; border: none; padding: 10px 20px; border-radius: 4px; cursor: pointer; }
        .refresh-btn:hover { background: #45a049; }
    </style>
</head>
<body>
    <div class="header">
        <div style="display: flex; justify-content: space-between; align-items: center;">
            <div>
                <h1>📊 Real-Time Analytics Dashboard</h1>
                <p style="color: #666; margin: 5px 0 0 0;">ClickHouse + Kafka Analytics Platform</p>
            </div>
            <div>
                <span id="health-status" class="status status-healthy">● Healthy</span>
                <button class="refresh-btn" onclick="refreshData()" style="margin-left: 10px;">Refresh</button>
            </div>
        </div>
    </div>

    <div class="metrics">
        <div class="metric-card">
            <div class="metric-value" id="total-events">-</div>
            <div class="metric-label">Events (24h)</div>
        </div>
        <div class="metric-card">
            <div class="metric-value" id="unique-users">-</div>
            <div class="metric-label">Unique Users (24h)</div>
        </div>
        <div class="metric-card">
            <div class="metric-value" id="events-per-sec">-</div>
            <div class="metric-label">Events/sec</div>
        </div>
        <div class="metric-card">
            <div class="metric-value" id="consumer-lag">-</div>
            <div class="metric-label">Consumer Lag</div>
        </div>
    </div>

    <div class="chart-container">
        <div class="chart-title">Top Events</div>
        <canvas id="topEventsChart"></canvas>
    </div>

    <div class="chart-container">
        <div class="chart-title">Event Timeline</div>
        <canvas id="timelineChart"></canvas>
    </div>

    <script>
        const charts = {};
        
        async function fetchData(endpoint) {
            try {
                const response = await fetch(`/api/${endpoint}`);
                return await response.json();
            } catch (e) {
                console.error(`Failed to fetch ${endpoint}:`, e);
                return null;
            }
        }

        async function refreshData() {
            // Update metrics
            const [countData, usersData, lagData] = await Promise.all([
                fetchData('events/count?hours=24'),
                fetchData('users/unique?hours=24'),
                fetchData('lag')
            ]);

            if (countData) document.getElementById('total-events').textContent = countData.count.toLocaleString();
            if (usersData) document.getElementById('unique-users').textContent = usersData.unique_users.toLocaleString();
            if (lagData) document.getElementById('consumer-lag').textContent = lagData.total_lag.toLocaleString();

            // Update top events chart
            const topEvents = await fetchData('events/top?limit=10');
            if (topEvents && topEvents.events) {
                updateTopEventsChart(topEvents.events);
            }

            // Update timeline chart
            const timeline = await fetchData('timeseries/page_view?interval=hour&hours=24');
            if (timeline && timeline.data) {
                updateTimelineChart(timeline.data);
            }

            // Update health status
            const health = await fetchData('health');
            if (health) {
                const statusEl = document.getElementById('health-status');
                statusEl.textContent = health.status === 'healthy' ? '● Healthy' : '● Degraded';
                statusEl.className = `status ${health.status === 'healthy' ? 'status-healthy' : 'status-degraded'}`;
            }
        }

        function updateTopEventsChart(events) {
            const ctx = document.getElementById('topEventsChart').getContext('2d');
            
            if (charts.topEvents) {
                charts.topEvents.destroy();
            }
            
            charts.topEvents = new Chart(ctx, {
                type: 'bar',
                data: {
                    labels: events.map(e => e.event_type),
                    datasets: [{
                        label: 'Event Count',
                        data: events.map(e => e.count),
                        backgroundColor: 'rgba(76, 175, 80, 0.8)',
                        borderColor: 'rgba(76, 175, 80, 1)',
                        borderWidth: 1
                    }]
                },
                options: {
                    responsive: true,
                    scales: {
                        y: { beginAtZero: true }
                    }
                }
            });
        }

        function updateTimelineChart(data) {
            const ctx = document.getElementById('timelineChart').getContext('2d');
            
            if (charts.timeline) {
                charts.timeline.destroy();
            }
            
            charts.timeline = new Chart(ctx, {
                type: 'line',
                data: {
                    labels: data.map(d => new Date(d.time_bucket).toLocaleTimeString()),
                    datasets: [{
                        label: 'Events',
                        data: data.map(d => d.count),
                        borderColor: 'rgba(33, 150, 243, 1)',
                        backgroundColor: 'rgba(33, 150, 243, 0.1)',
                        fill: true,
                        tension: 0.4
                    }, {
                        label: 'Unique Users',
                        data: data.map(d => d.unique_users),
                        borderColor: 'rgba(255, 152, 0, 1)',
                        backgroundColor: 'rgba(255, 152, 0, 0.1)',
                        fill: true,
                        tension: 0.4
                    }]
                },
                options: {
                    responsive: true,
                    scales: {
                        y: { beginAtZero: true }
                    }
                }
            });
        }

        // Initial load and auto-refresh
        refreshData();
        setInterval(refreshData, 30000); // Refresh every 30 seconds
    </script>
</body>
</html>
"""


def render_template_string(html: str, **kwargs) -> str:
    """Simple template rendering."""
    return html

from flask import render_template_string
