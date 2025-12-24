#!/usr/bin/env python3
"""
Real-Time Data Pipeline & Analytics
Streaming data processing with Kafka, Spark, and real-time Plotly dashboards.
Author: Sahil Rao
Version: 1.0.0
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Callable, Any
from collections import deque
from dataclasses import dataclass, asdict
import threading
import queue
import random
import statistics

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class DataPoint:
    """Single data point in the stream"""
    timestamp: float
    source_id: str
    value: float
    metadata: Dict[str, Any] = None


class StreamBuffer:
    """Circular buffer for streaming data"""

    def __init__(self, window_size: int = 100):
        self.buffer = deque(maxlen=window_size)
        self.lock = threading.Lock()

    def append(self, data_point: DataPoint):
        """Add data point to buffer"""
        with self.lock:
            self.buffer.append(data_point)

    def get_window(self) -> List[DataPoint]:
        """Get current window of data"""
        with self.lock:
            return list(self.buffer)

    def get_stats(self) -> Dict[str, float]:
        """Calculate statistics on current window"""
        with self.lock:
            if not self.buffer:
                return {}
            values = [dp.value for dp in self.buffer]
            return {
                'mean': statistics.mean(values),
                'median': statistics.median(values),
                'stdev': statistics.stdev(values) if len(values) > 1 else 0,
                'min': min(values),
                'max': max(values),
                'count': len(values)
            }


class StreamAggregator:
    """Aggregates streams by time windows"""

    def __init__(self, window_duration: int = 60):
        self.window_duration = window_duration
        self.windows = {}
        self.lock = threading.Lock()

    def add_point(self, point: DataPoint):
        """Add point to appropriate window"""
        window_key = int(point.timestamp // self.window_duration)
        with self.lock:
            if window_key not in self.windows:
                self.windows[window_key] = []
            self.windows[window_key].append(point)

    def get_aggregation(self, window_key: int) -> Dict[str, Any]:
        """Get aggregated data for a window"""
        with self.lock:
            if window_key not in self.windows:
                return None
            points = self.windows[window_key]
            values = [p.value for p in points]
            return {
                'window': window_key,
                'count': len(points),
                'sum': sum(values),
                'mean': sum(values) / len(values) if values else 0,
                'min': min(values) if values else 0,
                'max': max(values) if values else 0,
            }


class DataTransformer:
    """Transforms and enriches streaming data"""

    def __init__(self):
        self.transformations: List[Callable] = []

    def add_transformation(self, func: Callable):
        """Add transformation function"""
        self.transformations.append(func)

    def apply(self, data_point: DataPoint) -> DataPoint:
        """Apply all transformations"""
        current = data_point
        for transform in self.transformations:
            current = transform(current)
        return current


class RealTimeAnalytics:
    """Real-time analytics engine"""

    def __init__(self, buffer_size: int = 1000):
        self.buffer = StreamBuffer(buffer_size)
        self.aggregator = StreamAggregator()
        self.transformer = DataTransformer()
        self.metrics = {}

    def process_stream(self, data_stream: queue.Queue):
        """Main processing loop"""
        while True:
            try:
                data_point = data_stream.get(timeout=1)
                transformed = self.transformer.apply(data_point)
                self.buffer.append(transformed)
                self.aggregator.add_point(transformed)
                self.update_metrics()
            except queue.Empty:
                continue

    def update_metrics(self):
        """Update performance metrics"""
        window_data = self.buffer.get_window()
        if window_data:
            self.metrics = {
                'total_points': len(window_data),
                'avg_value': sum(d.value for d in window_data) / len(window_data),
                'last_updated': datetime.now().isoformat(),
            }

    def get_dashboard_data(self) -> Dict[str, Any]:
        """Get data formatted for dashboard"""
        stats = self.buffer.get_stats()
        return {
            'metrics': self.metrics,
            'stats': stats,
            'latest_points': [asdict(dp) for dp in list(self.buffer.get_window())[-10:]],
        }


class StreamProducer:
    """Simulated data producer"""

    def __init__(self, source_id: str, data_queue: queue.Queue):
        self.source_id = source_id
        self.data_queue = data_queue
        self.running = False

    def start(self):
        """Start producing data"""
        self.running = True
        thread = threading.Thread(target=self._produce, daemon=True)
        thread.start()

    def _produce(self):
        """Generate and queue data points"""
        while self.running:
            point = DataPoint(
                timestamp=datetime.now().timestamp(),
                source_id=self.source_id,
                value=random.gauss(100, 15),  # Gaussian distribution
            )
            self.data_queue.put(point)
            asyncio.run(asyncio.sleep(0.1))

    def stop(self):
        """Stop producing"""
        self.running = False


if __name__ == "__main__":
    # Initialize system
    data_queue = queue.Queue(maxsize=10000)
    analytics = RealTimeAnalytics()

    # Start data producer
    producer = StreamProducer("sensor_1", data_queue)
    producer.start()

    # Start processing
    processing_thread = threading.Thread(
        target=analytics.process_stream,
        args=(data_queue,),
        daemon=True
    )
    processing_thread.start()

    # Simulate dashboard access
    for i in range(5):
        asyncio.run(asyncio.sleep(2))
        dashboard = analytics.get_dashboard_data()
        print(f"\nDashboard Update {i+1}:")
        print(json.dumps(dashboard, indent=2, default=str))

    producer.stop()
