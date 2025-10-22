from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from confluent_kafka import Consumer, KafkaError
import json
import logging
import os
import threading
from datetime import datetime, timedelta
from collections import defaultdict
import time
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Analytics Service", version="1.0.0")
Instrumentator().instrument(app).expose(app)
requests_total = Counter('requests_total', 'Total HTTP requests', ['method', 'endpoint'])
requests_duration = Histogram('request_duration_seconds', 'HTTP request duration')
active_connections = Gauge('active_connections', 'Active connections')

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Analytics storage
analytics_data = {
    'total_orders': 0,
    'total_accepted': 0,
    'total_rejected': 0,
    'total_delivered': 0,
    'orders_per_restaurant': defaultdict(int),
    'avg_delivery_time': {},
    'orders_per_hour': defaultdict(int),
    'active_deliveries': 0,
    'revenue_total': 0.0,
    'revenue_per_restaurant': defaultdict(float),
    'acceptance_rate': 0.0,
    'delivery_times': []
}

class AnalyticsConsumer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'analytics-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        })
        self.consumer.subscribe(['order_events', 'restaurant_updates', 'delivery_tracking'])
        self.order_timestamps = {}
        logger.info("✅ Analytics Consumer initialized")

    def process_order_event(self, data):
        """Process new order"""
        analytics_data['total_orders'] += 1
        restaurant = data.get('restaurant_name')
        amount = data.get('total_amount', 0)
        
        analytics_data['orders_per_restaurant'][restaurant] += 1
        analytics_data['revenue_total'] += amount
        analytics_data['revenue_per_restaurant'][restaurant] += amount
        
        # Track order start time
        order_id = data.get('order_id')
        self.order_timestamps[order_id] = datetime.fromisoformat(data.get('timestamp'))
        
        # Orders per hour
        hour = datetime.utcnow().strftime('%Y-%m-%d %H:00')
        analytics_data['orders_per_hour'][hour] += 1
        
        logger.info(f"📊 Analytics: Order tracked | Total Orders: {analytics_data['total_orders']}")

    def process_restaurant_update(self, data):
        """Process restaurant decision"""
        status = data.get('status')
        restaurant = data.get('restaurant_name')
        
        if status == 'accepted':
            analytics_data['total_accepted'] += 1
        elif status == 'rejected':
            analytics_data['total_rejected'] += 1
        
        # Calculate acceptance rate
        total_processed = analytics_data['total_accepted'] + analytics_data['total_rejected']
        if total_processed > 0:
            analytics_data['acceptance_rate'] = (analytics_data['total_accepted'] / total_processed) * 100
        
        logger.info(f"📊 Analytics: Acceptance Rate: {analytics_data['acceptance_rate']:.1f}%")

    def process_delivery_tracking(self, data):
        """Process delivery updates"""
        status = data.get('status')
        order_id = data.get('order_id')
        
        if status == 'in_transit':
            analytics_data['active_deliveries'] = max(1, analytics_data['active_deliveries'] + 1)
        elif status == 'delivered':
            analytics_data['total_delivered'] += 1
            analytics_data['active_deliveries'] = max(0, analytics_data['active_deliveries'] - 1)
            
            # Calculate delivery time
            if order_id in self.order_timestamps:
                start_time = self.order_timestamps[order_id]
                delivery_time = (datetime.utcnow() - start_time).total_seconds() / 60
                analytics_data['delivery_times'].append(delivery_time)
                
                # Keep only last 100 delivery times
                if len(analytics_data['delivery_times']) > 100:
                    analytics_data['delivery_times'] = analytics_data['delivery_times'][-100:]
                
                # Calculate average
                avg_time = sum(analytics_data['delivery_times']) / len(analytics_data['delivery_times'])
                analytics_data['avg_delivery_time'] = round(avg_time, 2)
                
                logger.info(f"📊 Analytics: Avg Delivery Time: {avg_time:.1f} min")

    def start_consuming(self):
        """Start consuming and analyzing"""
        logger.info("🔄 Analytics Service started consuming...")
        try:
            while True:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                    continue
                
                try:
                    topic = msg.topic()
                    data = json.loads(msg.value().decode('utf-8'))
                    
                    if topic == 'order_events':
                        self.process_order_event(data)
                    elif topic == 'restaurant_updates':
                        self.process_restaurant_update(data)
                    elif topic == 'delivery_tracking':
                        self.process_delivery_tracking(data)
                        
                except json.JSONDecodeError as e:
                    logger.error(f"Error decoding message: {e}")
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted")
        finally:
            self.consumer.close()

analytics_consumer = AnalyticsConsumer()

@app.on_event("startup")
async def startup_event():
    logger.info("🚀 Analytics Service started")
    consumer_thread = threading.Thread(target=analytics_consumer.start_consuming, daemon=True)
    consumer_thread.start()

@app.get("/")
async def root():
    return {"service": "Analytics Service", "status": "running", "version": "1.0.0"}

@app.get("/api/analytics")
async def get_analytics():
    """Get real-time analytics"""
    return {
        "summary": {
            "total_orders": analytics_data['total_orders'],
            "total_accepted": analytics_data['total_accepted'],
            "total_rejected": analytics_data['total_rejected'],
            "total_delivered": analytics_data['total_delivered'],
            "active_deliveries": analytics_data['active_deliveries'],
            "acceptance_rate": round(analytics_data['acceptance_rate'], 2),
            "avg_delivery_time": analytics_data.get('avg_delivery_time', 0),
            "total_revenue": round(analytics_data['revenue_total'], 2)
        },
        "restaurant_metrics": {
            "orders_per_restaurant": dict(analytics_data['orders_per_restaurant']),
            "revenue_per_restaurant": {k: round(v, 2) for k, v in analytics_data['revenue_per_restaurant'].items()}
        },
        "time_series": {
            "orders_per_hour": dict(analytics_data['orders_per_hour'])
        }
    }

@app.get("/api/analytics/top-restaurants")
async def get_top_restaurants(limit: int = 5):
    """Get top restaurants by order count"""
    sorted_restaurants = sorted(
        analytics_data['orders_per_restaurant'].items(),
        key=lambda x: x[1],
        reverse=True
    )[:limit]
    return {"top_restaurants": [{"name": k, "orders": v} for k, v in sorted_restaurants]}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)


@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint"""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)