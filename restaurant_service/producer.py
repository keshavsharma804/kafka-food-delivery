from confluent_kafka import Producer
import json
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class RestaurantProducer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = Producer({
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': 'restaurant-producer'
        })
        logger.info(f"✅ Restaurant Producer initialized")

    def delivery_report(self, err, msg):
        if err is not None:
            logger.error(f'❌ Message delivery failed: {err}')
        else:
            logger.info(f'✅ Restaurant update delivered to {msg.topic()}')

    def send_restaurant_update(self, order_id, restaurant_id, restaurant_name, status, estimated_prep_time, rejection_reason=None):
        """Send restaurant decision to restaurant_updates topic"""
        try:
            update = {
                'order_id': order_id,
                'restaurant_id': restaurant_id,
                'restaurant_name': restaurant_name,
                'status': status,
                'estimated_prep_time': estimated_prep_time,
                'rejection_reason': rejection_reason,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            update_json = json.dumps(update)
            self.producer.produce(
                topic='restaurant_updates',
                key=order_id.encode('utf-8'),
                value=update_json.encode('utf-8'),
                callback=self.delivery_report
            )
            self.producer.poll(0)
            logger.info(f"📤 Restaurant update sent for order {order_id}: {status}")
            
        except Exception as e:
            logger.error(f"❌ Error sending restaurant update: {str(e)}")

    def flush(self):
        self.producer.flush()
