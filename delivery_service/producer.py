from confluent_kafka import Producer
import json
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DeliveryProducer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = Producer({
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': 'delivery-producer'
        })
        logger.info(f"✅ Delivery Producer initialized")

    def delivery_report(self, err, msg):
        if err is not None:
            logger.error(f'❌ Message delivery failed: {err}')

    def send_delivery_update(self, order_id, partner_id, partner_name, partner_phone, status, estimated_time, location=None):
        """Send delivery tracking update to delivery_tracking topic"""
        try:
            if location is None:
                # Default location if not provided
                import random
                location = {
                    'latitude': 40.7128 + random.uniform(-0.01, 0.01),
                    'longitude': -74.0060 + random.uniform(-0.01, 0.01)
                }
            
            update = {
                'order_id': order_id,
                'delivery_partner_id': partner_id,
                'delivery_partner_name': partner_name,
                'delivery_partner_phone': partner_phone,
                'status': status,
                'current_location': location,
                'estimated_delivery_time': estimated_time,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            update_json = json.dumps(update)
            self.producer.produce(
                topic='delivery_tracking',
                key=order_id.encode('utf-8'),
                value=update_json.encode('utf-8'),
                callback=self.delivery_report
            )
            self.producer.poll(0)
            
            if status == "in_transit":
                logger.info(f"📍 GPS Update - Order {order_id}: Lat {location['latitude']:.4f}, Lon {location['longitude']:.4f} | ETA: {estimated_time} min")
            else:
                logger.info(f"📤 Delivery update sent for order {order_id}: {status}")
            
        except Exception as e:
            logger.error(f"❌ Error sending delivery update: {str(e)}")

    def flush(self):
        self.producer.flush()
