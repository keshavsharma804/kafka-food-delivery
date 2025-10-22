from confluent_kafka import Consumer, KafkaError
import json
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class NotificationConsumer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'notification-service-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        })
        # Subscribe to all topics
        self.consumer.subscribe(['order_events', 'restaurant_updates', 'delivery_tracking'])
        self.notifications = []
        logger.info(f"✅ Notification Consumer subscribed to all topics")

    def format_notification(self, topic, data):
        """Format notification message based on topic and data"""
        order_id = data.get('order_id', 'N/A')
        
        if topic == 'order_events':
            customer_name = data.get('customer_name', 'Customer')
            restaurant_name = data.get('restaurant_name', 'Restaurant')
            total_amount = data.get('total_amount', 0)
            return f"🛍️ NEW ORDER | {customer_name} placed order {order_id} at {restaurant_name} | Total: ${total_amount:.2f}"
        
        elif topic == 'restaurant_updates':
            restaurant_name = data.get('restaurant_name', 'Restaurant')
            status = data.get('status', 'unknown')
            
            if status == 'accepted':
                prep_time = data.get('estimated_prep_time', 'N/A')
                return f"✅ ORDER ACCEPTED | {restaurant_name} accepted order {order_id} | Prep time: {prep_time} min"
            elif status == 'rejected':
                reason = data.get('rejection_reason', 'Unknown reason')
                return f"❌ ORDER REJECTED | {restaurant_name} rejected order {order_id} | Reason: {reason}"
        
        elif topic == 'delivery_tracking':
            partner_name = data.get('delivery_partner_name', 'Driver')
            status = data.get('status', 'unknown')
            location = data.get('current_location', {})
            eta = data.get('estimated_delivery_time', 'N/A')
            
            if status == 'assigned':
                return f"🚗 DRIVER ASSIGNED | {partner_name} assigned to order {order_id} | ETA: {eta} min"
            elif status == 'picked_up':
                return f"📦 ORDER PICKED UP | {partner_name} picked up order {order_id} | ETA: {eta} min"
            elif status == 'in_transit':
                lat = location.get('latitude', 0)
                lon = location.get('longitude', 0)
                return f"📍 LIVE TRACKING | Order {order_id} at ({lat:.4f}, {lon:.4f}) | ETA: {eta} min"
            elif status == 'delivered':
                return f"✅ DELIVERED | Order {order_id} delivered successfully by {partner_name}"
        
        return f"📢 Event from {topic} for order {order_id}"

    def process_message(self, topic, data):
        """Process and log notification"""
        notification_msg = self.format_notification(topic, data)
        
        notification = {
            'notification_id': f"NOTIF-{len(self.notifications) + 1}",
            'order_id': data.get('order_id', 'N/A'),
            'event_type': topic,
            'message': notification_msg,
            'timestamp': datetime.utcnow().isoformat()
        }
        
        self.notifications.append(notification)
        logger.info(f"🔔 {notification_msg}")

    def start_consuming(self):
        """Start consuming messages from all topics"""
        logger.info("🔄 Notification Service started consuming from all topics...")
        logger.info("=" * 100)
        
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
                    self.process_message(topic, data)
                except json.JSONDecodeError as e:
                    logger.error(f"Error decoding message: {e}")
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        finally:
            self.consumer.close()
            logger.info("Consumer closed")
