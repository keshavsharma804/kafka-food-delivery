from confluent_kafka import Consumer, KafkaError
import json
import logging
import os
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class RestaurantConsumer:
    def __init__(self, producer):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = producer
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'restaurant-service-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        })
        self.consumer.subscribe(['order_events'])
        logger.info(f"✅ Restaurant Consumer subscribed to: order_events")

    def process_order(self, order_data):
        """Process incoming order and decide accept/reject"""
        import random
        
        order_id = order_data.get('order_id')
        restaurant_name = order_data.get('restaurant_name')
        
        # Simulate restaurant decision (90% acceptance rate)
        is_accepted = random.random() < 0.9
        
        if is_accepted:
            prep_time = random.randint(15, 45)
            logger.info(f"✅ Restaurant {restaurant_name} ACCEPTED order {order_id} | Prep time: {prep_time} min")
            self.producer.send_restaurant_update(
                order_id=order_id,
                restaurant_id=order_data.get('restaurant_id'),
                restaurant_name=restaurant_name,
                status="accepted",
                estimated_prep_time=prep_time
            )
        else:
            reasons = [
                "Kitchen too busy",
                "Ingredient unavailable",
                "Closing soon",
                "Staff shortage"
            ]
            reason = random.choice(reasons)
            logger.warning(f"❌ Restaurant {restaurant_name} REJECTED order {order_id} | Reason: {reason}")
            self.producer.send_restaurant_update(
                order_id=order_id,
                restaurant_id=order_data.get('restaurant_id'),
                restaurant_name=restaurant_name,
                status="rejected",
                estimated_prep_time=0,
                rejection_reason=reason
            )

    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logger.info("🔄 Restaurant Service started consuming messages...")
        try:
            while True:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.info(f"Reached end of partition {msg.partition()}")
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                    continue
                
                try:
                    order_data = json.loads(msg.value().decode('utf-8'))
                    logger.info(f"📥 Received order: {order_data.get('order_id')}")
                    self.process_order(order_data)
                except json.JSONDecodeError as e:
                    logger.error(f"Error decoding message: {e}")
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        finally:
            self.consumer.close()
            logger.info("Consumer closed")
