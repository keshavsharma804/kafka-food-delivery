from confluent_kafka import Consumer, KafkaError
import json
import logging
import os
import threading
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DeliveryConsumer:
    def __init__(self, producer):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = producer
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'delivery-service-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        })
        self.consumer.subscribe(['restaurant_updates'])
        self.active_deliveries = {}
        logger.info(f"✅ Delivery Consumer subscribed to: restaurant_updates")

    def assign_delivery(self, restaurant_update):
        """Assign delivery partner when restaurant accepts order"""
        order_id = restaurant_update.get('order_id')
        status = restaurant_update.get('status')
        
        if status == 'accepted':
            import random
            
            # Generate delivery partner
            partner_id = f"DP{random.randint(1000, 9999)}"
            partner_name = f"Driver {random.choice(['John', 'Alice', 'Bob', 'Sarah', 'Mike', 'Emma'])}"
            partner_phone = f"+1-555-{random.randint(1000, 9999)}"
            
            logger.info(f"🚗 Delivery partner {partner_name} assigned to order {order_id}")
            
            # Send initial assignment
            self.producer.send_delivery_update(
                order_id=order_id,
                partner_id=partner_id,
                partner_name=partner_name,
                partner_phone=partner_phone,
                status="assigned",
                estimated_time=restaurant_update.get('estimated_prep_time', 30) + random.randint(10, 20)
            )
            
            # Start live tracking in background thread
            self.active_deliveries[order_id] = {
                'partner_id': partner_id,
                'partner_name': partner_name,
                'partner_phone': partner_phone
            }
            
            tracking_thread = threading.Thread(
                target=self.simulate_delivery_tracking,
                args=(order_id, partner_id, partner_name, partner_phone),
                daemon=True
            )
            tracking_thread.start()

    def simulate_delivery_tracking(self, order_id, partner_id, partner_name, partner_phone):
        """Simulate live GPS tracking of delivery"""
        import time
        from location_simulator import LocationSimulator
        
        simulator = LocationSimulator()
        
        # Wait for food preparation (simulated)
        prep_time = 5  # seconds in simulation
        time.sleep(prep_time)
        
        # Picked up from restaurant
        logger.info(f"📦 Order {order_id} picked up by {partner_name}")
        self.producer.send_delivery_update(
            order_id=order_id,
            partner_id=partner_id,
            partner_name=partner_name,
            partner_phone=partner_phone,
            status="picked_up",
            estimated_time=15
        )
        
        time.sleep(2)
        
        # In transit with live location updates
        logger.info(f"🚴 Order {order_id} in transit")
        for i in range(10):  # 10 location updates
            location = simulator.get_next_location()
            self.producer.send_delivery_update(
                order_id=order_id,
                partner_id=partner_id,
                partner_name=partner_name,
                partner_phone=partner_phone,
                status="in_transit",
                estimated_time=max(1, 15 - i),
                location=location
            )
            time.sleep(2)  # Update every 2 seconds
        
        # Delivered
        logger.info(f"✅ Order {order_id} delivered successfully by {partner_name}")
        self.producer.send_delivery_update(
            order_id=order_id,
            partner_id=partner_id,
            partner_name=partner_name,
            partner_phone=partner_phone,
            status="delivered",
            estimated_time=0
        )
        
        # Remove from active deliveries
        if order_id in self.active_deliveries:
            del self.active_deliveries[order_id]

    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logger.info("🔄 Delivery Service started consuming messages...")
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
                    restaurant_update = json.loads(msg.value().decode('utf-8'))
                    logger.info(f"📥 Received restaurant update for order: {restaurant_update.get('order_id')}")
                    self.assign_delivery(restaurant_update)
                except json.JSONDecodeError as e:
                    logger.error(f"Error decoding message: {e}")
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        finally:
            self.consumer.close()
            logger.info("Consumer closed")
