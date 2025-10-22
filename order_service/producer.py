from confluent_kafka import Producer
import json
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class OrderProducer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = Producer({
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': 'order-producer',
            'acks': 'all',
            'retries': 3
        })
        logger.info(f"✅ Order Producer initialized with broker: {self.bootstrap_servers}")

    def delivery_report(self, err, msg):
        """Callback for message delivery reports"""
        if err is not None:
            logger.error(f'❌ Message delivery failed: {err}')
        else:
            logger.info(f'✅ Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')

    def send_order(self, order_dict: dict):
        """Send order event to order_events topic"""
        try:
            order_json = json.dumps(order_dict)
            self.producer.produce(
                topic='order_events',
                key=order_dict['order_id'].encode('utf-8'),
                value=order_json.encode('utf-8'),
                callback=self.delivery_report
            )
            self.producer.poll(0)
            logger.info(f"📤 Order {order_dict['order_id']} sent to Kafka topic: order_events")
            return True
        except Exception as e:
            logger.error(f"❌ Error sending order to Kafka: {str(e)}")
            return False

    def flush(self):
        """Wait for all messages to be delivered"""
        self.producer.flush()
