"""
Kafka Consumer with Avro Deserialization, Retry Logic, DLQ, and Real-time Aggregation
Consumes order messages and calculates running average of prices
"""

from confluent_kafka import Consumer, Producer, KafkaError
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import json
import time

# Configuration
KAFKA_BROKER = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC = 'orders'
DLQ_TOPIC = 'orders-dlq'
GROUP_ID = 'order-consumer-group'
MAX_RETRIES = 3

# Avro Schema
AVRO_SCHEMA = """
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "product", "type": "string"},
    {"name": "price", "type": "float"}
  ]
}
"""


class OrderProcessor:
    """Processes orders with retry logic and running average calculation"""
    
    def __init__(self):
        self.total_price = 0.0
        self.order_count = 0
        self.retry_count = {}
        self.dlq_producer = None
        
    def init_dlq_producer(self):
        """Initialize DLQ producer"""
        producer_conf = {'bootstrap.servers': KAFKA_BROKER}
        self.dlq_producer = Producer(producer_conf)
        
    def calculate_running_average(self, price):
        """Update and return running average"""
        self.order_count += 1
        self.total_price += price
        return self.total_price / self.order_count
    
    def process_order(self, order):
        """
        Process order with simulated failure for demonstration
        Raises exception for orders with orderId ending in '5' to demonstrate retry
        """
        order_id = order['orderId']
        
        # Simulate occasional processing failure for demo purposes
        if order_id.endswith('5') and self.retry_count.get(order_id, 0) < 2:
            raise Exception(f"Simulated temporary failure for order {order_id}")
        
        # Process successfully
        avg_price = self.calculate_running_average(order['price'])
        
        print(f"\n{'='*60}")
        print(f"✅ PROCESSED ORDER:")
        print(f"   Order ID: {order['orderId']}")
        print(f"   Product: {order['product']}")
        print(f"   Price: ${order['price']:.2f}")
        print(f"📊 RUNNING AVERAGE: ${avg_price:.2f} (from {self.order_count} orders)")
        print(f"{'='*60}")
        
        # Clear retry count on success
        if order_id in self.retry_count:
            del self.retry_count[order_id]
    
    def handle_retry(self, order, error):
        """Handle retry logic"""
        order_id = order['orderId']
        self.retry_count[order_id] = self.retry_count.get(order_id, 0) + 1
        
        if self.retry_count[order_id] < MAX_RETRIES:
            print(f"⚠️  Retry {self.retry_count[order_id]}/{MAX_RETRIES} for order {order_id}: {error}")
            time.sleep(1)  # Backoff before retry
            return True  # Continue retrying
        else:
            print(f"❌ Max retries reached for order {order_id}. Sending to DLQ...")
            self.send_to_dlq(order, error)
            del self.retry_count[order_id]
            return False  # Stop retrying
    
    def send_to_dlq(self, order, error):
        """Send failed message to Dead Letter Queue"""
        dlq_message = {
            'original_message': order,
            'error': str(error),
            'timestamp': time.time(),
            'retry_count': self.retry_count.get(order['orderId'], 0)
        }
        
        self.dlq_producer.produce(
            topic=DLQ_TOPIC,
            key=order['orderId'],
            value=json.dumps(dlq_message).encode('utf-8'),
            callback=lambda err, msg: print(f"📮 Sent to DLQ: Order {order['orderId']}")
        )
        self.dlq_producer.flush()


def main():
    # Schema Registry Client
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    
    # Avro Deserializer
    avro_deserializer = AvroDeserializer(
        schema_registry_client,
        AVRO_SCHEMA,
        lambda data, ctx: data
    )
    
    # Consumer Configuration
    consumer_conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False  # Manual commit for retry control
    }
    
    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC])
    
    processor = OrderProcessor()
    processor.init_dlq_producer()
    
    print("🚀 Starting Kafka Consumer...")
    print(f"📥 Consuming from topic: {TOPIC}")
    print(f"📮 DLQ topic: {DLQ_TOPIC}\n")
    
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"❌ Consumer error: {msg.error()}")
                    continue
            
            try:
                # Deserialize message
                order = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC, MessageField.VALUE)
                )
                
                # Process with retry logic
                max_attempts = MAX_RETRIES + 1
                for attempt in range(max_attempts):
                    try:
                        processor.process_order(order)
                        consumer.commit(msg)
                        break
                    except Exception as e:
                        if attempt < MAX_RETRIES:
                            should_retry = processor.handle_retry(order, e)
                            if not should_retry:
                                consumer.commit(msg)
                                break
                        else:
                            consumer.commit(msg)
                            break
                            
            except Exception as e:
                print(f"❌ Error deserializing message: {e}")
                consumer.commit(msg)
                
    except KeyboardInterrupt:
        print("\n⏹️  Shutting down consumer...")
    finally:
        consumer.close()
        if processor.dlq_producer:
            processor.dlq_producer.flush()
        print("✅ Consumer closed")


if __name__ == '__main__':
    main()