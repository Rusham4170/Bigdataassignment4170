#!/usr/bin/env python3
"""
Kafka Consumer for Order Messages
Consumes orders from Kafka, calculates running average, implements retry logic and DLQ
"""

import json
import time
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer


# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC_NAME = 'orders'
DLQ_TOPIC = 'orders-dlq'
CONSUMER_GROUP = 'order-consumer-group'
MAX_RETRIES = 3


class OrderConsumer:
    def __init__(self):
        self.total_price = 0.0
        self.order_count = 0
        self.running_average = 0.0
        self.retry_count = {}
        
        # Load Avro schema
        schema_str = self.load_avro_schema('order.avsc')
        
        # Configure Schema Registry client
        schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
        schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        # Create Avro deserializer
        self.avro_deserializer = AvroDeserializer(
            schema_registry_client,
            schema_str,
            lambda order, ctx: order  # Convert dict to object
        )
        
        # Configure Kafka Consumer
        consumer_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': CONSUMER_GROUP,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit for retry logic
            'client.id': 'order-consumer'
        }
        self.consumer = Consumer(consumer_conf)
        
        # Configure DLQ Producer
        producer_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'dlq-producer'
        }
        self.dlq_producer = Producer(producer_conf)
        
        print("🚀 Consumer initialized successfully!")
        print(f"📡 Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"📋 Schema Registry: {SCHEMA_REGISTRY_URL}")
        print(f"📝 Topic: {TOPIC_NAME}")
        print(f"💀 DLQ Topic: {DLQ_TOPIC}")
        print(f"👥 Consumer Group: {CONSUMER_GROUP}\n")
    
    @staticmethod
    def load_avro_schema(schema_path):
        """Load Avro schema from file"""
        with open(schema_path, 'r') as f:
            return f.read()
    
    def send_to_dlq(self, message, error_reason):
        """Send failed message to Dead Letter Queue"""
        try:
            dlq_payload = {
                'original_topic': message.topic(),
                'original_partition': message.partition(),
                'original_offset': message.offset(),
                'error_reason': error_reason,
                'timestamp': int(time.time()),
                'raw_value': message.value().decode('latin-1') if message.value() else None
            }
            
            self.dlq_producer.produce(
                topic=DLQ_TOPIC,
                key=message.key(),
                value=json.dumps(dlq_payload).encode('utf-8')
            )
            self.dlq_producer.flush()
            print(f"💀 Sent to DLQ: {error_reason}")
            
        except Exception as e:
            print(f"❌ Error sending to DLQ: {e}")
    
    def process_order(self, order):
        """Process an order and update running average"""
        # Simulate potential processing failure (10% chance)
        import random
        if random.random() < 0.1:
            raise ValueError("Simulated processing failure")
        
        # Update aggregation
        self.order_count += 1
        self.total_price += order['price']
        self.running_average = self.total_price / self.order_count
        
        print(f"📦 Processed Order #{order['orderId']}: {order['product']} - ${order['price']:.2f}")
        print(f"📊 Running Average Price: ${self.running_average:.2f} (from {self.order_count} orders)")
        print(f"{'─' * 70}")
    
    def consume_messages(self):
        """Main consumer loop"""
        self.consumer.subscribe([TOPIC_NAME])
        print("🎧 Listening for messages (Press Ctrl+C to stop)...\n")
        
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition event
                        continue
                    else:
                        raise KafkaException(msg.error())
                
                # Get message key
                msg_key = msg.key().decode('utf-8') if msg.key() else None
                
                try:
                    # Deserialize message
                    order = self.avro_deserializer(
                        msg.value(),
                        SerializationContext(TOPIC_NAME, MessageField.VALUE)
                    )
                    
                    # Process order with retry logic
                    try:
                        self.process_order(order)
                        
                        # Success - reset retry count and commit offset
                        if msg_key in self.retry_count:
                            del self.retry_count[msg_key]
                        self.consumer.commit(message=msg)
                        
                    except Exception as e:
                        # Processing failure - implement retry logic
                        retry_count = self.retry_count.get(msg_key, 0)
                        
                        if retry_count < MAX_RETRIES:
                            # Retry
                            self.retry_count[msg_key] = retry_count + 1
                            print(f"⚠️  Processing failed (attempt {self.retry_count[msg_key]}/{MAX_RETRIES}): {e}")
                            print(f"🔄 Retrying order #{order['orderId']}...")
                            time.sleep(1)  # Brief delay before retry
                            # Don't commit offset - will retry on next poll
                        else:
                            # Max retries reached - send to DLQ
                            print(f"❌ Max retries reached for order #{order['orderId']}")
                            self.send_to_dlq(msg, f"Processing failed after {MAX_RETRIES} retries: {str(e)}")
                            
                            # Remove from retry tracking and commit offset
                            del self.retry_count[msg_key]
                            self.consumer.commit(message=msg)
                
                except Exception as e:
                    # Deserialization failure - send directly to DLQ
                    print(f"❌ Deserialization error: {e}")
                    self.send_to_dlq(msg, f"Deserialization failed: {str(e)}")
                    self.consumer.commit(message=msg)
        
        except KeyboardInterrupt:
            print("\n\n⏹️  Stopping consumer...")
        finally:
            print("🔒 Closing consumer...")
            self.consumer.close()
            print("✅ Consumer stopped successfully!")
            print(f"\n📊 Final Statistics:")
            print(f"   Total Orders Processed: {self.order_count}")
            print(f"   Final Average Price: ${self.running_average:.2f}")


def main():
    consumer = OrderConsumer()
    consumer.consume_messages()


if __name__ == '__main__':
    main()
