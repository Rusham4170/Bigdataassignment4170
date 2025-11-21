#!/usr/bin/env python3
"""
Kafka Producer for Order Messages
Generates random orders and sends them to Kafka using Avro serialization
"""

import json
import random
import time
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer


# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC_NAME = 'orders'

# Sample products
PRODUCTS = ['Laptop', 'Mouse', 'Keyboard', 'Monitor', 'Headphones', 'Webcam', 'USB Cable', 'Charger']


def load_avro_schema(schema_path):
    """Load Avro schema from file"""
    with open(schema_path, 'r') as f:
        return f.read()


def delivery_report(err, msg):
    """Callback for message delivery reports"""
    if err is not None:
        print(f'❌ Message delivery failed: {err}')
    else:
        print(f'✅ Message delivered to {msg.topic()} [partition {msg.partition()}] at offset {msg.offset()}')


def create_order(order_id):
    """Generate a random order"""
    return {
        'orderId': str(order_id),
        'product': random.choice(PRODUCTS),
        'price': round(random.uniform(10.0, 500.0), 2)
    }


def main():
    print("🚀 Starting Kafka Producer...")
    print(f"📡 Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"📋 Schema Registry: {SCHEMA_REGISTRY_URL}")
    print(f"📝 Topic: {TOPIC_NAME}\n")

    # Load Avro schema
    schema_str = load_avro_schema('order.avsc')
    
    # Configure Schema Registry client
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    
    # Create Avro serializer
    avro_serializer = AvroSerializer(
        schema_registry_client,
        schema_str,
        lambda order, ctx: order  # Convert object to dict
    )
    
    # Configure Kafka Producer
    producer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'order-producer'
    }
    producer = Producer(producer_conf)
    
    try:
        order_id = 1000
        print("📦 Producing orders (Press Ctrl+C to stop)...\n")
        
        while True:
            # Create order
            order = create_order(order_id)
            print(f"📤 Sending Order #{order['orderId']}: {order['product']} - ${order['price']:.2f}")
            
            # Serialize and send
            try:
                serialized_value = avro_serializer(
                    order,
                    SerializationContext(TOPIC_NAME, MessageField.VALUE)
                )
                
                producer.produce(
                    topic=TOPIC_NAME,
                    value=serialized_value,
                    key=str(order_id).encode('utf-8'),
                    callback=delivery_report
                )
                
                # Trigger delivery callbacks
                producer.poll(0)
                
                order_id += 1
                time.sleep(2)  # Send a message every 2 seconds
                
            except Exception as e:
                print(f"❌ Error producing message: {e}")
                
    except KeyboardInterrupt:
        print("\n\n⏹️  Stopping producer...")
    finally:
        # Wait for any outstanding messages to be delivered
        print("⏳ Flushing remaining messages...")
        producer.flush()
        print("✅ Producer stopped successfully!")


if __name__ == '__main__':
    main()
