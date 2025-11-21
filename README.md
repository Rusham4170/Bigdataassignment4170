# Kafka Order Processing System

A simple Kafka-based system that produces and consumes order messages using Avro serialization. This project demonstrates real-time data processing with features like running average aggregation, retry logic, and Dead Letter Queue (DLQ) handling.

## 🎯 Features

- **Avro Serialization**: Messages are serialized using Apache Avro with schema registry
- **Real-time Aggregation**: Calculates running average of order prices
- **Retry Logic**: Automatically retries failed message processing (up to 3 attempts)
- **Dead Letter Queue**: Permanently failed messages are sent to a DLQ for later analysis
- **Order Generation**: Produces random order messages with various products and prices

## 📋 Prerequisites

- Python 3.7+
- Docker & Docker Compose
- Git

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd rusham
```

### 2. Start Kafka Infrastructure

Start Kafka, Zookeeper, and Schema Registry using Docker Compose:

```bash
docker-compose up -d
```

Wait about 30 seconds for all services to be ready. You can check the status:

```bash
docker-compose ps
```

### 3. Install Python Dependencies

Create a virtual environment (recommended):

```bash
python -m venv venv
.\venv\Scripts\Activate.ps1  # On Windows PowerShell
# source venv/bin/activate    # On Linux/Mac
```

Install required packages:

```bash
pip install -r requirements.txt
```

### 4. Run the Producer

In one terminal, start the producer to generate orders:

```bash
python producer.py
```

You should see output like:

```
🚀 Starting Kafka Producer...
📦 Producing orders (Press Ctrl+C to stop)...

📤 Sending Order #1000: Laptop - $234.56
✅ Message delivered to orders [partition 0] at offset 0
```

### 5. Run the Consumer

In another terminal, start the consumer:

```bash
python consumer.py
```

You should see output like:

```
🚀 Consumer initialized successfully!
🎧 Listening for messages (Press Ctrl+C to stop)...

📦 Processed Order #1000: Laptop - $234.56
📊 Running Average Price: $234.56 (from 1 orders)
```

## 📁 Project Structure

```
rusham/
├── order.avsc           # Avro schema definition
├── producer.py          # Kafka producer (generates orders)
├── consumer.py          # Kafka consumer (processes orders)
├── requirements.txt     # Python dependencies
├── docker-compose.yml   # Kafka infrastructure setup
├── .gitignore          # Git ignore file
└── README.md           # This file
```

## 🔧 Configuration

### Avro Schema (`order.avsc`)

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.bigdata.orders",
  "fields": [
    {
      "name": "orderId",
      "type": "string",
      "doc": "Unique identifier for the order"
    },
    {
      "name": "product",
      "type": "string",
      "doc": "Name of the purchased item"
    },
    {
      "name": "price",
      "type": "float",
      "doc": "Price of the product"
    }
  ]
}
```

### Topics

- **orders**: Main topic for order messages
- **orders-dlq**: Dead Letter Queue for failed messages

### Consumer Configuration

- **Max Retries**: 3 attempts before sending to DLQ
- **Consumer Group**: `order-consumer-group`
- **Auto Offset Reset**: `earliest`

## 🧪 Testing the System

### Test Retry Logic

The consumer has a 10% chance of simulating processing failures. You'll see retry messages like:

```
⚠️  Processing failed (attempt 1/3): Simulated processing failure
🔄 Retrying order #1001...
```

### Monitor the DLQ

If a message fails after 3 retries, it's sent to the DLQ:

```
❌ Max retries reached for order #1002
💀 Sent to DLQ: Processing failed after 3 retries
```

### View Running Average

The consumer continuously updates and displays the running average:

```
📊 Running Average Price: $187.45 (from 25 orders)
```

## 🛑 Stopping the System

1. Stop the producer and consumer with `Ctrl+C`
2. Stop Kafka infrastructure:

```bash
docker-compose down
```

To remove all data volumes:

```bash
docker-compose down -v
```

## 🐛 Troubleshooting

### Schema Registry Connection Issues

If you see schema registry errors, ensure it's running:

```bash
docker-compose logs schema-registry
```

### Kafka Connection Issues

Verify Kafka is accessible:

```bash
docker-compose logs kafka
```

### Port Conflicts

If ports 2181, 8081, or 9092 are in use, modify the ports in `docker-compose.yml`.

## 📊 Monitoring

### View Kafka Topics

```bash
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### View Topic Messages

```bash
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
```

### Check Consumer Groups

```bash
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

## 🎓 Assignment Requirements Checklist

- ✅ Kafka-based producer and consumer
- ✅ Avro serialization with schema registry
- ✅ Real-time aggregation (running average of prices)
- ✅ Retry logic for temporary failures (3 retries)
- ✅ Dead Letter Queue for permanently failed messages
- ✅ Order schema with orderId, product, and price fields
- ✅ Git repository for submission
- ✅ Live demonstration capability

## 📝 Notes

- The producer generates orders every 2 seconds
- Products include: Laptop, Mouse, Keyboard, Monitor, Headphones, Webcam, USB Cable, Charger
- Prices are randomized between $10.00 and $500.00
- The consumer simulates failures 10% of the time to demonstrate retry logic
