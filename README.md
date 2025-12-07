# Kafka Order Processing System

A practical demonstration of Apache Kafka with Node.js showing how Kafka differs from traditional message queues.

## 🎯 What This Demonstrates

1. **Multiple Independent Consumers**: Same order events processed by 4 different services
2. **Event Replay**: Stop a consumer, restart it - it replays all events
3. **Data Retention**: Messages persist even after consumption
4. **Real-time Stream Processing**: Analytics updates in real-time
5. **Consumer Groups**: Each service has its own consumer group

## 📁 Project Structure

```
kafka-order-system/
├── docker-compose.yml          # Kafka & Zookeeper setup
├── package.json                # Dependencies
├── config/
│   └── kafka.js               # Kafka configuration
├── producers/
│   └── order-producer.js      # Express API to create orders
└── consumers/
    ├── inventory-consumer.js   # Updates inventory
    ├── email-consumer.js       # Sends notifications
    ├── analytics-consumer.js   # Real-time metrics
    └── fraud-consumer.js       # Detects suspicious activity
```

## 🚀 Getting Started

### Prerequisites
- Node.js (v14+)
- Docker & Docker Compose
- Terminal/Command Prompt

### Step 1: Install Dependencies
```bash
npm install
```

### Step 2: Start Kafka
```bash
docker-compose up -d
```

Wait 20-30 seconds for Kafka to fully start. Check status:
```bash
docker-compose ps
```

### Step 3: Start the Producer API
In terminal 1:
```bash
npm run producer
```

The API will start on http://localhost:3000

### Step 4: Start Consumers
Open separate terminals for each consumer:

**Terminal 2 - Inventory Service:**
```bash
npm run consumer:inventory
```

**Terminal 3 - Email Service:**
```bash
npm run consumer:email
```

**Terminal 4 - Analytics Service:**
```bash
npm run consumer:analytics
```

**Terminal 5 - Fraud Detection:**
```bash
npm run consumer:fraud
```

**OR run all consumers at once:**
```bash
npm run consumer:all
```

## 📝 Testing the System

### Create a Single Order
```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-123",
    "products": [
      {
        "productId": "PROD-456",
        "name": "Laptop",
        "quantity": 1,
        "price": 999.99
      }
    ],
    "totalAmount": 999.99
  }'
```

### Create Multiple Orders
```bash
curl -X POST http://localhost:3000/orders/bulk \
  -H "Content-Type: application/json" \
  -d '{"count": 10}'
```

Watch all 4 consumer terminals - they'll all process the SAME orders!

## 🧪 Experiments to Try

### 1. **Demonstrate Event Replay**
```bash
# Stop the analytics consumer (Ctrl+C)
# Create some orders
curl -X POST http://localhost:3000/orders/bulk -H "Content-Type: application/json" -d '{"count": 5}'

# Restart analytics consumer
npm run consumer:analytics

# Watch it replay all the orders you created while it was down!
```

### 2. **Multiple Independent Consumers**
- Create an order
- Notice ALL 4 services process it independently
- This is different from a queue where only ONE consumer gets the message

### 3. **Consumer Groups**
- Each consumer has a different `groupId`
- Try creating two consumers with the SAME groupId
- They'll split the messages (like a traditional queue)

### 4. **Fraud Detection**
```bash
# Create a high-value order
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "CUST-999", "totalAmount": 450}'

# Create multiple orders quickly
curl -X POST http://localhost:3000/orders/bulk \
  -H "Content-Type: application/json" \
  -d '{"count": 5}'

# Watch fraud detection trigger alerts
```

## 🎓 Key Learning Points

### Kafka vs Message Queues

**Traditional Queue (RabbitMQ/SQS):**
- ❌ Message deleted after consumption
- ❌ One consumer gets each message
- ❌ Can't replay old messages
- ✅ Good for task distribution

**Kafka:**
- ✅ Messages retained (configurable)
- ✅ Multiple consumers read same data
- ✅ Can replay from any point
- ✅ Built for event streaming

### Consumer Groups
Each service uses a different consumer group:
- `inventory-service`
- `email-service`
- `analytics-service`
- `fraud-detection-service`

This means each service gets ALL messages independently.

### Event Sourcing
The `orders` topic becomes a complete log of all orders ever created. You can:
- Rebuild analytics from scratch
- Add new services that process historical data
- Audit and replay events

## 📊 Viewing Kafka Topics

Connect to Kafka container:
```bash
docker exec -it kafka bash
```

List topics:
```bash
kafka-topics --bootstrap-server localhost:9092 --list
```

View messages in the orders topic:
```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic orders --from-beginning
```

## 🛑 Stopping the System

Stop consumers: `Ctrl+C` in each terminal

Stop Kafka:
```bash
docker-compose down
```

Keep data (optional):
```bash
docker-compose down -v
```

## 🔧 Troubleshooting

**Kafka connection errors:**
- Wait 30 seconds after `docker-compose up`
- Check: `docker-compose logs kafka`

**Port already in use:**
- Change port in `docker-compose.yml` and `config/kafka.js`

**Messages not appearing:**
- Check all consumers are running
- Verify topic exists: `docker exec kafka kafka-topics --list --bootstrap-server localhost:9092`

## 🚀 Next Steps

1. Add more consumers (warehouse, shipping, etc.)
2. Implement message schemas with Avro
3. Add error handling and dead letter queues
4. Set up Kafka Connect for database integration
5. Try Kafka Streams for real-time processing

## 📚 Additional Resources

- [KafkaJS Documentation](https://kafka.js.org/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Kafka Tutorials](https://kafka-tutorials.confluent.io/)

---

Happy Learning! 🎉
