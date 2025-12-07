const express = require('express');
const { v4: uuidv4 } = require('uuid');
const kafka = require('../config/kafka');

const app = express();
app.use(express.json());

const producer = kafka.producer();

// Connect producer on startup
const connectProducer = async () => {
  await producer.connect();
  console.log('✅ Kafka Producer connected');
};

connectProducer();

// POST endpoint to create an order
app.post('/orders', async (req, res) => {
  try {
    const order = {
      orderId: uuidv4(),
      customerId: req.body.customerId || `CUST-${Math.floor(Math.random() * 1000)}`,
      products: req.body.products || [
        {
          productId: `PROD-${Math.floor(Math.random() * 100)}`,
          name: 'Sample Product',
          quantity: Math.floor(Math.random() * 5) + 1,
          price: (Math.random() * 100).toFixed(2)
        }
      ],
      totalAmount: req.body.totalAmount || (Math.random() * 500).toFixed(2),
      timestamp: new Date().toISOString(),
      status: 'pending'
    };

    // Send to Kafka
    await producer.send({
      topic: 'orders',
      messages: [
        {
          key: order.orderId,
          value: JSON.stringify(order),
          headers: {
            'correlation-id': uuidv4(),
          },
        },
      ],
    });

    console.log(`📦 Order created: ${order.orderId}`);
    res.status(201).json({
      success: true,
      message: 'Order created and sent to Kafka',
      order
    });

  } catch (error) {
    console.error('❌ Error creating order:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// GET endpoint to simulate multiple orders
app.post('/orders/bulk', async (req, res) => {
  try {
    const count = req.body.count || 5;
    const orders = [];

    for (let i = 0; i < count; i++) {
      const order = {
        orderId: uuidv4(),
        customerId: `CUST-${Math.floor(Math.random() * 1000)}`,
        products: [
          {
            productId: `PROD-${Math.floor(Math.random() * 100)}`,
            name: `Product ${i}`,
            quantity: Math.floor(Math.random() * 5) + 1,
            price: (Math.random() * 100).toFixed(2)
          }
        ],
        totalAmount: (Math.random() * 500).toFixed(2),
        timestamp: new Date().toISOString(),
        status: 'pending'
      };
      orders.push(order);
    }

    // Send all orders to Kafka
    await producer.send({
      topic: 'orders',
      messages: orders.map(order => ({
        key: order.orderId,
        value: JSON.stringify(order),
      })),
    });

    console.log(`📦 ${count} orders created`);
    res.status(201).json({
      success: true,
      message: `${count} orders created`,
      count: orders.length
    });

  } catch (error) {
    console.error('❌ Error creating bulk orders:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// Health check
app.get('/health', (req, res) => {
  res.json({ status: 'OK', service: 'Order Producer' });
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(`🚀 Order Producer API running on port ${PORT}`);
  console.log(`📝 Create order: POST http://localhost:${PORT}/orders`);
  console.log(`📝 Bulk orders: POST http://localhost:${PORT}/orders/bulk`);
});

// Graceful shutdown
process.on('SIGTERM', async () => {
  await producer.disconnect();
  process.exit(0);
});
