const kafka = require('../config/kafka');

const consumer = kafka.consumer({ groupId: 'fraud-detection-service' });

// Track customer order frequency (in-memory)
const customerActivity = {};

const run = async () => {
  await consumer.connect();
  console.log('✅ Fraud Detection Service Consumer connected');

  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      
      console.log('\n🔍 [FRAUD DETECTION] Analyzing order:', {
        orderId: order.orderId,
        partition,
        offset: message.offset,
      });

      // Track customer activity
      if (!customerActivity[order.customerId]) {
        customerActivity[order.customerId] = {
          orderCount: 0,
          totalSpent: 0,
          firstOrder: new Date(order.timestamp),
          lastOrder: new Date(order.timestamp),
        };
      }

      const activity = customerActivity[order.customerId];
      activity.orderCount++;
      activity.totalSpent += parseFloat(order.totalAmount);
      activity.lastOrder = new Date(order.timestamp);

      // Simple fraud checks
      const suspiciousFactors = [];
      
      // Check 1: High order value
      if (parseFloat(order.totalAmount) > 400) {
        suspiciousFactors.push('High order value');
      }

      // Check 2: Multiple orders in short time
      const timeSinceLastOrder = activity.lastOrder - activity.firstOrder;
      if (activity.orderCount > 3 && timeSinceLastOrder < 60000) {
        suspiciousFactors.push('Multiple orders in short time');
      }

      // Check 3: High total spending
      if (activity.totalSpent > 1000) {
        suspiciousFactors.push('High cumulative spending');
      }

      if (suspiciousFactors.length > 0) {
        console.log('   ⚠️  SUSPICIOUS ACTIVITY DETECTED:');
        suspiciousFactors.forEach(factor => {
          console.log(`   ├─ ${factor}`);
        });
        console.log(`   └─ Customer: ${order.customerId}`);
        console.log(`   🚨 [FRAUD] Alert triggered for order ${order.orderId}`);
      } else {
        console.log(`   ✓ Order ${order.orderId} passed fraud checks`);
      }

      console.log(`   └─ Customer stats: ${activity.orderCount} orders, $${activity.totalSpent.toFixed(2)} total`);
    },
  });
};

run().catch(console.error);

// Graceful shutdown
process.on('SIGTERM', async () => {
  await consumer.disconnect();
  process.exit(0);
});
