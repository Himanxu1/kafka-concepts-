const kafka = require('../config/kafka');

const consumer = kafka.consumer({ groupId: 'analytics-service' });

// In-memory stats (in production, this would go to a database)
const stats = {
  totalOrders: 0,
  totalRevenue: 0,
  productsSold: 0,
  averageOrderValue: 0,
};

const run = async () => {
  await consumer.connect();
  console.log('✅ Analytics Service Consumer connected');

  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      
      console.log('\n📊 [ANALYTICS SERVICE] Processing order:', {
        orderId: order.orderId,
        partition,
        offset: message.offset,
      });

      // Update statistics
      stats.totalOrders++;
      stats.totalRevenue += parseFloat(order.totalAmount);
      stats.productsSold += order.products.reduce((sum, p) => sum + p.quantity, 0);
      stats.averageOrderValue = stats.totalRevenue / stats.totalOrders;

      console.log('   📈 Updated Metrics:');
      console.log(`   ├─ Total Orders: ${stats.totalOrders}`);
      console.log(`   ├─ Total Revenue: $${stats.totalRevenue.toFixed(2)}`);
      console.log(`   ├─ Products Sold: ${stats.productsSold}`);
      console.log(`   └─ Average Order Value: $${stats.averageOrderValue.toFixed(2)}`);
      
      console.log(`✅ [ANALYTICS] Order ${order.orderId} recorded`);
    },
  });
};

run().catch(console.error);

// Graceful shutdown
process.on('SIGTERM', async () => {
  await consumer.disconnect();
  process.exit(0);
});
