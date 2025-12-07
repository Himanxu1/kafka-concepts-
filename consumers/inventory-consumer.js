const kafka = require('../config/kafka');

const consumer = kafka.consumer({ groupId: 'inventory-service' });

const run = async () => {
  await consumer.connect();
  console.log('✅ Inventory Service Consumer connected');

  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      
      console.log('\n📦 [INVENTORY SERVICE] Processing order:', {
        orderId: order.orderId,
        partition,
        offset: message.offset,
      });

      // Simulate inventory check and update
      for (const product of order.products) {
        console.log(`   ├─ Checking stock for ${product.name} (${product.productId})`);
        console.log(`   ├─ Quantity requested: ${product.quantity}`);
        
        // Simulate stock reduction
        await sleep(100);
        console.log(`   └─ ✓ Stock reduced for ${product.productId}`);
      }

      console.log(`✅ [INVENTORY] Order ${order.orderId} processed - Stock updated`);
    },
  });
};

const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

run().catch(console.error);

// Graceful shutdown
process.on('SIGTERM', async () => {
  await consumer.disconnect();
  process.exit(0);
});
