const kafka = require('../config/kafka');

const consumer = kafka.consumer({ groupId: 'email-service' });

const run = async () => {
  await consumer.connect();
  console.log('✅ Email Service Consumer connected');

  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      
      console.log('\n📧 [EMAIL SERVICE] Processing order:', {
        orderId: order.orderId,
        partition,
        offset: message.offset,
      });

      // Simulate sending email
      await sleep(200);
      
      console.log(`   ├─ To: customer@email.com (${order.customerId})`);
      console.log(`   ├─ Subject: Order Confirmation - ${order.orderId}`);
      console.log(`   ├─ Total Amount: $${order.totalAmount}`);
      console.log(`   └─ Items: ${order.products.length} product(s)`);
      
      console.log(`✅ [EMAIL] Confirmation sent for order ${order.orderId}`);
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
