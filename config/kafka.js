const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'order-system',
  brokers: ['localhost:9092'],
  retry: {
    retries: 10,
    initialRetryTime: 300,
  },
});

module.exports = kafka;
