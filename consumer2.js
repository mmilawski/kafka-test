import { Kafka } from "kafkajs";

process.env.KAFKAJS_NO_PARTITIONER_WARNING = "1";

const kafka = new Kafka({ 
  clientId: "demo-consumer-2", 
  brokers: ["localhost:9092"],
  requestTimeout: 30000,
  connectionTimeout: 10000,
});

const consumer = kafka.consumer({ 
  groupId: "demo-group-2",
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

console.log("Connecting to Kafka...");
await consumer.connect();
console.log("Connected! Subscribing to topic...");

await consumer.subscribe({ topic: "user-created", fromBeginning: true });
console.log("Subscribed! Waiting for messages... (Press Ctrl+C to stop)");

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log(`[${topic}/${partition}] key=${message.key?.toString()} value=${message.value?.toString()}`);
  },
});

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('\nShutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
});
