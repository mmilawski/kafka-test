import { Kafka, Partitioners } from "kafkajs";

process.env.KAFKAJS_NO_PARTITIONER_WARNING = "1";

const kafka = new Kafka({ 
  clientId: "demo-producer", 
  brokers: ["localhost:9092"],
  requestTimeout: 30000,
  connectionTimeout: 10000,
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
  requestTimeout: 30000,
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

console.log("Connecting to Kafka...");
await producer.connect();
console.log("Connected! Sending messages...");

for (let i = 1; i <= 5; i++) {
  await producer.send({
    topic: "demo-events",
    messages: [{ key: `k-${i}`, value: JSON.stringify({ i, ts: Date.now() }) }],
  });
  console.log("sent", i);
}

  await producer.send({
    topic: "user-created",
    messages: [{ key: "user-1", value: "Michael" }],
  });

console.log("Disconnecting...");
await producer.disconnect();
console.log("Producer finished successfully!");
