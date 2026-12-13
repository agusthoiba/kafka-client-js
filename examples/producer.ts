import { KafkaProducer } from "../src/producer.ts";

const brokers = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const topic = process.env.KAFKA_TOPIC ?? "test";

const producer = new KafkaProducer(brokers);
let connected = false;

try {
  await producer.connect();
  connected = true;

  await producer.send(topic, [
    { orderId: 1, status: "created", createdAt: new Date().toISOString() },
  ]);

  console.log(`Produced message to topic "${topic}"`);
} finally {
  if (connected) await producer.disconnect();
}
