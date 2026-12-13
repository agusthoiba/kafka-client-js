import { KafkaJS } from '@confluentinc/kafka-javascript';

export class KafkaProducer {
  private producer;

  constructor(private brokers: string[]) {
    const kafka = new KafkaJS.Kafka({
      kafkaJS: {
        brokers: brokers,
        // sasl:
      }
    });

    this.producer = kafka.producer({
      kafkaJS: {
        allowAutoTopicCreation: true,
        acks: 1,
        compression: KafkaJS.CompressionTypes.GZIP,
      }
    });
  }

  async connect() {
    await this.producer.connect();
  }

  async send(topic: string, messages: any[]) {
    await this.producer.send({
      topic,
      messages: messages.map((msg) => ({ value: JSON.stringify(msg) })),
    });
  }

  async disconnect() {
    await this.producer.disconnect();
  }
}
