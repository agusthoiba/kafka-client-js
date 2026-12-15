import { KafkaJS } from '@confluentinc/kafka-javascript';

import defaultKafkaConfig, {
  producerConfig as defaultProducerConfig,
} from './config.ts';

export class KafkaProducer {
  private kafkaConfig: KafkaJS.KafkaConfig;
  private producerConfig: KafkaJS.ProducerConfig;
  private producer;

  constructor(
    kafkaConfig: KafkaJS.KafkaConfig = defaultKafkaConfig,
    producerConfig: KafkaJS.ProducerConfig = defaultProducerConfig,
  ) {
    this.kafkaConfig = kafkaConfig;
    this.producerConfig = producerConfig;

    const kafka = new KafkaJS.Kafka({
      kafkaJS: kafkaConfig,
    });

    this.producer = kafka.producer({
      kafkaJS: producerConfig,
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
