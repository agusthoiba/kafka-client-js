import { beforeEach, describe, expect, it, jest } from '@jest/globals';
import type { KafkaJS } from '@confluentinc/kafka-javascript';

jest.mock('../src/config', () => ({
  __esModule: true,
  default: {
    brokers: ['config-broker:9092'],
    clientId: 'mock-client',
    connectionTimeout: 1234,
    authenticationTimeout: 567,
    requestTimeout: 890,
    enforceRequestTimeout: false,
    retry: { initialRetryTime: 10, retries: 2, maxRetryTime: 100 },
    logLevel: 3,
  },
  producerConfig: {
    allowAutoTopicCreation: true,
    acks: 1,
    compression: 'gzip',
  },
}));

jest.mock('@confluentinc/kafka-javascript', () => {
  const compressionTypes = { GZIP: 'gzip' };
  const producer = {
    connect: jest.fn(),
    send: jest.fn(),
    disconnect: jest.fn(),
  };
  const createProducer = jest.fn(() => producer);
  const kafka = jest.fn(() => ({ producer: createProducer }));

  return {
    KafkaJS: {
      Kafka: kafka,
      CompressionTypes: compressionTypes,
    },
    __mocks: { producer, createProducer, kafka, compressionTypes },
  };
});

import * as kafkaModule from '@confluentinc/kafka-javascript';

import kafkaConfig, { producerConfig } from '../src/config';
import { KafkaProducer } from '../src/producer';

const {
  producer: mockProducer,
  createProducer: mockCreateProducer,
  kafka: mockKafka,
  compressionTypes: mockCompressionTypes,
} = (kafkaModule as any).__mocks as {
  producer: {
    connect: jest.Mock<() => Promise<void>>;
    send: jest.Mock<(record: any) => Promise<any[]>>;
    disconnect: jest.Mock<() => Promise<void>>;
  };
  createProducer: jest.Mock<(...args: any[]) => unknown>;
  kafka: jest.Mock<(...args: any[]) => unknown>;
  compressionTypes: { GZIP: string };
};

const mockConnect = mockProducer.connect;
const mockSend = mockProducer.send;
const mockDisconnect = mockProducer.disconnect;

const testConfig: KafkaJS.KafkaConfig = {
  brokers: ['localhost:9092'],
  clientId: 'test-client',
  ssl: true,
  sasl: { mechanism: 'plain', username: 'user', password: 'pass' },
  connectionTimeout: 1000,
  authenticationTimeout: 500,
  requestTimeout: 5000,
  enforceRequestTimeout: false,
  retry: { initialRetryTime: 100, retries: 3, maxRetryTime: 1000 },
  logLevel: 3,
};

describe('KafkaProducer', () => {
  beforeEach(() => {
    mockConnect.mockResolvedValue(undefined);
    mockSend.mockResolvedValue([]);
    mockDisconnect.mockResolvedValue(undefined);
  });

  describe('constructor', () => {
    it('creates a Kafka client with the provided config', () => {
      new KafkaProducer(testConfig);

      expect(mockKafka).toHaveBeenCalledTimes(1);
      expect(mockKafka).toHaveBeenCalledWith({
        kafkaJS: testConfig,
      });
    });

    it('forwards the same config object reference to the Kafka client', () => {
      const config: KafkaJS.KafkaConfig = {
        brokers: ['kafka-1:9092', 'kafka-2:9092', 'kafka-3:9092'],
      };

      new KafkaProducer(config);

      expect(mockKafka.mock.calls[0]?.[0].kafkaJS).toBe(config);
    });

    it('creates a producer with the default producer config', () => {
      new KafkaProducer(testConfig);

      expect(mockCreateProducer).toHaveBeenCalledTimes(1);
      expect(mockCreateProducer).toHaveBeenCalledWith({
        kafkaJS: {
          allowAutoTopicCreation: true,
          acks: 1,
          compression: mockCompressionTypes.GZIP,
        },
      });
    });

    it('uses the default client and producer configs when none are provided', () => {
      new KafkaProducer();

      expect(mockKafka).toHaveBeenCalledWith({ kafkaJS: kafkaConfig });
      expect(mockCreateProducer).toHaveBeenCalledWith({
        kafkaJS: producerConfig,
      });
    });

    it('creates a producer with the provided producer config', () => {
      const customProducerConfig: KafkaJS.ProducerConfig = {
        allowAutoTopicCreation: false,
        acks: 0,
        compression: 'snappy' as KafkaJS.CompressionTypes,
      };

      new KafkaProducer(testConfig, customProducerConfig);

      expect(mockCreateProducer).toHaveBeenCalledWith({
        kafkaJS: customProducerConfig,
      });
    });
  });

  describe('connect', () => {
    it('connects the underlying producer', async () => {
      const producer = new KafkaProducer(testConfig);

      await producer.connect();

      expect(mockConnect).toHaveBeenCalledTimes(1);
    });

    it('propagates connection errors', async () => {
      const error = new Error('connection refused');
      mockConnect.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(testConfig);

      await expect(producer.connect()).rejects.toBe(error);
    });
  });

  describe('send', () => {
    it('serializes messages to JSON and sends them to the topic', async () => {
      const producer = new KafkaProducer(testConfig);

      await producer.send('orders', [
        { orderId: 1, status: 'created' },
        { orderId: 2, status: 'shipped', items: ['a', 'b'] },
      ]);

      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockSend).toHaveBeenCalledWith({
        topic: 'orders',
        messages: [
          { value: '{"orderId":1,"status":"created"}' },
          {
            value: '{"orderId":2,"status":"shipped","items":["a","b"]}',
          },
        ],
      });
    });

    it('serializes dates and nested values consistently with JSON.stringify', async () => {
      const producer = new KafkaProducer(testConfig);
      const message = {
        orderId: 1,
        createdAt: new Date('2024-01-01T00:00:00.000Z'),
        meta: { retry: false, tags: ['one', 'two'] },
      };

      await producer.send('orders', [message]);

      expect(mockSend).toHaveBeenCalledWith({
        topic: 'orders',
        messages: [{ value: JSON.stringify(message) }],
      });
    });

    it('sends an empty messages array unchanged', async () => {
      const producer = new KafkaProducer(testConfig);

      await producer.send('orders', []);

      expect(mockSend).toHaveBeenCalledWith({
        topic: 'orders',
        messages: [],
      });
    });

    it('propagates send errors', async () => {
      const error = new Error('send failed');
      mockSend.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(testConfig);

      await expect(producer.send('orders', [{ orderId: 1 }])).rejects.toBe(
        error,
      );
    });
  });

  describe('disconnect', () => {
    it('disconnects the underlying producer', async () => {
      const producer = new KafkaProducer(testConfig);

      await producer.disconnect();

      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });

    it('propagates disconnect errors', async () => {
      const error = new Error('disconnect failed');
      mockDisconnect.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(testConfig);

      await expect(producer.disconnect()).rejects.toBe(error);
    });
  });

  it('creates an independent producer per instance', () => {
    new KafkaProducer({ brokers: ['localhost:9092'] });
    new KafkaProducer({ brokers: ['localhost:9093'] });

    expect(mockKafka).toHaveBeenCalledTimes(2);
    expect(mockCreateProducer).toHaveBeenCalledTimes(2);
  });
});
