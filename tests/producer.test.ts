import { beforeEach, describe, expect, it, jest } from '@jest/globals';

jest.mock('@confluentinc/kafka-javascript', () => {
  const compressionTypes = { GZIP: 1 };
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
  compressionTypes: { GZIP: number };
};

const mockConnect = mockProducer.connect;
const mockSend = mockProducer.send;
const mockDisconnect = mockProducer.disconnect;

describe('KafkaProducer', () => {
  beforeEach(() => {
    mockConnect.mockResolvedValue(undefined);
    mockSend.mockResolvedValue([]);
    mockDisconnect.mockResolvedValue(undefined);
  });

  describe('constructor', () => {
    it('creates a Kafka client with the provided brokers', () => {
      const brokers = ['localhost:9092', 'localhost:9093'];

      new KafkaProducer(brokers);

      expect(mockKafka).toHaveBeenCalledTimes(1);
      expect(mockKafka).toHaveBeenCalledWith({
        kafkaJS: { brokers },
      });
    });

    it('creates a producer with auto topic creation, acks=1, and GZIP compression', () => {
      new KafkaProducer(['localhost:9092']);

      expect(mockCreateProducer).toHaveBeenCalledTimes(1);
      expect(mockCreateProducer).toHaveBeenCalledWith({
        kafkaJS: {
          allowAutoTopicCreation: true,
          acks: 1,
          compression: mockCompressionTypes.GZIP,
        },
      });
    });

    it('forwards the same brokers array reference to the Kafka client', () => {
      const brokers = ['kafka-1:9092', 'kafka-2:9092', 'kafka-3:9092'];

      new KafkaProducer(brokers);

      expect(mockKafka.mock.calls[0]?.[0].kafkaJS.brokers).toBe(brokers);
    });
  });

  describe('connect', () => {
    it('connects the underlying producer', async () => {
      const producer = new KafkaProducer(['localhost:9092']);

      await producer.connect();

      expect(mockConnect).toHaveBeenCalledTimes(1);
    });

    it('propagates connection errors', async () => {
      const error = new Error('connection refused');
      mockConnect.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(['localhost:9092']);

      await expect(producer.connect()).rejects.toBe(error);
    });
  });

  describe('send', () => {
    it('serializes messages to JSON and sends them to the topic', async () => {
      const producer = new KafkaProducer(['localhost:9092']);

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
      const producer = new KafkaProducer(['localhost:9092']);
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
      const producer = new KafkaProducer(['localhost:9092']);

      await producer.send('orders', []);

      expect(mockSend).toHaveBeenCalledWith({
        topic: 'orders',
        messages: [],
      });
    });

    it('propagates send errors', async () => {
      const error = new Error('send failed');
      mockSend.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(['localhost:9092']);

      await expect(producer.send('orders', [{ orderId: 1 }])).rejects.toBe(
        error,
      );
    });
  });

  describe('disconnect', () => {
    it('disconnects the underlying producer', async () => {
      const producer = new KafkaProducer(['localhost:9092']);

      await producer.disconnect();

      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });

    it('propagates disconnect errors', async () => {
      const error = new Error('disconnect failed');
      mockDisconnect.mockRejectedValueOnce(error);
      const producer = new KafkaProducer(['localhost:9092']);

      await expect(producer.disconnect()).rejects.toBe(error);
    });
  });

  it('creates an independent producer per instance', () => {
    new KafkaProducer(['localhost:9092']);
    new KafkaProducer(['localhost:9093']);

    expect(mockKafka).toHaveBeenCalledTimes(2);
    expect(mockCreateProducer).toHaveBeenCalledTimes(2);
  });
});
