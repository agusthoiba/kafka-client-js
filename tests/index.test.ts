import { describe, expect, it, jest } from '@jest/globals';

jest.mock('@confluentinc/kafka-javascript', () => {
  const producer = {
    connect: jest.fn(),
    send: jest.fn(),
    disconnect: jest.fn(),
  };
  const createProducer = jest.fn(() => producer);

  return {
    KafkaJS: {
      Kafka: jest.fn(() => ({ producer: createProducer })),
      CompressionTypes: { GZIP: 1 },
    },
  };
});

import * as index from '../src/index';
import { KafkaProducer } from '../src/producer';

describe('src/index', () => {
  it('re-exports KafkaProducer from the producer module', () => {
    expect(index.KafkaProducer).toBe(KafkaProducer);
  });

  it('exposes KafkaProducer as a constructable class', () => {
    expect(typeof index.KafkaProducer).toBe('function');
  });

  it('only exposes the producer API', () => {
    expect(Object.keys(index)).toEqual(['KafkaProducer']);
  });
});
