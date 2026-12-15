import { afterAll, beforeEach, describe, expect, it, jest } from '@jest/globals';

const ENV_KEYS = [
  'KAFKA_BROKERS',
  'KAFKA_SSL',
  'KAFKA_SASL_USERNAME',
  'KAFKA_SASL_PASSWORD',
  'KAFKA_SASL_MECHANISM',
  'KAFKA_CLIENT_ID',
  'KAFKA_CONNECTION_TIMEOUT',
  'KAFKA_AUTHENTICATION_TIMEOUT',
  'KAFKA_REQUEST_TIMEOUT',
  'KAFKA_ENFORCE_REQUEST_TIMEOUT',
  'KAFKA_RETRY_INITIAL_TIME',
  'KAFKA_RETRY_RETRIES',
  'KAFKA_RETRY_MAX_TIME',
  'KAFKA_LOG_LEVEL',
  'KAFKA_PRODUCER_ALLOW_AUTO_TOPIC_CREATION',
  'KAFKA_PRODUCER_ACKS',
  'KAFKA_PRODUCER_COMPRESSION',
] as const;

type KafkaEnvKey = (typeof ENV_KEYS)[number];

const originalEnv = new Map<KafkaEnvKey, string | undefined>(
  ENV_KEYS.map((key) => [key, process.env[key]]),
);

function resetKafkaEnv(): void {
  for (const key of ENV_KEYS) delete process.env[key];
}

async function loadConfigModule(
  env: Partial<Record<KafkaEnvKey, string>> = {},
) {
  resetKafkaEnv();
  for (const [key, value] of Object.entries(env)) {
    if (value !== undefined) process.env[key] = value;
  }
  jest.resetModules();
  return import('../src/config');
}

async function loadConfig(env: Partial<Record<KafkaEnvKey, string>> = {}) {
  return (await loadConfigModule(env)).default;
}

afterAll(() => {
  for (const [key, value] of originalEnv) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
});

beforeEach(() => {
  resetKafkaEnv();
});

describe('src/config', () => {
  it('exposes the client config as default and the producer config as a named export', async () => {
    const mod = await loadConfigModule();

    expect(mod.default).toBeDefined();
    expect(mod.producerConfig).toBeDefined();
    expect(Object.keys(mod).sort()).toEqual(['default', 'producerConfig']);
  });

  describe('defaults', () => {
    it('returns every default when no environment variables are set', async () => {
      const config = await loadConfig();

      expect(config).toEqual({
        brokers: ['localhost:9092'],
        ssl: false,
        sasl: undefined,
        clientId: 'kafka-client-js',
        connectionTimeout: 3000,
        authenticationTimeout: 1000,
        requestTimeout: 30000,
        enforceRequestTimeout: true,
        retry: {
          initialRetryTime: 100,
          retries: 8,
          maxRetryTime: 30000,
        },
        logLevel: 3,
      });
    });
  });

  describe('brokers', () => {
    it('parses a comma-separated list, trimming and dropping empty entries', async () => {
      const config = await loadConfig({
        KAFKA_BROKERS: ' kafka-1:9092 , kafka-2:9092 ,, ',
      });

      expect(config.brokers).toEqual(['kafka-1:9092', 'kafka-2:9092']);
    });

    it('filters out empty broker entries', async () => {
      const config = await loadConfig({ KAFKA_BROKERS: ' , , ' });

      expect(config.brokers).toEqual([]);
    });
  });

  describe('clientId', () => {
    it('reads the client id from env', async () => {
      const config = await loadConfig({ KAFKA_CLIENT_ID: 'custom-client' });

      expect(config.clientId).toBe('custom-client');
    });
  });

  describe('ssl and enforceRequestTimeout booleans', () => {
    it('parses truthy values case-insensitively', async () => {
      const config = await loadConfig({ KAFKA_SSL: 'TRUE' });

      expect(config.ssl).toBe(true);
    });

    it('parses falsy values', async () => {
      const config = await loadConfig({
        KAFKA_ENFORCE_REQUEST_TIMEOUT: 'false',
      });

      expect(config.enforceRequestTimeout).toBe(false);
    });

    it('treats non-"true" values as false', async () => {
      const config = await loadConfig({ KAFKA_SSL: 'yes' });

      expect(config.ssl).toBe(false);
    });

    it('falls back to defaults for empty boolean values', async () => {
      const config = await loadConfig({
        KAFKA_SSL: '',
        KAFKA_ENFORCE_REQUEST_TIMEOUT: '',
      });

      expect(config.ssl).toBe(false);
      expect(config.enforceRequestTimeout).toBe(true);
    });
  });

  describe('numeric values', () => {
    it('reads all numeric values and retry settings from env', async () => {
      const config = await loadConfig({
        KAFKA_CONNECTION_TIMEOUT: '1500',
        KAFKA_AUTHENTICATION_TIMEOUT: '250',
        KAFKA_REQUEST_TIMEOUT: '12000',
        KAFKA_RETRY_INITIAL_TIME: '50',
        KAFKA_RETRY_RETRIES: '4',
        KAFKA_RETRY_MAX_TIME: '9000',
        KAFKA_LOG_LEVEL: '4',
      });

      expect(config).toMatchObject({
        connectionTimeout: 1500,
        authenticationTimeout: 250,
        requestTimeout: 12000,
        retry: {
          initialRetryTime: 50,
          retries: 4,
          maxRetryTime: 9000,
        },
        logLevel: 4,
      });
    });

    it('falls back to defaults for empty numeric values', async () => {
      const config = await loadConfig({
        KAFKA_CONNECTION_TIMEOUT: '',
        KAFKA_AUTHENTICATION_TIMEOUT: '',
        KAFKA_REQUEST_TIMEOUT: '',
        KAFKA_RETRY_INITIAL_TIME: '',
        KAFKA_RETRY_RETRIES: '',
        KAFKA_RETRY_MAX_TIME: '',
        KAFKA_LOG_LEVEL: '',
      });

      expect(config).toMatchObject({
        connectionTimeout: 3000,
        authenticationTimeout: 1000,
        requestTimeout: 30000,
        retry: {
          initialRetryTime: 100,
          retries: 8,
          maxRetryTime: 30000,
        },
        logLevel: 3,
      });
    });

    it('falls back to defaults for non-numeric values', async () => {
      const config = await loadConfig({
        KAFKA_CONNECTION_TIMEOUT: 'abc',
        KAFKA_AUTHENTICATION_TIMEOUT: 'NaN',
        KAFKA_REQUEST_TIMEOUT: 'not-a-number',
        KAFKA_RETRY_INITIAL_TIME: 'x',
        KAFKA_RETRY_RETRIES: 'y',
        KAFKA_RETRY_MAX_TIME: 'z',
        KAFKA_LOG_LEVEL: 'debug',
      });

      expect(config).toMatchObject({
        connectionTimeout: 3000,
        authenticationTimeout: 1000,
        requestTimeout: 30000,
        retry: {
          initialRetryTime: 100,
          retries: 8,
          maxRetryTime: 30000,
        },
        logLevel: 3,
      });
    });
  });

  describe('sasl', () => {
    it('is undefined when credentials are missing', async () => {
      expect((await loadConfig()).sasl).toBeUndefined();
      expect(
        (await loadConfig({ KAFKA_SASL_USERNAME: 'user' })).sasl,
      ).toBeUndefined();
      expect(
        (await loadConfig({ KAFKA_SASL_PASSWORD: 'pass' })).sasl,
      ).toBeUndefined();
    });

    it('defaults to the plain mechanism', async () => {
      const config = await loadConfig({
        KAFKA_SASL_USERNAME: 'user',
        KAFKA_SASL_PASSWORD: 'pass',
      });

      expect(config.sasl).toEqual({
        mechanism: 'plain',
        username: 'user',
        password: 'pass',
      });
    });

    it('supports scram-sha-256', async () => {
      const config = await loadConfig({
        KAFKA_SASL_USERNAME: 'user',
        KAFKA_SASL_PASSWORD: 'pass',
        KAFKA_SASL_MECHANISM: 'scram-sha-256',
      });

      expect(config.sasl).toEqual({
        mechanism: 'scram-sha-256',
        username: 'user',
        password: 'pass',
      });
    });

    it('supports scram-sha-512', async () => {
      const config = await loadConfig({
        KAFKA_SASL_USERNAME: 'user',
        KAFKA_SASL_PASSWORD: 'pass',
        KAFKA_SASL_MECHANISM: 'scram-sha-512',
      });

      expect(config.sasl).toEqual({
        mechanism: 'scram-sha-512',
        username: 'user',
        password: 'pass',
      });
    });

    it('falls back to plain for unknown mechanisms', async () => {
      const config = await loadConfig({
        KAFKA_SASL_USERNAME: 'user',
        KAFKA_SASL_PASSWORD: 'pass',
        KAFKA_SASL_MECHANISM: 'gssapi',
      });

      expect(config.sasl).toEqual({
        mechanism: 'plain',
        username: 'user',
        password: 'pass',
      });
    });
  });

  describe('producerConfig', () => {
    it('returns every default when no environment variables are set', async () => {
      const { producerConfig } = await loadConfigModule();

      expect(producerConfig).toEqual({
        allowAutoTopicCreation: true,
        acks: 1,
        compression: 'gzip',
      });
    });

    it('reads producer settings from env', async () => {
      const { producerConfig } = await loadConfigModule({
        KAFKA_PRODUCER_ALLOW_AUTO_TOPIC_CREATION: 'false',
        KAFKA_PRODUCER_ACKS: '3',
        KAFKA_PRODUCER_COMPRESSION: 'snappy',
      });

      expect(producerConfig).toEqual({
        allowAutoTopicCreation: false,
        acks: 3,
        compression: 'snappy',
      });
    });

    it('falls back to defaults for empty or invalid values', async () => {
      const { producerConfig } = await loadConfigModule({
        KAFKA_PRODUCER_ALLOW_AUTO_TOPIC_CREATION: '',
        KAFKA_PRODUCER_ACKS: 'abc',
        KAFKA_PRODUCER_COMPRESSION: '',
      });

      expect(producerConfig).toEqual({
        allowAutoTopicCreation: true,
        acks: 1,
        compression: 'gzip',
      });
    });
  });
});
