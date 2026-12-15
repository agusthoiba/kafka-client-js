import type { KafkaJS } from '@confluentinc/kafka-javascript';

function numberFromEnv(value: string | undefined, fallback: number): number {
  if (value === undefined || value === '') return fallback;
  const parsed = Number(value);
  return Number.isNaN(parsed) ? fallback : parsed;
}

function booleanFromEnv(value: string | undefined, fallback: boolean): boolean {
  if (value === undefined || value === '') return fallback;
  return value.toLowerCase() === 'true';
}

function saslFromEnv(): KafkaJS.SASLOptions | undefined {
  const username = process.env.KAFKA_SASL_USERNAME;
  const password = process.env.KAFKA_SASL_PASSWORD;

  if (!username || !password) return undefined;

  switch (process.env.KAFKA_SASL_MECHANISM) {
    case 'scram-sha-256':
      return { mechanism: 'scram-sha-256', username, password };
    case 'scram-sha-512':
      return { mechanism: 'scram-sha-512', username, password };
    default:
      return { mechanism: 'plain', username, password };
  }
}

const sasl = saslFromEnv();

const config = {
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092')
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean),
  ssl: booleanFromEnv(process.env.KAFKA_SSL, false),
  ...(sasl ? { sasl } : {}),
  clientId: process.env.KAFKA_CLIENT_ID ?? 'kafka-client-js',
  connectionTimeout: numberFromEnv(process.env.KAFKA_CONNECTION_TIMEOUT, 3_000),
  authenticationTimeout: numberFromEnv(
    process.env.KAFKA_AUTHENTICATION_TIMEOUT,
    1_000,
  ),
  requestTimeout: numberFromEnv(process.env.KAFKA_REQUEST_TIMEOUT, 30_000),
  enforceRequestTimeout: booleanFromEnv(
    process.env.KAFKA_ENFORCE_REQUEST_TIMEOUT,
    true,
  ),
  retry: {
    initialRetryTime: numberFromEnv(process.env.KAFKA_RETRY_INITIAL_TIME, 100),
    retries: numberFromEnv(process.env.KAFKA_RETRY_RETRIES, 8),
    maxRetryTime: numberFromEnv(process.env.KAFKA_RETRY_MAX_TIME, 30_000),
  },
  logLevel: numberFromEnv(process.env.KAFKA_LOG_LEVEL, 3),
} satisfies KafkaJS.KafkaConfig;

export const producerConfig = {
  allowAutoTopicCreation: booleanFromEnv(
    process.env.KAFKA_PRODUCER_ALLOW_AUTO_TOPIC_CREATION,
    true,
  ),
  acks: numberFromEnv(process.env.KAFKA_PRODUCER_ACKS, 1),
  compression: (process.env.KAFKA_PRODUCER_COMPRESSION ||
    'gzip') as KafkaJS.CompressionTypes,
} satisfies KafkaJS.ProducerConfig;

export default config;
