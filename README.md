# Kafka client Nodejs 
A lightweight utility library for Kafka using official library confluent-kafka-javascript

## Prerequisite
- nodejs >=24
- bun

## Instalation
```bash
bun install
```

## Usage

### KafkaProducer Example
```bash
import { KafkaProducer } from "kafka-client-js";

const producer = new KafkaProducer();
let connected = false;
const topic = "test";

try {
  await producer.connect();
  connected = true;

  await producer.send(topic, "[
    { orderId: 2, status: "created", createdAt: new Date().toISOString() },
    ]");

  console.log(`Produced message to topic "${topic}"`);
} finally {
  if (connected) await producer.disconnect();
}

```

### Configuration

`src/config.ts` exposes a `KafkaConfig`-typed object (default export) built from
environment variables. Every value has a default, so the config works without
any environment variables set.

```ts
import { KafkaJS } from "@confluentinc/kafka-javascript";
import kafkaConfig from "kafka-client-js/src/config";

const kafka = new KafkaJS.Kafka({
  kafkaJS: kafkaConfig,
});
```

| Option | Environment variable | Default |
| --- | --- | --- |
| `brokers` | `KAFKA_BROKERS` (comma-separated) | `["localhost:9092"]` |
| `ssl` | `KAFKA_SSL` | `false` |
| `sasl` | `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_MECHANISM` | `undefined` when credentials are absent |
| `clientId` | `KAFKA_CLIENT_ID` | `"kafka-client-js"` |
| `connectionTimeout` | `KAFKA_CONNECTION_TIMEOUT` | `3000` |
| `authenticationTimeout` | `KAFKA_AUTHENTICATION_TIMEOUT` | `1000` |
| `requestTimeout` | `KAFKA_REQUEST_TIMEOUT` | `30000` |
| `enforceRequestTimeout` | `KAFKA_ENFORCE_REQUEST_TIMEOUT` | `true` |
| `retry.initialRetryTime` | `KAFKA_RETRY_INITIAL_TIME` | `100` |
| `retry.retries` | `KAFKA_RETRY_RETRIES` | `8` |
| `retry.maxRetryTime` | `KAFKA_RETRY_MAX_TIME` | `30000` |
| `logLevel` | `KAFKA_LOG_LEVEL` | `3` (`INFO`) |

Notes:

- Boolean values are true only when set to `true` (case-insensitive).
- Empty or non-numeric values for numeric options fall back to their defaults.
- `sasl` is only set when both `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD`
  are provided. `KAFKA_SASL_MECHANISM` supports `plain` (default),
  `scram-sha-256`, and `scram-sha-512`.

#### Producer configuration

Producer-only defaults live in the named `producerConfig` export and are used
by `KafkaProducer` unless overridden via constructor arguments.

| Option | Environment variable | Default |
| --- | --- | --- |
| `allowAutoTopicCreation` | `KAFKA_PRODUCER_ALLOW_AUTO_TOPIC_CREATION` | `true` |
| `acks` | `KAFKA_PRODUCER_ACKS` | `1` |
| `compression` | `KAFKA_PRODUCER_COMPRESSION` | `"gzip"` |


## Kafka Requirements

This package does not start Kafka. You must ensure Kafka is already running, either:

Locally using Docker
Remotely via a cloud service like Confluent Cloud
On your infrastructure
