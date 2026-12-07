import { Logger } from '@nestjs/common';
import { Kafka, logLevel } from 'kafkajs';

import { KafkaConfig, KafkaSaslConfig } from '../config/env';
import type {
  MessageTransport,
  TransportConsumer,
  TransportMessage,
  TransportPublisher,
} from './types';

/** Backoff while waiting for a topic the relay has not created yet. */
const TOPIC_WAIT_INITIAL_MS = 500;
const TOPIC_WAIT_MAX_MS = 5_000;

/**
 * Maps our SASL config to the KafkaJS client options. KafkaJS types
 * SASL as a discriminated union on the mechanism literal, so each
 * mechanism is constructed in its own branch.
 */
function toKafkaSasl(sasl: KafkaSaslConfig) {
  switch (sasl.mechanism) {
    case 'plain':
      return {
        mechanism: 'plain' as const,
        username: sasl.username,
        password: sasl.password,
      };
    case 'scram-sha-256':
      return {
        mechanism: 'scram-sha-256' as const,
        username: sasl.username,
        password: sasl.password,
      };
    case 'scram-sha-512':
      return {
        mechanism: 'scram-sha-512' as const,
        username: sasl.username,
        password: sasl.password,
      };
    default:
      throw new Error('Unsupported SASL mechanism');
  }
}

/**
 * Short, credential-free description of a kafkajs error. A
 * KafkaJSAggregateError (one error per topic) carries the broker's
 * error types, e.g. TOPIC_AUTHORIZATION_FAILED or
 * INVALID_REPLICATION_FACTOR.
 */
function describeKafkaError(error: unknown): string {
  const nested = (error as { errors?: unknown })?.errors;

  if (Array.isArray(nested) && nested.length > 0) {
    const types = nested.map(
      (e) => (e as { type?: string })?.type ?? (e as Error)?.message ?? 'unknown',
    );
    return [...new Set(types)].join(', ');
  }

  return (error as Error)?.message ?? String(error);
}

/**
 * Kafka transport (production). Publication is at-least-once:
 * - idempotent producer with acks=all
 * - consumer group with server-side offset tracking; offsets are NOT
 *   authoritative task state (contract section E) — PostgreSQL is.
 *
 * Consumers must tolerate duplicate delivery and validate task state,
 * attempt, and fencing token before executing or reporting.
 */
export class KafkaMessageTransport implements MessageTransport {
  readonly kind = 'kafka' as const;
  readonly publisher: TransportPublisher;
  readonly consumer: TransportConsumer;

  private readonly logger = new Logger('KafkaMessageTransport');
  private readonly kafka: Kafka;
  private producer: ReturnType<Kafka['producer']> | null = null;
  private admin: ReturnType<Kafka['admin']> | null = null;
  private consumerInstance: ReturnType<Kafka['consumer']> | null = null;
  private producerReady = false;
  private closed = false;
  private reconnectTimer: NodeJS.Timeout | null = null;

  constructor(private readonly config: KafkaConfig) {
    this.kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.bootstrapServers,
      logLevel: logLevel.WARN,
      retry: {
        initialRetryTime: 200,
        retries: 10,
      },
      // TLS (verified against system CAs) and SASL for managed
      // brokers; both stay absent for local plaintext brokers. The
      // combination is validated in env.ts (SASL requires TLS), and
      // secrets are never logged (this class only logs topic names).
      ...(config.ssl ? { ssl: true } : {}),
      ...(config.sasl ? { sasl: toKafkaSasl(config.sasl) } : {}),
    });

    this.publisher = {
      publish: (topic, message) => this.publishToKafka(topic, message),
      isReady: () => Promise.resolve(this.producerReady),
      close: () => this.closeProducer(),
    };

    this.consumer = {
      subscribe: (options) => this.startConsumer(options.group, options.topic, options.handler),
      close: async () => this.closeConsumer(),
    };
  }

  // -------------------------------------------------------------------------
  // Publisher
  // -------------------------------------------------------------------------

  private async getProducer(): Promise<ReturnType<Kafka['producer']>> {
    if (this.producer && this.producerReady) {
      return this.producer;
    }

    if (!this.producer) {
      this.producer = this.kafka.producer({
        idempotent: true,
        allowAutoTopicCreation: false,
      });
    }

    await this.producer.connect();
    this.producerReady = true;
    return this.producer;
  }

  private async publishToKafka(topic: string, message: TransportMessage): Promise<void> {
    const producer = await this.getProducer();

    try {
      await producer.send({
        topic,
        messages: [
          {
            key: message.key,
            value: message.value,
            headers: message.headers
              ? Object.fromEntries(
                  Object.entries(message.headers).map(([k, v]) => [k, v]),
                )
              : undefined,
          },
        ],
      });
    } catch {
      // Producer may have disconnected; reconnect once and retry.
      this.producerReady = false;
      await this.closeProducer();
      const producer2 = await this.getProducer();
      await producer2.send({
        topic,
        messages: [
          {
            key: message.key,
            value: message.value,
            headers: message.headers
              ? Object.fromEntries(
                  Object.entries(message.headers).map(([k, v]) => [k, v]),
                )
              : undefined,
          },
        ],
      });
    }
  }

  // -------------------------------------------------------------------------
  // Topics / admin
  // -------------------------------------------------------------------------

  private async getAdmin(): Promise<ReturnType<Kafka['admin']>> {
    if (this.admin) {
      return this.admin;
    }

    const admin = this.kafka.admin();
    await admin.connect();
    this.admin = admin;
    return admin;
  }

  /**
   * Makes sure every required topic exists, creating only the missing
   * ones with the configured partition count and replication factor.
   * Existing topics are never altered.
   *
   * Creation can fail for reasons that do not matter if the topic is
   * already there or appears meanwhile: the credentials may lack
   * permission to create topics (common on managed brokers, where
   * topics are pre-created), or another relay may create it at the
   * same moment. So after a failed create the topics are listed
   * again, and startup only fails if a required topic is still
   * missing. That error names the missing topics and keeps the
   * broker's reason; it never includes credentials.
   */
  async ensureTopics(topics: readonly string[]): Promise<void> {
    const admin = await this.getAdmin();
    const missing = await this.missingTopics(admin, topics);

    if (missing.length === 0) {
      return;
    }

    try {
      await admin.createTopics({
        topics: missing.map((topic) => ({
          topic,
          numPartitions: this.config.topicPartitions,
          replicationFactor: this.config.topicReplicationFactor,
        })),
      });
    } catch (error) {
      const stillMissing = await this.missingTopics(admin, missing);

      if (stillMissing.length > 0) {
        throw new Error(
          `Kafka topics missing and could not be created: ${stillMissing.join(', ')} ` +
            `(partitions=${this.config.topicPartitions}, ` +
            `replicationFactor=${this.config.topicReplicationFactor}): ` +
            `${describeKafkaError(error)}. Create them on the broker, or set ` +
            'KAFKA_TOPIC_PARTITIONS / KAFKA_TOPIC_REPLICATION_FACTOR to values the broker accepts.',
        );
      }
    }
  }

  private async missingTopics(
    admin: ReturnType<Kafka['admin']>,
    topics: readonly string[],
  ): Promise<string[]> {
    const existing = new Set(await admin.listTopics());
    return topics.filter((topic) => !existing.has(topic));
  }

  // -------------------------------------------------------------------------
  // Consumer
  // -------------------------------------------------------------------------

  private async startConsumer(
    group: string,
    topic: string,
    handler: (message: TransportMessage) => Promise<void>,
  ): Promise<void> {
    const consumer = this.kafka.consumer({
      groupId: group,
      maxBytesPerPartition: 512 * 1024,
    });

    await consumer.connect();
    this.consumerInstance = consumer;

    consumer.on('consumer.crash', () => {
      void this.reconnectConsumer(group, topic, handler);
    });

    await this.subscribeWhenTopicExists(consumer, topic);

    await consumer.run({
      eachMessage: async ({ message }) => {
        await handler({
          key: message.key ? message.key.toString() : '',
          value: message.value ? message.value.toString() : '',
          headers: message.headers
            ? Object.fromEntries(
                Object.entries(message.headers).map(([k, v]) => [
                  k,
                  v === null || v === undefined
                    ? ''
                    : (v as string).toString(),
                ]),
              )
            : undefined,
          offset: message.offset ? Number(message.offset) : undefined,
        });
      },
    });
  }

  /**
   * Subscribes, waiting while the topic does not exist yet. Only the
   * outbox relay creates topics, so a worker that starts first would
   * otherwise exit at boot (found by the real-Kafka harness, ADR 005).
   * kafkajs reports a missing topic as UNKNOWN_TOPIC_OR_PARTITION and
   * leaves the consumer reusable, so the same consumer retries with
   * backoff. Any other error still fails immediately, and closing the
   * transport ends the wait.
   */
  private async subscribeWhenTopicExists(
    consumer: ReturnType<Kafka['consumer']>,
    topic: string,
  ): Promise<void> {
    for (let delayMs = TOPIC_WAIT_INITIAL_MS; ; delayMs = Math.min(delayMs * 2, TOPIC_WAIT_MAX_MS)) {
      try {
        await consumer.subscribe({ topic, fromBeginning: false });
        return;
      } catch (error) {
        if ((error as { type?: string })?.type !== 'UNKNOWN_TOPIC_OR_PARTITION' || this.closed) {
          throw error;
        }
      }

      this.logger.warn(
        `Kafka topic ${topic} does not exist yet (the outbox relay creates it); retrying subscribe in ${delayMs}ms`,
      );
      await new Promise((resolve) => setTimeout(resolve, delayMs));

      if (this.closed) {
        throw new Error(`Kafka transport closed while waiting for topic ${topic}`);
      }
    }
  }

  /**
   * Rebalance/network failure: reconnect and resume from the last
   * committed offset (at-least-once; duplicates are tolerated).
   */
  private async reconnectConsumer(
    group: string,
    topic: string,
    handler: (message: TransportMessage) => Promise<void>,
  ): Promise<void> {
    if (this.closed || this.reconnectTimer) {
      return;
    }

    await this.closeConsumer();

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.startConsumer(group, topic, handler).catch(() => undefined);
    }, 1000);
  }

  private async closeConsumer(): Promise<void> {
    const consumer = this.consumerInstance;
    this.consumerInstance = null;

    if (consumer) {
      await consumer.stop().catch(() => undefined);
      await consumer.disconnect().catch(() => undefined);
    }
  }

  private async closeProducer(): Promise<void> {
    const producer = this.producer;
    this.producer = null;
    this.producerReady = false;

    if (producer) {
      await producer.disconnect().catch(() => undefined);
    }
  }

  private async closeAdmin(): Promise<void> {
    const admin = this.admin;
    this.admin = null;

    if (admin) {
      await admin.disconnect().catch(() => undefined);
    }
  }

  async close(): Promise<void> {
    this.closed = true;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    await this.closeConsumer();
    await this.closeProducer();
    await this.closeAdmin();
  }
}
