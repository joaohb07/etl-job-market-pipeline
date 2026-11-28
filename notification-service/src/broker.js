/**
 * @fileoverview RabbitMQ connection management and topology declaration
 * (main topic exchange, main queue, exponential-backoff retry queue, and DLQ).
 */

import amqp from 'amqplib';

export const EXCHANGE_NAME = 'job_market.events';
export const DLX_EXCHANGE_NAME = 'job_market.events.dlx';
export const MAIN_QUEUE = 'job_market.notifications.q';
export const RETRY_QUEUE = 'job_market.notifications.retry.q';
export const DLQ_QUEUE = 'job_market.notifications.dlq';

export const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);
export const RETRY_BASE_DELAY_MS = Number(process.env.RETRY_BASE_DELAY_MS || 2000);

/**
 * Asserts the durable exchanges, queues, and routing bindings required by the notification worker.
 *
 * @param {import('amqplib').Channel} channel - Active AMQP channel.
 * @returns {Promise<void>}
 */
export async function setupTopology(channel) {
  await channel.assertExchange(EXCHANGE_NAME, 'topic', { durable: true });
  await channel.assertExchange(DLX_EXCHANGE_NAME, 'fanout', { durable: true });

  // Dead Letter Queue: stores messages that exhausted all delivery retry attempts
  await channel.assertQueue(DLQ_QUEUE, { durable: true });
  await channel.bindQueue(DLQ_QUEUE, DLX_EXCHANGE_NAME, '');

  // Retry Queue: holds failed messages for a per-message TTL before routing back to the main exchange
  await channel.assertQueue(RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': EXCHANGE_NAME,
    },
  });

  // Main Queue: primary work queue consumed by the notification worker
  await channel.assertQueue(MAIN_QUEUE, { durable: true });
  await channel.bindQueue(MAIN_QUEUE, EXCHANGE_NAME, 'etl.#');
  await channel.bindQueue(MAIN_QUEUE, EXCHANGE_NAME, 'job.#');
}

/**
 * Establishes a RabbitMQ connection with fixed-interval retries and initializes the broker topology.
 *
 * @param {string} [url] - AMQP connection URI.
 * @param {number} [retries=10] - Maximum number of connection attempts.
 * @param {number} [delayMs=3000] - Delay in milliseconds between connection attempts.
 * @returns {Promise<{ conn: import('amqplib').ChannelModel, channel: import('amqplib').Channel }>}
 */
export async function connectBrokerWithRetry(
  url = process.env.RABBITMQ_URL || 'amqp://guest:guest@rabbitmq:5672',
  retries = 10,
  delayMs = 3000
) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const conn = await amqp.connect(url);
      const channel = await conn.createChannel();
      await channel.prefetch(1);
      await setupTopology(channel);
      return { conn, channel };
    } catch (err) {
      console.warn(
        `[broker] RabbitMQ not ready (attempt ${attempt}/${retries}): ${err.message}`
      );
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  throw new Error('Could not connect to RabbitMQ after retries');
}