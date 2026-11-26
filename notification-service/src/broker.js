import amqp from 'amqplib';

export const EXCHANGE_NAME = 'job_market.events';
export const DLX_EXCHANGE_NAME = 'job_market.events.dlx';
export const MAIN_QUEUE = 'job_market.notifications.q';
export const RETRY_QUEUE = 'job_market.notifications.retry.q';
export const DLQ_QUEUE = 'job_market.notifications.dlq';

export const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);
export const RETRY_BASE_DELAY_MS = Number(process.env.RETRY_BASE_DELAY_MS || 2000);

export async function setupTopology(channel) {
  await channel.assertExchange(EXCHANGE_NAME, 'topic', { durable: true });
  await channel.assertExchange(DLX_EXCHANGE_NAME, 'fanout', { durable: true });

  // Dead Letter Queue: armazena mensagens que esgotaram todas as tentativas
  await channel.assertQueue(DLQ_QUEUE, { durable: true });
  await channel.bindQueue(DLQ_QUEUE, DLX_EXCHANGE_NAME, '');

  // Retry Queue: segura mensagens falhadas por um TTL e devolve para a exchange principal
  await channel.assertQueue(RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': EXCHANGE_NAME,
    },
  });

  // Main Queue: fila principal consumida pelo worker
  await channel.assertQueue(MAIN_QUEUE, { durable: true });
  await channel.bindQueue(MAIN_QUEUE, EXCHANGE_NAME, 'etl.#');
  await channel.bindQueue(MAIN_QUEUE, EXCHANGE_NAME, 'job.#');
}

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
