import crypto from 'node:crypto';
import express from 'express';
import { fileURLToPath } from 'node:url';
import {
  DLQ_QUEUE,
  EXCHANGE_NAME,
  connectBrokerWithRetry,
} from './broker.js';
import { serviceStats, startConsumer } from './consumer.js';

export function createApp(getChannel) {
  const app = express();
  app.use(express.json({ limit: '1mb' }));

  app.get('/health', (_req, res) => {
    const channel = getChannel();
    const brokerConnected = Boolean(channel);
    res.status(brokerConnected ? 200 : 503).json({
      service: 'notification-service',
      status: brokerConnected ? 'healthy' : 'degraded',
      brokerConnected,
      stats: {
        published: serviceStats.published,
        processed: serviceStats.processed,
        retried: serviceStats.retried,
        deadLettered: serviceStats.deadLettered,
      },
      timestamp: new Date().toISOString(),
    });
  });

  // Producer endpoint: recebe eventos do ETL e publica na exchange RabbitMQ
  app.post('/events', (req, res) => {
    const channel = getChannel();
    if (!channel) {
      return res.status(503).json({ error: 'Message broker unavailable' });
    }

    const { type, payload, source = 'job-market-etl' } = req.body || {};
    if (!type || typeof type !== 'string') {
      return res.status(400).json({ error: 'Field "type" (string) is required' });
    }

    const event = {
      eventId: crypto.randomUUID(),
      type,
      source,
      timestamp: new Date().toISOString(),
      payload: payload || {},
    };

    channel.publish(EXCHANGE_NAME, type, Buffer.from(JSON.stringify(event)), {
      persistent: true,
      contentType: 'application/json',
      messageId: event.eventId,
      headers: { 'x-retry-count': 0 },
    });

    serviceStats.published += 1;
    return res.status(202).json({
      accepted: true,
      eventId: event.eventId,
      routingKey: type,
    });
  });

  // Observabilidade: histórico recente de entregas e inspeção da DLQ
  app.get('/events/history', (_req, res) => {
    res.json({
      stats: serviceStats,
    });
  });

  app.get('/dlq', async (_req, res) => {
    const channel = getChannel();
    if (!channel) {
      return res.status(503).json({ error: 'Message broker unavailable' });
    }
    const queueInfo = await channel.checkQueue(DLQ_QUEUE);
    res.json({
      queue: DLQ_QUEUE,
      messageCount: queueInfo.messageCount,
      consumerCount: queueInfo.consumerCount,
    });
  });

  return app;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const PORT = process.env.PORT || 4000;
  let activeChannel = null;

  const app = createApp(() => activeChannel);

  app.listen(PORT, async () => {
    console.log(`[notification-service] HTTP API listening on port ${PORT}`);
    try {
      const { conn, channel } = await connectBrokerWithRetry();
      activeChannel = channel;
      await startConsumer(channel);

      conn.on('close', () => {
        activeChannel = null;
        console.warn('[notification-service] RabbitMQ connection closed.');
      });
    } catch (err) {
      console.error('[notification-service] Fatal broker error:', err.message);
    }
  });
}
