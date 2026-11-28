/**
 * @fileoverview HTTP producer and observability API for the Notification Service.
 * Exposes endpoints to ingest ETL events into RabbitMQ, serve persisted in-app notifications,
 * check service health, and monitor Dead Letter Queue depth.
 */

import crypto from 'node:crypto';
import express from 'express';
import { fileURLToPath } from 'node:url';
import {
  DLQ_QUEUE,
  EXCHANGE_NAME,
  connectBrokerWithRetry,
} from './broker.js';
import {
  clearAllNotifications,
  loadPersistedNotifications,
  markNotificationsRead,
  serviceStats,
  startConsumer,
} from './consumer.js';

/**
 * Creates and configures the Express application instance.
 *
 * @param {() => import('amqplib').Channel | null} getChannel - Accessor returning the active AMQP channel.
 * @returns {import('express').Express} Configured Express app.
 */
export function createApp(getChannel) {
  const app = express();
  app.use(express.json({ limit: '1mb' }));

  // Liveness and broker connectivity check
  app.get('/health', (_req, res) => {
    const channel = getChannel();
    const brokerConnected = Boolean(channel);
    const unreadCount = serviceStats.notifications.filter((n) => !n.read).length;

    res.status(brokerConnected ? 200 : 503).json({
      service: 'notification-service',
      status: brokerConnected ? 'healthy' : 'degraded',
      brokerConnected,
      unreadCount,
      stats: {
        published: serviceStats.published,
        processed: serviceStats.processed,
        retried: serviceStats.retried,
        deadLettered: serviceStats.deadLettered,
      },
      timestamp: new Date().toISOString(),
    });
  });

  // Producer endpoint: accepts domain events from the ETL pipeline and publishes them to RabbitMQ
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

  // In-App Notifications Feed
  app.get('/notifications', (_req, res) => {
    const unreadCount = serviceStats.notifications.filter((n) => !n.read).length;
    res.json({
      unreadCount,
      notifications: serviceStats.notifications,
    });
  });

  // Mark all notifications as read
  app.patch('/notifications/read-all', (_req, res) => {
    const unreadCount = markNotificationsRead(null);
    res.json({ unreadCount });
  });

  // Mark a single notification as read
  app.patch('/notifications/:id/read', (req, res) => {
    const unreadCount = markNotificationsRead(req.params.id);
    res.json({ unreadCount });
  });

  // Clear notification feed
  app.delete('/notifications', (_req, res) => {
    clearAllNotifications();
    res.json({ unreadCount: 0, notifications: [] });
  });

  // Observability endpoint: returns aggregate counters and the recent delivery audit log
  app.get('/events/history', (_req, res) => {
    res.json({
      stats: serviceStats,
    });
  });

  // Observability endpoint: inspects current message and consumer counts in the Dead Letter Queue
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

// Bootstrap HTTP server and AMQP worker only when executed directly as the main module
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const PORT = process.env.PORT || 4000;
  let activeChannel = null;

  loadPersistedNotifications();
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