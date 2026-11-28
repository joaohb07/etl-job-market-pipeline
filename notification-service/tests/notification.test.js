import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { createApp } from '../src/index.js';
import { handleIncomingMessage, serviceStats } from '../src/consumer.js';
import {
  buildInAppNotification,
  dispatchNotification,
  formatNotificationMessage,
} from '../src/dispatcher.js';

describe('Notification Service — In-App Feed, Retry & DLQ', () => {
  beforeEach(() => {
    serviceStats.published = 0;
    serviceStats.processed = 0;
    serviceStats.retried = 0;
    serviceStats.deadLettered = 0;
    serviceStats.recentEvents = [];
    serviceStats.notifications = [];
  });

  it('builds structured in-app notifications for completed and failed runs', () => {
    const completed = buildInAppNotification({
      eventId: 'evt-1',
      type: 'etl.pipeline.completed',
      timestamp: '2026-11-28T10:00:00Z',
      payload: {
        run_timestamp: '2026-11-28T10-00-00',
        total_pipeline_duration_ms: 4200,
        silver: { rows_valid: 120, rows_dropped: 3, duplicates_removed: 5 },
        sources: { remotive: { rows_extracted: 80 }, arbeitnow: { rows_extracted: 48 } },
      },
    });

    assert.equal(completed.severity, 'success');
    assert.equal(completed.read, false);
    assert.match(completed.summary, /120 valid jobs/);

    const failed = buildInAppNotification({
      eventId: 'evt-2',
      type: 'etl.pipeline.failed',
      payload: { run_timestamp: '2026-11-28T11-00-00', error: 'API timeout' },
    });

    assert.equal(failed.severity, 'error');
    assert.match(failed.summary, /API timeout/);
    assert.match(
      formatNotificationMessage({ type: 'etl.pipeline.failed', payload: { error: 'API timeout' } }),
      /FAILED/
    );
  });

  it('dispatches in-app notifications without requiring WEBHOOK_URL', async () => {
    const result = await dispatchNotification(
      {
        eventId: 'evt-inapp-1',
        type: 'etl.pipeline.completed',
        payload: { silver: { rows_valid: 50 } },
      },
      fetch,
      { webhookUrl: '' }
    );

    assert.equal(result.delivered, true);
    assert.equal(result.channel, 'in-app');
    assert.equal(result.notification.id, 'evt-inapp-1');
  });

  it('stores consumed notifications and exposes GET / PATCH / DELETE /notifications', async () => {
    const published = [];
    const acked = [];

    const mockChannel = {
      publish: (ex, rk, buf, opts) => published.push({ ex, rk, buf, opts }),
      sendToQueue: () => {},
      ack: (msg) => acked.push(msg),
      checkQueue: async () => ({ messageCount: 0, consumerCount: 1 }),
    };

    const app = createApp(() => mockChannel);
    const server = await new Promise((resolve) => {
      const s = app.listen(0, '127.0.0.1', () => resolve(s));
    });
    const baseUrl = `http://127.0.0.1:${server.address().port}`;

    try {
      const postRes = await fetch(`${baseUrl}/events`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          type: 'etl.pipeline.completed',
          payload: { run_timestamp: '2026-11-28T12-00-00', silver: { rows_valid: 88 } },
        }),
      });

      assert.equal(postRes.status, 202);
      assert.equal(published.length, 1);

      await handleIncomingMessage(mockChannel, {
        content: published[0].buf,
        properties: { headers: {} },
      });

      assert.equal(acked.length, 1);

      const listRes = await fetch(`${baseUrl}/notifications`);
      const listBody = await listRes.json();
      assert.equal(listRes.status, 200);
      assert.equal(listBody.unreadCount, 1);
      assert.equal(listBody.notifications.length, 1);

      const readRes = await fetch(`${baseUrl}/notifications/read-all`, { method: 'PATCH' });
      const readBody = await readRes.json();
      assert.equal(readRes.status, 200);
      assert.equal(readBody.unreadCount, 0);

      const clearRes = await fetch(`${baseUrl}/notifications`, { method: 'DELETE' });
      const clearBody = await clearRes.json();
      assert.equal(clearRes.status, 200);
      assert.equal(clearBody.notifications.length, 0);
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });

  it('routes messages to DLQ and creates warning notification after exhausting retries', async () => {
    const dlqPublished = [];
    const mockChannel = {
      publish: (ex, rk, buf) => dlqPublished.push({ ex, rk, buf }),
      sendToQueue: () => {},
      ack: () => {},
    };

    const failingDispatcher = async () => {
      throw new Error('Simulated downstream failure');
    };

    await handleIncomingMessage(
      mockChannel,
      {
        content: Buffer.from(JSON.stringify({ eventId: 'evt-dlq', type: 'etl.pipeline.completed' })),
        properties: { headers: { 'x-retry-count': 3 } },
      },
      failingDispatcher
    );

    assert.equal(dlqPublished.length, 1);
    assert.equal(serviceStats.deadLettered, 1);
    assert.equal(serviceStats.notifications[0].severity, 'warning');
  });
});