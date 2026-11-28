/**
 * @fileoverview Unit and integration tests for the Notification Service HTTP producer
 * and AMQP consumer retry / Dead Letter Queue (DLQ) workflows using Node's native test runner.
 */

import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { createApp } from '../src/index.js';
import { handleIncomingMessage, serviceStats } from '../src/consumer.js';
import { DLX_EXCHANGE_NAME, RETRY_QUEUE } from '../src/broker.js';

/**
 * Creates an in-memory mock AMQP channel capturing published, queued, and acknowledged messages.
 *
 * @returns {object} Mock AMQP channel instance.
 */
function createMockChannel() {
  return {
    published: [],
    sentToQueue: [],
    acked: [],
    publish(exchange, routingKey, content, options) {
      this.published.push({ exchange, routingKey, content, options });
    },
    sendToQueue(queue, content, options) {
      this.sentToQueue.push({ queue, content, options });
    },
    ack(msg) {
      this.acked.push(msg);
    },
    async checkQueue(name) {
      return { queue: name, messageCount: 2, consumerCount: 0 };
    },
  };
}

describe('Notification Service Producer & Consumer (Retry + DLQ)', () => {
  beforeEach(() => {
    serviceStats.published = 0;
    serviceStats.processed = 0;
    serviceStats.retried = 0;
    serviceStats.deadLettered = 0;
    serviceStats.recentEvents = [];
  });

  it('POST /events validates payload and publishes persistent event to broker', async () => {
    const mockChannel = createMockChannel();
    const app = createApp(() => mockChannel);

    const server = await new Promise((resolve) => {
      const s = app.listen(0, '127.0.0.1', () => resolve(s));
    });
    const baseUrl = `http://127.0.0.1:${server.address().port}`;

    try {
      const badRes = await fetch(`${baseUrl}/events`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ payload: {} }),
      });
      assert.equal(badRes.status, 400);

      const okRes = await fetch(`${baseUrl}/events`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          type: 'etl.pipeline.completed',
          payload: { run_date: '2026-11-25', silver: { rows_valid: 804 } },
        }),
      });
      const body = await okRes.json();

      assert.equal(okRes.status, 202);
      assert.equal(body.accepted, true);
      assert.equal(mockChannel.published.length, 1);
      assert.equal(mockChannel.published[0].routingKey, 'etl.pipeline.completed');
      assert.equal(serviceStats.published, 1);
    } finally {
      await new Promise((r) => server.close(r));
    }
  });

  it('consumer routes failed deliveries to retry queue with exponential backoff', async () => {
    const mockChannel = createMockChannel();
    const msg = {
      content: Buffer.from(JSON.stringify({ eventId: 'evt-1', type: 'etl.pipeline.failed' })),
      properties: { headers: { 'x-retry-count': 0 } },
    };

    await handleIncomingMessage(mockChannel, msg, async () => {
      throw new Error('Discord rate limit 429');
    });

    assert.equal(mockChannel.acked.length, 1);
    assert.equal(mockChannel.sentToQueue.length, 1);
    assert.equal(mockChannel.sentToQueue[0].queue, RETRY_QUEUE);
    assert.equal(mockChannel.sentToQueue[0].options.headers['x-retry-count'], 1);
    assert.equal(serviceStats.retried, 1);
  });

  it('consumer routes message to Dead Letter Exchange after exhausting MAX_RETRIES', async () => {
    const mockChannel = createMockChannel();
    const msg = {
      content: Buffer.from(JSON.stringify({ eventId: 'evt-2', type: 'etl.pipeline.failed' })),
      properties: { headers: { 'x-retry-count': 3 } },
    };

    await handleIncomingMessage(mockChannel, msg, async () => {
      throw new Error('Upstream unavailable');
    });

    assert.equal(mockChannel.acked.length, 1);
    assert.equal(mockChannel.published.length, 1);
    assert.equal(mockChannel.published[0].exchange, DLX_EXCHANGE_NAME);
    assert.equal(serviceStats.deadLettered, 1);
  });
});