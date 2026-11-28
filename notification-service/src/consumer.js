/**
 * @fileoverview RabbitMQ worker consumer implementing exponential-backoff retries,
 * Dead Letter Queue (DLQ) routing, and persistent in-app notification history.
 */

import fs from 'node:fs';
import path from 'node:path';
import {
  DLX_EXCHANGE_NAME,
  MAIN_QUEUE,
  MAX_RETRIES,
  RETRY_BASE_DELAY_MS,
  RETRY_QUEUE,
} from './broker.js';
import { dispatchNotification } from './dispatcher.js';

const MAX_STORED_NOTIFICATIONS = 50;
const NOTIFICATIONS_FILE =
  process.env.NOTIFICATIONS_PATH || '/app/metrics/notifications.json';

/** In-memory counters and bounded audit/notification store. */
export const serviceStats = {
  published: 0,
  processed: 0,
  retried: 0,
  deadLettered: 0,
  recentEvents: [],
  notifications: [],
};

/**
 * Loads persisted notifications from disk on startup when the shared metrics volume exists.
 *
 * @param {string} [filePath=NOTIFICATIONS_FILE]
 */
export function loadPersistedNotifications(filePath = NOTIFICATIONS_FILE) {
  try {
    if (fs.existsSync(filePath)) {
      const parsed = JSON.parse(fs.readFileSync(filePath, 'utf8'));
      if (Array.isArray(parsed)) {
        serviceStats.notifications = parsed.slice(0, MAX_STORED_NOTIFICATIONS);
      }
    }
  } catch (err) {
    console.warn('[consumer] Could not load persisted notifications:', err.message);
  }
}

/**
 * Atomically persists the in-app notifications array to disk.
 *
 * @param {string} [filePath=NOTIFICATIONS_FILE]
 */
export function persistNotifications(filePath = NOTIFICATIONS_FILE) {
  try {
    const dir = path.dirname(filePath);
    if (!fs.existsSync(dir)) return;
    const tmpFile = `${filePath}.tmp`;
    fs.writeFileSync(tmpFile, JSON.stringify(serviceStats.notifications, null, 2), 'utf8');
    fs.renameSync(tmpFile, filePath);
  } catch (err) {
    console.warn('[consumer] Could not persist notifications:', err.message);
  }
}

/**
 * Prepends an audit record to ``serviceStats.recentEvents``.
 *
 * @param {object} entry - Delivery audit log entry.
 */
function recordHistory(entry) {
  serviceStats.recentEvents.unshift(entry);
  if (serviceStats.recentEvents.length > 25) {
    serviceStats.recentEvents.pop();
  }
}

/**
 * Prepends an in-app notification to ``serviceStats.notifications`` and saves it to disk.
 *
 * @param {object} notification - Structured notification object.
 * @param {string} [filePath=NOTIFICATIONS_FILE]
 */
export function storeNotification(notification, filePath = NOTIFICATIONS_FILE) {
  if (!notification) return;
  serviceStats.notifications.unshift(notification);
  if (serviceStats.notifications.length > MAX_STORED_NOTIFICATIONS) {
    serviceStats.notifications.pop();
  }
  persistNotifications(filePath);
}

/**
 * Marks either a single notification (by ID) or all notifications as read.
 *
 * @param {string | null} [id=null] - Notification ID, or null to mark all as read.
 * @param {string} [filePath=NOTIFICATIONS_FILE]
 * @returns {number} Updated unread count.
 */
export function markNotificationsRead(id = null, filePath = NOTIFICATIONS_FILE) {
  let changed = false;
  for (const item of serviceStats.notifications) {
    if (!item.read && (id === null || item.id === id)) {
      item.read = true;
      changed = true;
    }
  }
  if (changed) {
    persistNotifications(filePath);
  }
  return serviceStats.notifications.filter((n) => !n.read).length;
}

/**
 * Clears all stored in-app notifications.
 *
 * @param {string} [filePath=NOTIFICATIONS_FILE]
 */
export function clearAllNotifications(filePath = NOTIFICATIONS_FILE) {
  serviceStats.notifications = [];
  persistNotifications(filePath);
}

/**
 * Processes a single RabbitMQ message: builds and stores the in-app notification,
 * schedules an exponential-backoff retry on transient failure, or routes the message
 * to the Dead Letter Exchange (DLX) once retries are exhausted or JSON parsing fails.
 *
 * @param {import('amqplib').Channel} channel - Active AMQP channel.
 * @param {import('amqplib').ConsumeMessage | null} msg - Incoming AMQP message.
 * @param {Function} [dispatchFn=dispatchNotification] - Outbound dispatcher callback.
 * @returns {Promise<void>}
 */
export async function handleIncomingMessage(
  channel,
  msg,
  dispatchFn = dispatchNotification
) {
  if (!msg) return;

  let event;
  try {
    event = JSON.parse(msg.content.toString('utf8'));
  } catch {
    console.error('[consumer] Malformed JSON message, sending directly to DLQ');
    channel.publish(DLX_EXCHANGE_NAME, '', msg.content, { persistent: true });
    serviceStats.deadLettered += 1;
    channel.ack(msg);
    return;
  }

  const headers = msg.properties.headers || {};
  const retryCount = Number(headers['x-retry-count'] || 0);

  try {
    const result = await dispatchFn(event);
    serviceStats.processed += 1;

    if (!result.skipped && result.notification) {
      storeNotification({
        ...result.notification,
        attempts: retryCount + 1,
      });
    }

    recordHistory({
      eventId: event.eventId,
      type: event.type,
      status: result.skipped ? 'SKIPPED' : 'DELIVERED',
      channel: result.channel || 'in-app',
      attempts: retryCount + 1,
      processedAt: new Date().toISOString(),
    });
    channel.ack(msg);
  } catch (err) {
    const nextAttempt = retryCount + 1;

    if (nextAttempt <= MAX_RETRIES) {
      const backoffMs = RETRY_BASE_DELAY_MS * Math.pow(2, retryCount);
      serviceStats.retried += 1;
      console.warn(
        `[consumer] Delivery failed for ${event.eventId} (attempt ${nextAttempt}/${MAX_RETRIES}): ${err.message}. Retrying in ${backoffMs}ms...`
      );

      channel.sendToQueue(RETRY_QUEUE, msg.content, {
        persistent: true,
        expiration: String(backoffMs),
        headers: {
          ...headers,
          'x-retry-count': nextAttempt,
          'x-last-error': err.message,
        },
      });
      channel.ack(msg);
    } else {
      serviceStats.deadLettered += 1;
      console.error(
        `[consumer] Exhausted retries (${MAX_RETRIES}) for ${event.eventId}. Routing to DLQ.`
      );

      channel.publish(DLX_EXCHANGE_NAME, '', msg.content, {
        persistent: true,
        headers: {
          ...headers,
          'x-retry-count': retryCount,
          'x-last-error': err.message,
          'x-dead-lettered-at': new Date().toISOString(),
        },
      });

      storeNotification({
        id: event.eventId,
        type: event.type,
        source: event.source || 'job-market-etl',
        severity: 'warning',
        title: `Event Routed to Dead Letter Queue (${event.type})`,
        summary: `Delivery failed after ${nextAttempt} attempts: ${err.message}`,
        metrics: {},
        attempts: nextAttempt,
        read: false,
        createdAt: new Date().toISOString(),
      });

      recordHistory({
        eventId: event.eventId,
        type: event.type,
        status: 'DEAD_LETTERED',
        attempts: nextAttempt,
        error: err.message,
        processedAt: new Date().toISOString(),
      });
      channel.ack(msg);
    }
  }
}

/**
 * Registers the consumer callback on ``MAIN_QUEUE`` with manual acknowledgments enabled.
 *
 * @param {import('amqplib').Channel} channel - Active AMQP channel.
 * @param {Function} [dispatchFn=dispatchNotification] - Outbound dispatcher callback.
 * @returns {Promise<void>}
 */
export async function startConsumer(channel, dispatchFn = dispatchNotification) {
  loadPersistedNotifications();
  await channel.consume(MAIN_QUEUE, (msg) => handleIncomingMessage(channel, msg, dispatchFn), {
    noAck: false,
  });
  console.log(`[consumer] Listening on queue "${MAIN_QUEUE}" (maxRetries=${MAX_RETRIES})`);
}