import {
  DLX_EXCHANGE_NAME,
  MAIN_QUEUE,
  MAX_RETRIES,
  RETRY_BASE_DELAY_MS,
  RETRY_QUEUE,
} from './broker.js';
import { dispatchToWebhook } from './dispatcher.js';

export const serviceStats = {
  published: 0,
  processed: 0,
  retried: 0,
  deadLettered: 0,
  recentEvents: [],
};

function recordHistory(entry) {
  serviceStats.recentEvents.unshift(entry);
  if (serviceStats.recentEvents.length > 25) {
    serviceStats.recentEvents.pop();
  }
}

export async function handleIncomingMessage(
  channel,
  msg,
  dispatchFn = dispatchToWebhook
) {
  if (!msg) return;

  let event;
  try {
    event = JSON.parse(msg.content.toString('utf8'));
  } catch (err) {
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
    recordHistory({
      eventId: event.eventId,
      type: event.type,
      status: result.skipped ? 'SKIPPED' : 'DELIVERED',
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

export async function startConsumer(channel, dispatchFn = dispatchToWebhook) {
  await channel.consume(MAIN_QUEUE, (msg) => handleIncomingMessage(channel, msg, dispatchFn), {
    noAck: false,
  });
  console.log(`[consumer] Listening on queue "${MAIN_QUEUE}" (maxRetries=${MAX_RETRIES})`);
}
