/**
 * @fileoverview Event formatting into structured in-app notifications,
 * with optional webhook delivery when WEBHOOK_URL is configured.
 */

/**
 * Formats an incoming pipeline domain event into a Markdown summary string
 * compatible with optional Discord/Slack webhooks.
 *
 * @param {object} event - Domain event envelope.
 * @returns {string} Formatted Markdown alert message.
 */
export function formatNotificationMessage(event) {
  const { type, payload = {}, timestamp } = event;
  const runTs = payload.run_timestamp || payload.run_date || 'unknown';

  if (type === 'etl.pipeline.failed') {
    const errorMsg = payload.error || 'Unknown pipeline error';
    return `🚨 **Job Market ETL FAILED** (\`${runTs}\`)\n• Error: \`${errorMsg}\`\n• Timestamp: ${timestamp}`;
  }

  const validRows = payload.silver?.rows_valid ?? 0;
  const droppedRows = payload.silver?.rows_dropped ?? 0;
  const durationSec = payload.total_pipeline_duration_ms
    ? (payload.total_pipeline_duration_ms / 1000).toFixed(1)
    : 'N/A';

  const sourcesSummary = Object.entries(payload.sources || {})
    .map(([src, info]) => `${src}: ${info.rows_extracted ?? 0}`)
    .join(' | ');

  return (
    `✅ **Job Market ETL Completed** (\`${runTs}\`)\n` +
    `• Valid Silver Jobs: **${validRows}** (dropped: ${droppedRows})\n` +
    `• Sources: ${sourcesSummary || 'N/A'}\n` +
    `• Duration: ${durationSec}s`
  );
}

/**
 * Builds a structured in-app notification record from a pipeline domain event.
 *
 * @param {object} event - Domain event envelope.
 * @param {number} [attempts=1] - Delivery attempt count.
 * @returns {object} Structured notification object for the dashboard UI.
 */
export function buildInAppNotification(event, attempts = 1) {
  const { eventId, type, source = 'job-market-etl', payload = {}, timestamp } = event;
  const runTs = payload.run_timestamp || payload.run_date || 'N/A';
  const createdAt = timestamp || new Date().toISOString();

  if (type === 'etl.pipeline.failed') {
    return {
      id: eventId,
      type,
      source,
      severity: 'error',
      title: `Pipeline Execution Failed (${runTs})`,
      summary: payload.error || 'Unhandled error during ETL execution.',
      metrics: {
        runTimestamp: runTs,
        stage: payload.failed_stage || 'unknown',
      },
      attempts,
      read: false,
      createdAt,
    };
  }

  const validRows = payload.silver?.rows_valid ?? 0;
  const droppedRows = payload.silver?.rows_dropped ?? 0;
  const duplicatesRemoved = payload.silver?.duplicates_removed ?? 0;
  const durationSec = payload.total_pipeline_duration_ms
    ? (payload.total_pipeline_duration_ms / 1000).toFixed(1)
    : null;

  const sourcesList = Object.entries(payload.sources || {}).map(
    ([src, info]) => `${src} (${info.rows_extracted ?? 0})`
  );

  const summaryParts = [
    `${validRows.toLocaleString()} valid jobs promoted to Silver`,
    duplicatesRemoved > 0 ? `${duplicatesRemoved} duplicates removed` : null,
    droppedRows > 0 ? `${droppedRows} dropped` : null,
    durationSec ? `completed in ${durationSec}s` : null,
  ].filter(Boolean);

  return {
    id: eventId,
    type,
    source,
    severity: 'success',
    title: `Pipeline Run Completed (${runTs})`,
    summary: summaryParts.join(' • '),
    metrics: {
      runTimestamp: runTs,
      validRows,
      droppedRows,
      duplicatesRemoved,
      durationMs: payload.total_pipeline_duration_ms ?? null,
      sources: sourcesList,
    },
    attempts,
    read: false,
    createdAt,
  };
}

/**
 * Processes an incoming event into an in-app notification and optionally forwards
 * it to an external webhook if ``WEBHOOK_URL`` is explicitly provided.
 *
 * @param {object} event - Domain event envelope.
 * @param {typeof fetch} [fetchFn=fetch] - HTTP fetch implementation (injectable for testing).
 * @param {object} [options={}] - Optional overrides for testing.
 * @param {string} [options.webhookUrl] - Optional webhook target URL.
 * @param {boolean} [options.notifyOnSuccess] - Whether to send success notifications.
 * @returns {Promise<{ delivered: boolean, skipped: boolean, channel: string, notification?: object, reason?: string }>}
 */
export async function dispatchNotification(event, fetchFn = fetch, options = {}) {
  const webhookUrl = options.webhookUrl ?? (process.env.WEBHOOK_URL || '');
  const notifyOnSuccess =
    options.notifyOnSuccess ??
    (process.env.NOTIFY_ON_SUCCESS || 'true').toLowerCase() === 'true';

  if (event.type === 'etl.pipeline.completed' && !notifyOnSuccess) {
    return { delivered: false, skipped: true, channel: 'in-app', reason: 'NOTIFY_ON_SUCCESS=false' };
  }

  const notification = buildInAppNotification(event);

  if (!webhookUrl) {
    return {
      delivered: true,
      skipped: false,
      channel: 'in-app',
      notification,
    };
  }

  const text = formatNotificationMessage(event);
  const body = webhookUrl.includes('slack.com') ? { text } : { content: text };

  const res = await fetchFn(webhookUrl, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!res.ok) {
    throw new Error(`Webhook HTTP ${res.status}`);
  }

  return {
    delivered: true,
    skipped: false,
    channel: 'in-app+webhook',
    notification,
  };
}

// Backward-compatible alias
export const dispatchToWebhook = dispatchNotification;