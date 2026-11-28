/**
 * @fileoverview Event formatting and outbound delivery to Slack/Discord webhooks
 * or local audit-log fallback when no webhook URL is configured.
 */

/**
 * Formats an incoming pipeline domain event into a Markdown summary string
 * compatible with Discord and Slack webhooks.
 *
 * @param {object} event - Domain event envelope.
 * @param {string} event.type - Event routing key (e.g., ``etl.pipeline.completed`` or ``etl.pipeline.failed``).
 * @param {object} [event.payload={}] - Execution telemetry metrics or error details.
 * @param {string} [event.timestamp] - ISO-8601 timestamp when the event was published.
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
 * Dispatches a formatted event notification to the configured webhook endpoint.
 * Falls back to audit-only logging if ``WEBHOOK_URL`` is unset, and skips success
 * notifications when ``NOTIFY_ON_SUCCESS`` is set to ``false``.
 *
 * @param {object} event - Domain event envelope.
 * @param {typeof fetch} [fetchFn=fetch] - HTTP fetch implementation (injectable for testing).
 * @returns {Promise<{ delivered: boolean, skipped: boolean, channel?: string, reason?: string }>}
 */
export async function dispatchToWebhook(event, fetchFn = fetch) {
  const webhookUrl = process.env.WEBHOOK_URL || '';
  const notifyOnSuccess = (process.env.NOTIFY_ON_SUCCESS || 'true').toLowerCase() === 'true';

  if (event.type === 'etl.pipeline.completed' && !notifyOnSuccess) {
    return { delivered: false, skipped: true, reason: 'NOTIFY_ON_SUCCESS=false' };
  }

  if (!webhookUrl) {
    console.log(`[dispatcher] Audit-only delivery for ${event.eventId} (${event.type})`);
    return { delivered: true, skipped: false, channel: 'audit-log' };
  }

  const text = formatNotificationMessage(event);
  // Slack incoming webhooks expect `{ text }`, whereas Discord webhooks expect `{ content }`
  const body = webhookUrl.includes('slack.com') ? { text } : { content: text };

  const res = await fetchFn(webhookUrl, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!res.ok) {
    throw new Error(`Webhook HTTP ${res.status}`);
  }

  return { delivered: true, skipped: false, channel: 'webhook' };
}