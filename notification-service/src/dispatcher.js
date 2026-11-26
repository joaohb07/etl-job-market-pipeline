export function formatNotificationMessage(event) {
  const { type, payload = {}, timestamp } = event;

  if (type === 'etl.pipeline.failed') {
    const runDate = payload.run_date || 'unknown';
    const errorMsg = payload.error || 'Unknown pipeline error';
    return `🚨 **Job Market ETL FAILED** (${runDate})\n• Error: \`${errorMsg}\`\n• Timestamp: ${timestamp}`;
  }

  const runDate = payload.run_date || 'unknown';
  const validRows = payload.silver?.rows_valid ?? 0;
  const droppedRows = payload.silver?.rows_dropped ?? 0;
  const durationSec = payload.total_pipeline_duration_ms
    ? (payload.total_pipeline_duration_ms / 1000).toFixed(1)
    : 'N/A';

  const sourcesSummary = Object.entries(payload.sources || {})
    .map(([src, info]) => `${src}: ${info.rows_extracted ?? 0}`)
    .join(' | ');

  return (
    `✅ **Job Market ETL Completed** (${runDate})\n` +
    `• Valid Silver Jobs: **${validRows}** (dropped: ${droppedRows})\n` +
    `• Sources: ${sourcesSummary || 'N/A'}\n` +
    `• Duration: ${durationSec}s`
  );
}

export async function dispatchToWebhook(event, fetchFn = fetch) {
  const webhookUrl = process.env.WEBHOOK_URL || '';
  const notifyOnSuccess = (process.env.NOTIFY_ON_SUCCESS || 'true').toLowerCase() === 'true';

  if (event.type === 'etl.pipeline.completed' && !notifyOnSuccess) {
    return { delivered: false, skipped: true, reason: 'NOTIFY_ON_SUCCESS=false' };
  }

  if (!webhookUrl) {
    // Sem webhook externo configurado: registra em audit log local e confirma entrega
    console.log(`[dispatcher] Audit-only delivery for ${event.eventId} (${event.type})`);
    return { delivered: true, skipped: false, channel: 'audit-log' };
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

  return { delivered: true, skipped: false, channel: 'webhook' };
}
