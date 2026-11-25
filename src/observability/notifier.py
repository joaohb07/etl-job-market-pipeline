import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)


def build_webhook_payload(metrics: dict[str, Any], webhook_url: str) -> dict[str, Any]:
    """Formata o relatório de execução para Discord ou Slack Incoming Webhooks."""
    status = metrics.get("status", "UNKNOWN")
    run_date = metrics.get("run_date", "N/A")
    pipeline_name = metrics.get("pipeline", "job_market_etl")
    duration_ms = metrics.get("total_pipeline_duration_ms") or metrics.get("duration_ms", 0)

    is_success = status == "SUCCESS"
    icon = "✅" if is_success else "🚨"
    header = f"{icon} **{pipeline_name}** | `{status}` (`{run_date}`)"

    sources = metrics.get("sources", {})
    remotive_cnt = sources.get("remotive", {}).get("rows_extracted", 0)
    arbeitnow_cnt = sources.get("arbeitnow", {}).get("rows_extracted", 0)

    silver = metrics.get("silver", {})
    valid_cnt = silver.get("rows_valid", 0)
    dropped_cnt = silver.get("rows_dropped", 0)

    lines = [
        header,
        f"• **Extracted:** Remotive `{remotive_cnt}` | Arbeitnow `{arbeitnow_cnt}`",
        f"• **Silver Valid / Dropped:** `{valid_cnt}` / `{dropped_cnt}`",
        f"• **Duration:** `{duration_ms} ms`",
    ]

    if not is_success and metrics.get("error"):
        lines.append(f"• **Error:** `{metrics['error']}`")

    message_text = "\n".join(lines)

    # Discord usa "content"; Slack usa "text"
    if "discord.com" in webhook_url or "discordapp.com" in webhook_url:
        return {"content": message_text}
    return {"text": message_text}


def send_pipeline_alert(
    metrics: dict[str, Any],
    webhook_url: str | None = None,
    notify_on_success: bool | None = None,
    timeout: int = 10,
) -> bool:
    """
    Envia alerta de observabilidade para o webhook configurado.
    Devolve True se enviado com sucesso, False se ignorado ou se falhar.
    """
    target_url = (webhook_url if webhook_url is not None else os.getenv("WEBHOOK_URL", "")).strip()
    if not target_url:
        logger.debug("WEBHOOK_URL not configured; skipping alert notification.")
        return False

    send_success = (
        notify_on_success
        if notify_on_success is not None
        else os.getenv("NOTIFY_ON_SUCCESS", "true").lower() in ("1", "true", "yes")
    )

    if metrics.get("status") == "SUCCESS" and not send_success:
        logger.info("Pipeline succeeded and NOTIFY_ON_SUCCESS=false; skipping webhook.")
        return False

    payload = build_webhook_payload(metrics, target_url)

    try:
        response = requests.post(target_url, json=payload, timeout=timeout)
        response.raise_for_status()
        logger.info("Webhook alert sent successfully (status=%s).", metrics.get("status"))
        return True
    except Exception as exc:
        logger.warning("Failed to send webhook alert: %s", exc)
        return False