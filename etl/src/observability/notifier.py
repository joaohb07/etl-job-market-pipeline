"""Event publisher and webhook alert dispatcher for ETL observability.

Supports decoupled event-driven delivery via the RabbitMQ-backed notification
microservice (``EVENT_BUS_URL``) with automatic fallback to direct Slack/Discord
webhooks (``WEBHOOK_URL``).
"""

import logging
import os
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger(__name__)


def build_webhook_payload(metrics: Dict[str, Any], webhook_url: str) -> Dict[str, Any]:
    """Formats pipeline telemetry into a Slack- or Discord-compatible JSON body.

    Args:
        metrics: Completed or failed pipeline telemetry dictionary.
        webhook_url: Target webhook URL used to determine payload key conventions.

    Returns:
        A dictionary containing either ``{"text": ...}`` (Slack) or ``{"content": ...}`` (Discord).
    """
    status = metrics.get("status", "UNKNOWN")
    run_id = metrics.get("run_timestamp") or metrics.get("run_date", "N/A")
    duration_ms = metrics.get("total_pipeline_duration_ms", metrics.get("duration_ms", 0))
    silver = metrics.get("silver", {})
    sources = metrics.get("sources", {})
    error = metrics.get("error")

    icon = "✅" if status == "SUCCESS" else "🚨"
    source_summary = ", ".join(
        f"{name}: {info.get('rows_extracted', 0)}" for name, info in sources.items()
    )

    lines = [
        f"{icon} **Job Market ETL — {status}** (`{run_id}`)",
        f"• **Valid Silver Jobs:** {silver.get('rows_valid', 0)} (dropped: {silver.get('rows_dropped', 0)})",
        f"• **Sources:** {source_summary or 'none'}",
        f"• **Duration:** {round(duration_ms / 1000, 2)}s",
    ]
    if error:
        lines.append(f"• **Error:** `{error}`")

    message = "\n".join(lines)
    if "slack.com" in webhook_url:
        return {"text": message}
    return {"content": message}


def send_pipeline_alert(
    metrics: Dict[str, Any],
    webhook_url: Optional[str] = None,
    event_bus_url: Optional[str] = None,
) -> bool:
    """Emits an ETL lifecycle event to the message broker or legacy webhook.

    Best-effort delivery: network or broker failures are logged as warnings so
    notification issues never fail an already completed ETL data load.

    Args:
        metrics: Telemetry dictionary summarizing the pipeline execution.
        webhook_url: Optional override for ``WEBHOOK_URL``.
        event_bus_url: Optional override for ``EVENT_BUS_URL``.

    Returns:
        ``True`` if the event or webhook was delivered successfully; ``False`` otherwise.
    """
    status = metrics.get("status", "UNKNOWN")
    notify_on_success = os.getenv("NOTIFY_ON_SUCCESS", "true").lower() == "true"

    if status == "SUCCESS" and not notify_on_success:
        logger.info("Skipping alert because NOTIFY_ON_SUCCESS=false")
        return False

    # Primary path: publish domain event to the RabbitMQ producer API
    resolved_bus_url = event_bus_url if event_bus_url is not None else os.getenv("EVENT_BUS_URL", "").strip()
    if resolved_bus_url:
        event_type = "etl.pipeline.failed" if status == "FAILED" else "etl.pipeline.completed"
        try:
            response = requests.post(
                resolved_bus_url,
                json={"type": event_type, "source": "job-market-etl", "payload": metrics},
                timeout=10,
            )
            response.raise_for_status()
            logger.info("Published %s event to %s", event_type, resolved_bus_url)
            return True
        except Exception as exc:
            logger.warning("Failed to publish event to %s: %s", resolved_bus_url, exc)
            return False

    # Fallback path: direct webhook dispatch when no event bus is configured
    resolved_url = webhook_url if webhook_url is not None else os.getenv("WEBHOOK_URL", "").strip()
    if not resolved_url:
        logger.info("Neither EVENT_BUS_URL nor WEBHOOK_URL configured; skipping notification.")
        return False

    payload = build_webhook_payload(metrics, resolved_url)
    try:
        response = requests.post(resolved_url, json=payload, timeout=10)
        response.raise_for_status()
        logger.info("Pipeline alert sent successfully (status=%s)", status)
        return True
    except Exception as exc:
        logger.warning("Failed to send pipeline alert: %s", exc)
        return False