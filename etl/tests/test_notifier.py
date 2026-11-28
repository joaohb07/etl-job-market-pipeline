"""Unit tests for ETL observability payload formatting and event/webhook dispatch."""

from unittest.mock import MagicMock, patch

from src.observability.notifier import build_webhook_payload, send_pipeline_alert


def test_build_webhook_payload_formats_discord_and_slack() -> None:
    """Verifies platform-specific JSON body keys (``content`` vs ``text``) for Discord and Slack."""
    sample_metrics = {
        "pipeline": "job_market_etl",
        "run_timestamp": "2026-11-28T12-00-00Z",
        "status": "SUCCESS",
        "total_pipeline_duration_ms": 12500.0,
        "sources": {
            "remotive": {"rows_extracted": 15},
            "arbeitnow": {"rows_extracted": 900},
        },
        "silver": {"rows_valid": 915, "rows_dropped": 0},
    }

    discord_payload = build_webhook_payload(
        sample_metrics, "https://discord.com/api/webhooks/123/abc"
    )
    slack_payload = build_webhook_payload(
        sample_metrics, "https://hooks.slack.com/services/T00/B00/XXX"
    )

    assert "content" in discord_payload
    assert "915" in discord_payload["content"]
    assert "text" in slack_payload
    assert "SUCCESS" in slack_payload["text"]


def test_send_pipeline_alert_skips_when_endpoints_unset(monkeypatch) -> None:
    """Ensures delivery is skipped cleanly when neither EVENT_BUS_URL nor WEBHOOK_URL is configured."""
    monkeypatch.delenv("EVENT_BUS_URL", raising=False)
    monkeypatch.delenv("WEBHOOK_URL", raising=False)

    sent = send_pipeline_alert({"status": "SUCCESS"}, webhook_url="", event_bus_url="")
    assert sent is False


def test_send_pipeline_alert_posts_failure_notification(monkeypatch) -> None:
    """Verifies fallback HTTP POST dispatch to a webhook when a pipeline run fails."""
    monkeypatch.delenv("EVENT_BUS_URL", raising=False)
    mock_resp = MagicMock()
    mock_resp.raise_for_status.return_value = None

    with patch("src.observability.notifier.requests.post", return_value=mock_resp) as post_mock:
        sent = send_pipeline_alert(
            {
                "status": "FAILED",
                "run_timestamp": "2026-11-28T12-00-00Z",
                "error": "Upstream timeout",
            },
            webhook_url="https://discord.com/api/webhooks/123/abc",
            event_bus_url="",
        )

    assert sent is True
    post_mock.assert_called_once()
    sent_json = post_mock.call_args.kwargs["json"]
    assert "FAILED" in sent_json["content"]
    assert "Upstream timeout" in sent_json["content"]