from typing import Dict
from slack.web.client import WebClient
import logging
import os

logger = logging.getLogger(__name__)

SLACK_BOT_TOKEN = os.environ["SLACK_BOT_TOKEN"]
SLACK_CHANNEL = "#all-cdp"

client = WebClient(token=SLACK_BOT_TOKEN)


def slack_notification_on_failure(context: Dict):
    """Send a Slack notification when an Airflow task fails."""

    ti = context["task_instance"]

    message = (
        ":red_circle: *Airflow Task Failed*\n\n"
        f"*DAG:* `{ti.dag_id}`\n"
        f"*Task:* `{ti.task_id}`\n"
        f"*Run:* `{context['logical_date']}`\n"
        f"*Try:* {ti.try_number}\n"
        f"*Log:* {ti.log_url}"
    )

    try:
        client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=message,
        )
    except Exception as e:
        logger.exception(
            "Failed to send Slack notification: %s",
            e.response.get("error", str(e)),
        )
    except Exception:
        logger.exception("Unexpected error while sending Slack notification.")

def slack_notification_on_success(context: Dict):
    dag_run = context["dag_run"]

    message = (
        ":white_check_mark: *Airflow DAG Succeeded*\n\n"
        f"*DAG:* `{dag_run.dag_id}`\n"
        f"*Run:* `{dag_run.run_id}`\n"
        f"*Execution:* `{context['logical_date']}`"
    )

    try:
        client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=message,
        )
    except Exception as e:
        logger.exception(
            "Failed to send Slack notification: %s",
            e.response.get("error", str(e)),
        )

