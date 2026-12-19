"""Persistência de eventos em JSON no Amazon S3."""

import json
from datetime import UTC, datetime

from main.aws.clients import aws_client
from main.config.settings import Settings


def write_event_to_s3(
    event: dict,
    settings: Settings,
    layer: str,
    run_date: datetime | None = None,
) -> str:
    current = run_date or datetime.now(UTC)
    event_id = str(event["event_id"])
    key = (
        f"{settings.s3_prefix}/{layer}/streaming/"
        f"year={current:%Y}/month={current:%m}/day={current:%d}/"
        f"{event_id}.json"
    )
    aws_client("s3").put_object(
        Bucket=settings.s3_bucket,
        Key=key,
        Body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    return key
