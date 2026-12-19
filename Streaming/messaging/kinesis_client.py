"""Publicação de eventos no Amazon Kinesis Data Streams."""

import json

from main.aws.clients import aws_client


def publish_events(stream_name: str, events: list[dict]) -> dict:
    if not stream_name:
        raise ValueError("Informe o nome do Kinesis Data Stream.")
    client = aws_client("kinesis")
    results = []
    # Kinesis PutRecords aceita até 500 registros por chamada.
    for start in range(0, len(events), 500):
        batch = events[start : start + 500]
        response = client.put_records(
            StreamName=stream_name,
            Records=[
                {
                    "Data": json.dumps(event).encode("utf-8"),
                    "PartitionKey": str(event.get("municipio_id", event["event_id"])),
                }
                for event in batch
            ],
        )
        results.append(response)
    return {
        "batches": len(results),
        "failed_record_count": sum(r.get("FailedRecordCount", 0) for r in results),
        "responses": results,
    }
