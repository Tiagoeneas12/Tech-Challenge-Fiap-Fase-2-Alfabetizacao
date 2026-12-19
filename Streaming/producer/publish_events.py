"""Ponto de entrada local para gerar e publicar eventos sintéticos."""

import os

from main.config.settings import Settings
from Streaming.messaging.kinesis_client import publish_events
from Streaming.producer.event_generator import generate_events


def main() -> None:
    settings = Settings.from_env()
    events = generate_events(quantity=int(os.getenv("EVENTS_TO_GENERATE", "10")))
    result = publish_events(settings.kinesis_stream_name, events)
    print(result)


if __name__ == "__main__":
    main()
