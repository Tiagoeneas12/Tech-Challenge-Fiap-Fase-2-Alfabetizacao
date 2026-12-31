"""
Módulo: publish_events.py

Descrição:
    Ponto de entrada local para gerar e publicar eventos sintéticos do Streaming.
    Exibe prévia local por padrão e exige o argumento explícito `--aws` para
    enviar mensagens reais à fila Amazon SQS Standard configurada no .env.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import argparse
import os

from main.config.settings import Settings
from Streaming.messaging.sqs_client import publish_events
from Streaming.producer.event_generator import generate_events


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--aws", action="store_true", help="Enviar para a fila real")
    args = parser.parse_args()
    settings = Settings.from_env()
    events = generate_events(quantity=int(os.getenv("EVENTS_TO_GENERATE", "10")))
    if not args.aws:
        print(f"Prévia local de {len(events)} eventos", events[0])
        return
    settings.validate_producer()
    result = publish_events(settings.sqs_queue_url, events)
    print(result)


if __name__ == "__main__":
    main()
