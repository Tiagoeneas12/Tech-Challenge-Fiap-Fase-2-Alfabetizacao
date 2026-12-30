
"""
Módulo: test_duplicate_real_sqs.py

Descrição:
    Envia intencionalmente duas mensagens com o mesmo event_id
    para testar a deduplicação implementada pelo Consumer.

Autor: Tiago Eneas Antunes
Data: 29/12/2026

ATENÇÃO:
    Este teste publica mensagens reais na AWS.
"""

from main.config.settings import Settings
from Streaming.messaging.sqs_client import get_sqs_client
from Streaming.producer.event_schema import create_indicator_event
from Streaming.producer.publish_events import publish_events


def main() -> None:
    """Publica duas cópias do mesmo evento na fila SQS."""

    settings = Settings.from_env()
    settings.validate_sqs()

    # Cria o cliente de comunicação com o SQS.
    sqs_client = get_sqs_client()

    # Cria um evento válido com um identificador único.
    evento = create_indicator_event(
        id_municipio="3550308",
        ano=2025,
        serie="2",
        rede="3",
        indicador="taxa_alfabetizacao",
        valor=72.5,
    )

    # Envia o mesmo evento duas vezes.
    eventos = [evento, evento]

    print("Iniciando teste de duplicidade...")
    print("Event ID:", evento["event_id"])
    print("Quantidade de mensagens:", len(eventos))

    resultado = publish_events(
        eventos=eventos,
        queue_url=settings.sqs_queue_url,
        sqs_client=sqs_client,
    )

    print("\nResultado da publicação:")
    print("Total:", resultado["total"])
    print("Publicados:", resultado["published"])
    print("Falhas:", resultado["failed"])

    for registro in resultado["records"]:
        print(
            "Event ID:",
            registro["event_id"],
            "| Status:",
            registro["status"],
            "| Message ID:",
            registro.get("message_id"),
        )

    if resultado["failed"] > 0:
        raise SystemExit("Falha ao publicar todas as mensagens.")

    print("\nDuas mensagens enviadas para o teste de duplicidade.")


if __name__ == "__main__":
    main()
