
"""
Módulo: publish_one_test_event.py

Descrição:
    Publica um único evento simulado na fila real do Amazon SQS.

Autor: Tiago Eneas Antunes
Data: 29/12/2026

Finalidade:
    Validar a comunicação entre o Producer e a infraestrutura AWS.
"""

from main.config.settings import Settings
from Streaming.messaging.sqs_client import get_sqs_client
from Streaming.producer.event_schema import create_indicator_event
from Streaming.producer.publish_events import publish_event


def main() -> None:
    """Gera e publica um evento de teste na fila SQS."""

    # Carrega e valida as configurações.
    settings = Settings.from_env()
    settings.validate_sqs()

    # Cria o cliente AWS SQS.
    sqs_client = get_sqs_client()

    # Gera um evento educacional simulado válido.
    evento = create_indicator_event(
        id_municipio="3550308",
        ano=2025,
        serie="2",
        rede="3",
        indicador="taxa_alfabetizacao",
        valor=72.5,
    )

    # Publica o evento na fila principal.
    resultado = publish_event(
        evento=evento,
        queue_url=settings.sqs_queue_url,
        sqs_client=sqs_client,
    )

    # Exibe o resultado da publicação.
    print("Resultado da publicação:")
    print("Event ID:", resultado["event_id"])
    print("Status:", resultado["status"])

    if resultado["status"] == "published":
        print("Message ID:", resultado["message_id"])
        print("Evento enviado ao Amazon SQS com sucesso!")

    else:
        print("Falha na publicação:")
        print(resultado["error"])
        raise SystemExit(1)


if __name__ == "__main__":
    main()
