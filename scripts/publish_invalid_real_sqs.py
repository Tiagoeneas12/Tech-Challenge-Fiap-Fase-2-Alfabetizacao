
"""
Módulo: test_invalid_real_sqs.py

Descrição:
    Publica um evento intencionalmente inválido na fila real do SQS
    para testar a validação do Consumer e o redirecionamento para DLQ.

Autor: Tiago Eneas Antunes
Data: 29/12/2026

ATENÇÃO:
    Este teste publica uma mensagem real na AWS.
"""

from main.config.settings import Settings
from Streaming.messaging.sqs_client import get_sqs_client
from Streaming.producer.event_schema import create_indicator_event
from Streaming.producer.publish_events import publish_event


def main() -> None:
    """Publica um evento sem o campo indicador."""

    settings = Settings.from_env()
    settings.validate_sqs()

    sqs_client = get_sqs_client()

    # Cria inicialmente um evento válido.
    evento = create_indicator_event(
        id_municipio="3550308",
        ano=2025,
        serie="2",
        rede="3",
        indicador="taxa_alfabetizacao",
        valor=72.5,
    )

    # Remove intencionalmente um campo obrigatório.
    evento["payload"].pop("indicador")

    print("Iniciando teste de evento inválido...")
    print("Event ID:", evento["event_id"])
    print("Erro simulado: campo 'indicador' ausente")

    # Publica o evento na fila principal.
    resultado = publish_event(
        evento=evento,
        queue_url=settings.sqs_queue_url,
        sqs_client=sqs_client,
    )

    print("\nResultado da publicação:")
    print("Status:", resultado["status"])

    if resultado["status"] == "published":
        print("Message ID:", resultado["message_id"])
        print("Evento inválido enviado para o Consumer.")

    else:
        print("Falha na publicação:")
        print(resultado["error"])
        raise SystemExit(1)


if __name__ == "__main__":
    main()
