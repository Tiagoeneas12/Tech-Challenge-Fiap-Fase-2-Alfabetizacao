
"""
Verifica as configurações das filas Amazon SQS.

Autor: Tiago Eneas Antunes
Data: 29/12/2026
Descrição:
    Consulta os atributos da fila principal e da DLQ.
    Não envia nem modifica mensagens.
"""

import json

from main.aws.clients import aws_client
from main.config.settings import Settings


def main() -> None:
    """Consulta os atributos das filas SQS configuradas."""

    settings = Settings.from_env()
    settings.validate_sqs()

    client = aws_client("sqs")

    filas = [
        ("Principal", settings.sqs_queue_url),
        ("DLQ", settings.sqs_dead_letter_queue_url),
    ]

    for nome, url in filas:

        print(f"\n========== FILA {nome} ==========")

        if not url:
            print("URL não configurada.")
            continue

        atributos = client.get_queue_attributes(
            QueueUrl=url,
            AttributeNames=["All"],
        )["Attributes"]

        print("ARN:", atributos.get("QueueArn"))
        print(
            "Retenção:",
            atributos.get("MessageRetentionPeriod"),
            "segundos",
        )
        print(
            "Visibility Timeout:",
            atributos.get("VisibilityTimeout"),
            "segundos",
        )
        print("FIFO:", atributos.get("FifoQueue", "false"))

        if nome == "Principal":
            politica = json.loads(
                atributos.get("RedrivePolicy", "{}")
            )

            print(
                "Tentativas máximas:",
                politica.get("maxReceiveCount"),
            )
            print(
                "ARN da DLQ:",
                politica.get("deadLetterTargetArn"),
            )


if __name__ == "__main__":
    main()
