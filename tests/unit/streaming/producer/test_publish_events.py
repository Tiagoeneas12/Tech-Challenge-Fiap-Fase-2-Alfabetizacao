
"""
Testes unitários do módulo publish_events.py.

Autor: Tiago Eneas Antunes
Data: 29/12/2026
Descrição:
    Testa a publicação de eventos no Amazon SQS utilizando mocks,
    sem depender de uma conexão real com a AWS.
"""

from unittest.mock import MagicMock

from botocore.exceptions import ClientError

from Streaming.producer.publish_events import publish_events


def criar_evento(event_id: str, valor: float = 72.5) -> dict:
    """Cria um evento de exemplo para os testes."""

    return {
        "event_id": event_id,
        "event_type": "INDICADOR_ATUALIZADO",
        "schema_version": "1.0",
        "produced_at": "2026-12-29T18:30:00Z",
        "origem": "simulado",
        "payload": {
            "id_municipio": "3550308",
            "ano": 2025,
            "serie": "2",
            "rede": "3",
            "indicador": "taxa_alfabetizacao",
            "valor": valor,
        },
    }


def test_publicar_lote_com_sucesso():
    """Verifica se 12 eventos são enviados em dois lotes."""

    eventos = [
        criar_evento(f"evt-{indice}")
        for indice in range(12)
    ]

    sqs_client = MagicMock()

    def resposta_sucesso(**kwargs):
        return {
            "Successful": [
                {
                    "Id": entrada["Id"],
                    "MessageId": f"aws-{entrada['Id']}",
                }
                for entrada in kwargs["Entries"]
            ],
            "Failed": [],
        }

    sqs_client.send_message_batch.side_effect = resposta_sucesso

    resultado = publish_events(
        eventos=eventos,
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    assert resultado["total"] == 12
    assert resultado["published"] == 12
    assert resultado["failed"] == 0

    # O SQS recebe no máximo 10 mensagens por lote.
    assert sqs_client.send_message_batch.call_count == 2

    tamanhos_lotes = [
        len(chamada.kwargs["Entries"])
        for chamada in sqs_client.send_message_batch.call_args_list
    ]

    assert tamanhos_lotes == [10, 2]


def test_publicar_lote_com_sucesso_parcial():
    """Verifica o tratamento de sucessos e falhas na mesma requisição."""

    eventos = [
        criar_evento("evt-001"),
        criar_evento("evt-002"),
    ]

    sqs_client = MagicMock()

    sqs_client.send_message_batch.return_value = {
        "Successful": [
            {
                "Id": "msg-0",
                "MessageId": "aws-001",
            }
        ],
        "Failed": [
            {
                "Id": "msg-1",
                "Code": "InvalidMessageContents",
                "Message": "Falha simulada",
                "SenderFault": True,
            }
        ],
    }

    resultado = publish_events(
        eventos=eventos,
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    assert resultado["total"] == 2
    assert resultado["published"] == 1
    assert resultado["failed"] == 1

    assert resultado["records"][0]["status"] == "published"
    assert resultado["records"][1]["status"] == "failed"


def test_publicar_eventos_duplicados():
    """Verifica se os eventos duplicados mantêm o mesmo event_id."""

    evento = criar_evento("evt-duplicado")

    eventos = [
        evento,
        evento.copy(),
    ]

    sqs_client = MagicMock()

    sqs_client.send_message_batch.return_value = {
        "Successful": [
            {
                "Id": "msg-0",
                "MessageId": "aws-001",
            },
            {
                "Id": "msg-1",
                "MessageId": "aws-002",
            },
        ],
        "Failed": [],
    }

    resultado = publish_events(
        eventos=eventos,
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    entradas = (
        sqs_client.send_message_batch.call_args.kwargs["Entries"]
    )

    # Os IDs internos das entradas devem ser diferentes.
    assert entradas[0]["Id"] != entradas[1]["Id"]

    # O event_id dentro das mensagens deve continuar igual.
    assert resultado["records"][0]["event_id"] == "evt-duplicado"
    assert resultado["records"][1]["event_id"] == "evt-duplicado"

    assert resultado["published"] == 2


def test_evento_com_valor_nan():
    """Verifica se valores NaN são rejeitados na serialização."""

    evento = criar_evento("evt-invalido", valor=float("nan"))

    sqs_client = MagicMock()

    resultado = publish_events(
        eventos=[evento],
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    assert resultado["failed"] == 1
    assert resultado["published"] == 0

    # O evento não deve ser enviado ao SQS.
    sqs_client.send_message_batch.assert_not_called()


def test_falha_na_requisicao_ao_sqs():
    """Verifica o tratamento quando a requisição inteira falha."""

    eventos = [
        criar_evento("evt-001"),
        criar_evento("evt-002"),
    ]

    sqs_client = MagicMock()

    erro = ClientError(
        {
            "Error": {
                "Code": "ServiceUnavailable",
                "Message": "Serviço temporariamente indisponível",
            }
        },
        "SendMessageBatch",
    )

    sqs_client.send_message_batch.side_effect = erro

    resultado = publish_events(
        eventos=eventos,
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    assert resultado["total"] == 2
    assert resultado["published"] == 0
    assert resultado["failed"] == 2
