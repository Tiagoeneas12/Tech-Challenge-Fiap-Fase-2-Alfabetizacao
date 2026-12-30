
"""
Testes de integração local do Producer com Amazon SQS.

Autor: Tiago Eneas Antunes
Data: 29/12/2026

Descrição:
    Verifica a integração entre o simulador de eventos e o módulo
    de publicação SQS, utilizando um cliente AWS simulado (Mock).

    Não exige conexão real com a AWS.
"""

import json
from unittest.mock import MagicMock

from Streaming.producer.event_generator import generate_event_batch
from Streaming.producer.publish_events import publish_events


def test_integracao_completa_producer_sqs():
    """
    Verifica a geração e publicação de eventos simulados.

    Cenários:
        - 5 eventos válidos.
        - 2 eventos inválidos.
        - 2 eventos duplicados.

    Total esperado: 9 mensagens.
    """

    # --------------------------------------------------------
    # 1. GERAÇÃO DOS EVENTOS
    # --------------------------------------------------------

    eventos = generate_event_batch(
        quantidade_validos=5,
        quantidade_invalidos=2,
        quantidade_duplicados=2,
        seed=42,
    )

    assert len(eventos) == 9

    # --------------------------------------------------------
    # 2. CRIAÇÃO DO CLIENTE SQS SIMULADO
    # --------------------------------------------------------

    sqs_client = MagicMock()

    # Simula uma resposta bem-sucedida para cada mensagem recebida.
    def resposta_sqs(**kwargs):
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

    sqs_client.send_message_batch.side_effect = resposta_sqs

    # --------------------------------------------------------
    # 3. PUBLICAÇÃO DOS EVENTOS
    # --------------------------------------------------------

    resultado = publish_events(
        eventos=eventos,
        queue_url="https://sqs.exemplo.com/fila",
        sqs_client=sqs_client,
    )

    # --------------------------------------------------------
    # 4. VALIDAÇÃO DO RESULTADO DA PUBLICAÇÃO
    # --------------------------------------------------------

    assert resultado["total"] == 9
    assert resultado["published"] == 9
    assert resultado["failed"] == 0

    sqs_client.send_message_batch.assert_called_once()

    # --------------------------------------------------------
    # 5. VERIFICAÇÃO DAS MENSAGENS ENVIADAS
    # --------------------------------------------------------

    entradas = (
        sqs_client.send_message_batch.call_args.kwargs["Entries"]
    )

    assert len(entradas) == 9

    mensagens = [
        json.loads(entrada["MessageBody"])
        for entrada in entradas
    ]

    # Confirma que todos os eventos possuem o contrato esperado.
    for mensagem in mensagens:

        assert "event_id" in mensagem
        assert mensagem["event_type"] == "INDICADOR_ATUALIZADO"
        assert mensagem["schema_version"] == "1.0"
        assert mensagem["origem"] == "simulado"
        assert "payload" in mensagem

    # --------------------------------------------------------
    # 6. VERIFICAÇÃO DOS EVENTOS DUPLICADOS
    # --------------------------------------------------------

    ids_eventos = [
        mensagem["event_id"]
        for mensagem in mensagens
    ]

    # Existem 9 mensagens, mas apenas 7 identificadores únicos.
    assert len(ids_eventos) == 9
    assert len(set(ids_eventos)) == 7

    # As duas mensagens duplicadas preservam os IDs originais.
    assert mensagens[7]["event_id"] == mensagens[0]["event_id"]
    assert mensagens[8]["event_id"] == mensagens[1]["event_id"]

    # --------------------------------------------------------
    # 7. VERIFICAÇÃO DOS EVENTOS INVÁLIDOS
    # --------------------------------------------------------

    campos_obrigatorios = {
        "id_municipio",
        "ano",
        "serie",
        "rede",
        "indicador",
        "valor",
    }

    eventos_invalidos = mensagens[5:7]

    for evento in eventos_invalidos:

        payload = evento["payload"]

        # O evento deve possuir algum problema intencional.
        possui_erro = (
            not campos_obrigatorios.issubset(payload)
            or not isinstance(payload.get("ano"), int)
            or not isinstance(payload.get("valor"), int | float)
        )

        assert possui_erro

    print("Integração Producer + SQS simulada concluída!")
