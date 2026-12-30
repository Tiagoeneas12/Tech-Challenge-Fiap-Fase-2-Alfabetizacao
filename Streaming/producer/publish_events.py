
"""
Módulo: publish_events.py

Descrição:
    Responsável por publicar eventos simulados no Amazon SQS.

    O módulo recebe os eventos gerados pelo event_generator.py,
    converte cada evento para JSON e envia as mensagens para
    a fila SQS configurada.

    Permite:
        - Publicar um único evento.
        - Publicar vários eventos em lotes.
        - Registrar sucessos e falhas de publicação.
        - Enviar eventos inválidos e duplicados intencionalmente
          para testar o Consumer.

Autor: Tiago Eneas Antunes
Data de criação/atualização: 29/12/2026
Versão: 1.0
Serviço: Amazon SQS Standard
"""

import json
from collections.abc import Iterable
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

# ============================================================
# CONSTANTES DE CONFIGURAÇÃO
# ============================================================

# Quantidade máxima de mensagens permitidas em uma requisição em lote.
MAX_MENSAGENS_LOTE = 10

# Tamanho máximo individual de uma mensagem: 1 MiB.
MAX_TAMANHO_MENSAGEM = 1_048_576

# Tamanho máximo total das mensagens em uma requisição em lote: 1 MiB.
MAX_TAMANHO_LOTE = 1_048_576


# ============================================================
# FUNÇÕES AUXILIARES
# ============================================================


def _serializar_evento(evento: dict[str, Any]) -> tuple[str, int]:
    """
    Converte um evento Python para JSON.

    O Amazon SQS recebe o conteúdo da mensagem como texto.
    Por isso, o dicionário precisa ser convertido para uma string JSON.

    Args:
        evento: Dicionário contendo o evento que será publicado.

    Returns:
        Uma tupla contendo:
            - Conteúdo JSON da mensagem.
            - Tamanho do conteúdo em bytes UTF-8.

    Raises:
        TypeError: Quando o evento não é um dicionário ou possui
                   algum objeto não serializável.
        ValueError: Quando o conteúdo JSON possui valores inválidos
                    ou ultrapassa o limite do SQS.
    """

    if not isinstance(evento, dict):
        raise TypeError("O evento precisa ser um dicionário.")

    # Converte o evento para uma string JSON.
    conteudo_json = json.dumps(
        evento,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )

    # Calcula o tamanho real da mensagem em bytes.
    tamanho_bytes = len(conteudo_json.encode("utf-8"))

    # Verifica se a mensagem respeita o limite individual do SQS.
    if tamanho_bytes > MAX_TAMANHO_MENSAGEM:
        raise ValueError(
            "A mensagem ultrapassou o limite de 1 MiB do Amazon SQS."
        )

    return conteudo_json, tamanho_bytes


def _obter_event_id(evento: Any) -> str | None:
    """
    Recupera o identificador do evento para controle e rastreabilidade.

    A função não valida o conteúdo do payload, pois o Producer também
    precisa publicar eventos inválidos intencionalmente para testar
    o Consumer.

    Args:
        evento: Objeto que representa o evento.

    Returns:
        O event_id, caso esteja presente e seja uma string.
        Caso contrário, retorna None.
    """

    if not isinstance(evento, dict):
        return None

    event_id = evento.get("event_id")

    if isinstance(event_id, str):
        return event_id

    return None


# ============================================================
# PUBLICAÇÃO DE UM EVENTO
# ============================================================


def publish_event(
    evento: dict[str, Any],
    queue_url: str,
    sqs_client: Any,
) -> dict[str, Any]:
    """
    Publica um único evento na fila do Amazon SQS.

    O evento é convertido para JSON e enviado por meio da operação
    send_message do cliente SQS.

    Args:
        evento: Dicionário contendo o evento.
        queue_url: URL da fila SQS de destino.
        sqs_client: Cliente boto3 previamente configurado para SQS.

    Returns:
        Dicionário com o resultado da publicação.

        Em caso de sucesso:
            event_id: Identificador do evento.
            status: published.
            message_id: Identificador atribuído pelo SQS.

        Em caso de falha:
            event_id: Identificador do evento, quando disponível.
            status: failed.
            error: Descrição do erro.

    Raises:
        TypeError: Quando o evento não é um dicionário.
        ValueError: Quando a URL da fila está vazia ou a mensagem
                    não pode ser serializada.
    """

    # Verifica se o evento possui a estrutura básica esperada.
    if not isinstance(evento, dict):
        raise TypeError("O evento precisa ser um dicionário.")

    if not isinstance(queue_url, str) or not queue_url.strip():
        raise ValueError("A URL da fila SQS não pode estar vazia.")

    event_id = _obter_event_id(evento)

    # Converte o evento para JSON.
    conteudo_json, _ = _serializar_evento(evento)

    # Envia a mensagem para a fila.
    try:
        resposta = sqs_client.send_message(
            QueueUrl=queue_url,
            MessageBody=conteudo_json,
        )

        return {
            "event_id": event_id,
            "status": "published",
            "message_id": resposta.get("MessageId"),
        }

    except (BotoCoreError, ClientError) as erro:
        return {
            "event_id": event_id,
            "status": "failed",
            "error": str(erro),
        }


# ============================================================
# PUBLICAÇÃO DE UM LOTE DE EVENTOS
# ============================================================


def _enviar_lote(
    queue_url: str,
    sqs_client: Any,
    entradas: list[dict[str, str]],
    metadados: dict[str, dict[str, Any]],
) -> dict[int, dict[str, Any]]:
    """
    Envia um lote de mensagens para o Amazon SQS.

    Cada entrada recebe um identificador próprio dentro da requisição.
    Esse identificador é diferente do event_id do evento.

    Essa separação é importante porque dois eventos podem possuir
    o mesmo event_id quando estamos testando duplicidade.

    Args:
        queue_url: URL da fila SQS.
        sqs_client: Cliente boto3 configurado para SQS.
        entradas: Mensagens preparadas para envio.
        metadados: Informações para relacionar cada resposta ao evento.

    Returns:
        Dicionário relacionando a posição original do evento
        ao resultado individual da publicação.
    """

    resultados = {}

    # Realiza a publicação das mensagens.
    try:
        resposta = sqs_client.send_message_batch(
            QueueUrl=queue_url,
            Entries=entradas,
        )

    except (BotoCoreError, ClientError) as erro:

        # Se a requisição falhar, registra a falha de todas as mensagens.
        for entrada in entradas:
            informacao = metadados[entrada["Id"]]

            indice = informacao["indice"]

            resultados[indice] = {
                "event_id": informacao["event_id"],
                "status": "failed",
                "error": str(erro),
            }

        return resultados

    # Guarda os identificadores das mensagens que receberam resposta.
    ids_processados = set()

    # --------------------------------------------------------
    # PROCESSAMENTO DAS PUBLICAÇÕES BEM-SUCEDIDAS
    # --------------------------------------------------------

    for mensagem in resposta.get("Successful", []):

        id_entrada = mensagem["Id"]

        informacao = metadados[id_entrada]
        indice = informacao["indice"]

        resultados[indice] = {
            "event_id": informacao["event_id"],
            "status": "published",
            "message_id": mensagem.get("MessageId"),
        }

        ids_processados.add(id_entrada)

    # --------------------------------------------------------
    # PROCESSAMENTO DAS PUBLICAÇÕES QUE FALHARAM
    # --------------------------------------------------------

    for falha in resposta.get("Failed", []):

        id_entrada = falha["Id"]

        informacao = metadados[id_entrada]
        indice = informacao["indice"]

        resultados[indice] = {
            "event_id": informacao["event_id"],
            "status": "failed",
            "error": falha.get("Message", "Falha na publicação."),
            "error_code": falha.get("Code"),
            "sender_fault": falha.get("SenderFault"),
        }

        ids_processados.add(id_entrada)

    # Verifica se alguma entrada não recebeu resultado na resposta.
    for entrada in entradas:

        if entrada["Id"] not in ids_processados:

            informacao = metadados[entrada["Id"]]
            indice = informacao["indice"]

            resultados[indice] = {
                "event_id": informacao["event_id"],
                "status": "failed",
                "error": "O SQS não retornou o resultado desta mensagem.",
            }

    return resultados


# ============================================================
# PUBLICAÇÃO DE MÚLTIPLOS EVENTOS
# ============================================================


def publish_events(
    eventos: Iterable[dict[str, Any]],
    queue_url: str,
    sqs_client: Any,
) -> dict[str, Any]:
    """
    Publica vários eventos no Amazon SQS utilizando lotes.

    As mensagens são agrupadas em requisições de até 10 registros,
    respeitando também o limite total de 1 MiB por lote.

    O Producer não realiza a validação dos campos de negócio do payload.
    Essa responsabilidade pertence ao Consumer.

    Portanto, eventos inválidos e duplicados podem ser publicados
    intencionalmente para testar o processamento do consumidor.

    Args:
        eventos: Coleção de eventos gerados pelo simulador.
        queue_url: URL da fila SQS de destino.
        sqs_client: Cliente boto3 previamente configurado para SQS.

    Returns:
        Dicionário contendo:
            total: Quantidade de eventos recebidos.
            published: Quantidade de publicações bem-sucedidas.
            failed: Quantidade de publicações com falha.
            records: Resultado individual de cada publicação.

    Raises:
        ValueError: Quando a URL da fila não é informada corretamente.
    """

    if not isinstance(queue_url, str) or not queue_url.strip():
        raise ValueError("A URL da fila SQS não pode estar vazia.")

    # Armazena os resultados de cada evento.
    resultados = {}

    # Armazena as mensagens que serão enviadas no lote atual.
    entradas = []

    # Relaciona o ID interno de cada mensagem ao evento original.
    metadados = {}

    # Controla o tamanho total do lote atual.
    tamanho_lote = 0

    # Controla a posição de cada evento na coleção original.
    total_eventos = 0

    def enviar_lote_atual() -> None:
        """
        Envia o lote acumulado e atualiza os resultados da execução.
        """

        nonlocal entradas, metadados, tamanho_lote

        if not entradas:
            return

        resultados.update(
            _enviar_lote(
                queue_url=queue_url,
                sqs_client=sqs_client,
                entradas=entradas,
                metadados=metadados,
            )
        )

        # Limpa as estruturas para preparar o próximo lote.
        entradas = []
        metadados = {}
        tamanho_lote = 0

    # Percorre os eventos gerados pelo simulador.
    for indice, evento in enumerate(eventos):

        total_eventos += 1

        event_id = _obter_event_id(evento)

        # Tenta serializar o evento.
        try:
            conteudo_json, tamanho_bytes = _serializar_evento(evento)

        except (TypeError, ValueError) as erro:

            # Registra a falha de estrutura sem interromper o lote.
            resultados[indice] = {
                "event_id": event_id,
                "status": "failed",
                "error": str(erro),
            }

            continue

        # Verifica se o próximo evento ultrapassaria o limite do lote.
        if entradas and (
            len(entradas) >= MAX_MENSAGENS_LOTE
            or tamanho_lote + tamanho_bytes > MAX_TAMANHO_LOTE
        ):
            enviar_lote_atual()

        # Cria um identificador exclusivo para a entrada do lote.
        # Ele não substitui o event_id presente no corpo da mensagem.
        id_entrada = f"msg-{indice}"

        entrada = {
            "Id": id_entrada,
            "MessageBody": conteudo_json,
        }

        entradas.append(entrada)

        metadados[id_entrada] = {
            "indice": indice,
            "event_id": event_id,
        }

        tamanho_lote += tamanho_bytes

        # Envia o lote quando atingir o limite de mensagens ou bytes.
        if (
            len(entradas) >= MAX_MENSAGENS_LOTE
            or tamanho_lote >= MAX_TAMANHO_LOTE
        ):
            enviar_lote_atual()

    # Envia as mensagens restantes.
    enviar_lote_atual()

    # Organiza os resultados na mesma ordem dos eventos recebidos.
    registros = [
        resultados[indice]
        for indice in range(total_eventos)
    ]

    # Calcula o resumo final da publicação.
    total_sucessos = sum(
        registro["status"] == "published"
        for registro in registros
    )

    total_falhas = sum(
        registro["status"] == "failed"
        for registro in registros
    )

    return {
        "total": total_eventos,
        "published": total_sucessos,
        "failed": total_falhas,
        "records": registros,
    }
