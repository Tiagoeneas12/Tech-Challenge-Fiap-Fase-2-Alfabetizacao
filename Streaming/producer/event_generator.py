
"""
Módulo: event_generator.py

Descrição:
    Responsável por gerar eventos simulados de atualização de indicadores
    educacionais para o pipeline de Streaming.

    O módulo permite gerar três cenários:
        1. Eventos válidos: seguem o contrato definido no event_schema.
        2. Eventos inválidos: possuem campos ausentes ou valores incorretos.
        3. Eventos duplicados: repetem um evento mantendo o mesmo event_id.

Autor: Tiago Eneas Antunes
Data de criação/atualização: 29/12/2026
Versão: 1.0
"""

import random
from copy import deepcopy
from math import isfinite
from typing import Any

from .event_schema import create_indicator_event

# ============================================================
# DADOS DE REFERÊNCIA PARA A SIMULAÇÃO
# ============================================================

# Valores utilizados como exemplos para gerar eventos.
# São dados simulados, não representam resultados oficiais.

MUNICIPIOS_EXEMPLO = ("3550308",)

ANOS_EXEMPLO = (2025,)

SERIES_EXEMPLO = ("2",)

REDES_EXEMPLO = ("3",)

INDICADORES_EXEMPLO = ("taxa_alfabetizacao",)

# Tipos de erros que poderão ser inseridos nos eventos simulados.
CENARIOS_INVALIDOS = (
    "id_municipio_ausente",
    "ano_invalido",
    "indicador_ausente",
    "valor_nao_numerico",
)


# ============================================================
# FUNÇÕES AUXILIARES
# ============================================================


def _validar_quantidade(nome_campo: str, quantidade: int) -> None:
    """
    Verifica se a quantidade solicitada é um número inteiro não negativo.

    Args:
        nome_campo: Nome utilizado na mensagem de erro.
        quantidade: Quantidade informada pelo usuário.

    Raises:
        TypeError: Quando a quantidade não é um inteiro.
        ValueError: Quando a quantidade é negativa.
    """

    if isinstance(quantidade, bool) or not isinstance(quantidade, int):
        raise TypeError(
            f"O campo '{nome_campo}' deve ser um número inteiro."
        )

    if quantidade < 0:
        raise ValueError(
            f"O campo '{nome_campo}' não pode ser negativo."
        )


def _validar_opcoes(nome_campo: str, opcoes: tuple | list) -> list:
    """
    Verifica se existem opções disponíveis para a geração dos eventos.

    Args:
        nome_campo: Nome da configuração que está sendo validada.
        opcoes: Valores disponíveis para seleção aleatória.

    Returns:
        Lista de opções que poderá ser utilizada pelo simulador.

    Raises:
        ValueError: Quando a lista de opções está vazia.
    """

    opcoes = list(opcoes)

    if not opcoes:
        raise ValueError(
            f"A configuração '{nome_campo}' precisa ter pelo menos uma opção."
        )

    return opcoes


# ============================================================
# GERAÇÃO DE EVENTOS VÁLIDOS
# ============================================================


def generate_valid_events(
    quantidade: int = 10,
    *,
    municipios: tuple | list | None = None,
    anos: tuple | list | None = None,
    series: tuple | list | None = None,
    redes: tuple | list | None = None,
    indicadores: tuple | list | None = None,
    valor_minimo: float = 0.0,
    valor_maximo: float = 100.0,
    seed: int | None = None,
) -> list[dict[str, Any]]:
    """
    Gera uma quantidade determinada de eventos válidos.

    Os eventos são construídos utilizando a função create_indicator_event,
    respeitando o contrato definido no módulo event_schema.py.

    Os valores são selecionados aleatoriamente a partir das configurações
    fornecidas.

    Args:
        quantidade: Número de eventos que deverão ser gerados.
        municipios: Códigos dos municípios disponíveis para a simulação.
        anos: Anos de referência disponíveis.
        series: Séries escolares disponíveis.
        redes: Redes de ensino disponíveis.
        indicadores: Indicadores educacionais disponíveis.
        valor_minimo: Menor valor permitido na simulação.
        valor_maximo: Maior valor permitido na simulação.
        seed: Semente opcional para reproduzir as escolhas aleatórias.

    Returns:
        Lista contendo os eventos válidos gerados.

    Example:
        >>> eventos = generate_valid_events(quantidade=10)
    """

    # Valida a quantidade solicitada.
    _validar_quantidade("quantidade", quantidade)

    # Prepara as opções que serão utilizadas na simulação.
    municipios = _validar_opcoes(
        "municipios",
        municipios if municipios is not None else MUNICIPIOS_EXEMPLO,
    )

    anos = _validar_opcoes(
        "anos",
        anos if anos is not None else ANOS_EXEMPLO,
    )

    series = _validar_opcoes(
        "series",
        series if series is not None else SERIES_EXEMPLO,
    )

    redes = _validar_opcoes(
        "redes",
        redes if redes is not None else REDES_EXEMPLO,
    )

    indicadores = _validar_opcoes(
        "indicadores",
        indicadores if indicadores is not None else INDICADORES_EXEMPLO,
    )

    # Valida o intervalo numérico utilizado para gerar os valores.
    if isinstance(valor_minimo, bool) or isinstance(valor_maximo, bool):
        raise TypeError("Os limites dos valores devem ser numéricos.")

    try:
        valor_minimo = float(valor_minimo)
        valor_maximo = float(valor_maximo)
    except (TypeError, ValueError) as erro:
        raise ValueError(
            "Os limites dos valores devem ser números válidos."
        ) from erro

    if not isfinite(valor_minimo) or not isfinite(valor_maximo):
        raise ValueError("Os limites dos valores devem ser finitos.")

    if valor_minimo > valor_maximo:
        raise ValueError(
            "O valor mínimo não pode ser maior que o valor máximo."
        )

    # Cria o gerador aleatório.
    # Quando uma seed é informada, as escolhas podem ser reproduzidas.
    gerador = random.Random(seed)

    eventos = []

    # Gera os eventos individualmente.
    for _ in range(quantidade):

        evento = create_indicator_event(
            id_municipio=gerador.choice(municipios),
            ano=gerador.choice(anos),
            serie=gerador.choice(series),
            rede=gerador.choice(redes),
            indicador=gerador.choice(indicadores),
            valor=round(
                gerador.uniform(valor_minimo, valor_maximo),
                2,
            ),
        )

        eventos.append(evento)

    return eventos


# ============================================================
# GERAÇÃO DE EVENTOS INVÁLIDOS
# ============================================================


def generate_invalid_events(
    quantidade: int = 1,
    seed: int | None = None,
) -> list[dict[str, Any]]:
    """
    Gera eventos com erros intencionais para testar o Consumer.

    Primeiro são criados eventos válidos. Depois, um dos campos do payload
    é alterado ou removido propositalmente.

    Esses eventos devem ser utilizados somente em testes e simulações.

    Args:
        quantidade: Quantidade de eventos inválidos desejada.
        seed: Semente opcional para reproduzir os cenários de erro.

    Returns:
        Lista contendo eventos com problemas intencionais.
    """

    _validar_quantidade("quantidade", quantidade)

    # Gera eventos inicialmente válidos.
    eventos = generate_valid_events(
        quantidade=quantidade,
        seed=seed,
    )

    gerador = random.Random(seed)

    for evento in eventos:

        payload = evento["payload"]

        # Escolhe aleatoriamente qual erro será inserido.
        cenario = gerador.choice(CENARIOS_INVALIDOS)

        if cenario == "id_municipio_ausente":

            # Remove o código do município.
            payload.pop("id_municipio", None)

        elif cenario == "ano_invalido":

            # Substitui o ano por um texto inválido.
            payload["ano"] = "ano_invalido"

        elif cenario == "indicador_ausente":

            # Remove o nome do indicador.
            payload.pop("indicador", None)

        elif cenario == "valor_nao_numerico":

            # Substitui o valor por um texto não numérico.
            payload["valor"] = "valor_invalido"

    return eventos


# ============================================================
# GERAÇÃO DE EVENTOS DUPLICADOS
# ============================================================


def generate_duplicate_events(
    evento: dict[str, Any],
    quantidade_duplicatas: int = 1,
) -> list[dict[str, Any]]:
    """
    Gera cópias de um evento existente, mantendo o mesmo event_id.

    A finalidade é simular a entrega repetida de uma mensagem e permitir
    testar a deduplicação implementada pelo Consumer.

    Args:
        evento: Evento original que será duplicado.
        quantidade_duplicatas: Número de cópias que deverão ser geradas.

    Returns:
        Lista de cópias do evento original, mantendo o mesmo identificador.

    Raises:
        TypeError: Quando o evento não é um dicionário.
        ValueError: Quando o evento não possui um event_id válido.
    """

    _validar_quantidade(
        "quantidade_duplicatas",
        quantidade_duplicatas,
    )

    if not isinstance(evento, dict):
        raise TypeError("O evento informado deve ser um dicionário.")

    event_id = evento.get("event_id")

    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("O evento precisa possuir um event_id válido.")

    # Cria cópias independentes, preservando o event_id original.
    # deepcopy evita que alterações em uma cópia afetem as demais.
    duplicatas = [
        deepcopy(evento)
        for _ in range(quantidade_duplicatas)
    ]

    return duplicatas


# ============================================================
# GERAÇÃO DE UM LOTE COM DIFERENTES CENÁRIOS
# ============================================================


def generate_event_batch(
    quantidade_validos: int = 10,
    quantidade_invalidos: int = 0,
    quantidade_duplicados: int = 0,
    seed: int | None = None,
) -> list[dict[str, Any]]:
    """
    Cria um lote de eventos com diferentes cenários de processamento.

    O lote pode conter:
        - Eventos válidos;
        - Eventos inválidos;
        - Eventos duplicados.

    As duplicatas são cópias de eventos válidos já presentes no lote,
    mantendo seus identificadores originais.

    Args:
        quantidade_validos: Número de eventos válidos.
        quantidade_invalidos: Número de eventos inválidos.
        quantidade_duplicados: Número de cópias duplicadas.
        seed: Semente opcional para reproduzir a geração.

    Returns:
        Lista completa com todos os eventos gerados.

    Example:
        >>> lote = generate_event_batch(
        ...     quantidade_validos=10,
        ...     quantidade_invalidos=2,
        ...     quantidade_duplicados=3,
        ... )
    """

    # Valida as quantidades solicitadas.
    _validar_quantidade("quantidade_validos", quantidade_validos)
    _validar_quantidade("quantidade_invalidos", quantidade_invalidos)
    _validar_quantidade("quantidade_duplicados", quantidade_duplicados)

    # Para duplicar um evento, é necessário existir pelo menos um original.
    if quantidade_duplicados > 0 and quantidade_validos == 0:
        raise ValueError(
            "É necessário gerar pelo menos um evento válido "
            "para criar duplicatas."
        )

    # Gera os eventos válidos.
    eventos_validos = generate_valid_events(
        quantidade=quantidade_validos,
        seed=seed,
    )

    # Gera os eventos inválidos.
    eventos_invalidos = generate_invalid_events(
        quantidade=quantidade_invalidos,
        seed=None if seed is None else seed + 1,
    )

    # Inicia o lote com os eventos originais e inválidos.
    lote = eventos_validos + eventos_invalidos

    # Adiciona cópias de eventos válidos ao lote.
    for indice in range(quantidade_duplicados):

        # Alterna entre os eventos válidos já gerados.
        evento_original = eventos_validos[
            indice % len(eventos_validos)
        ]

        duplicata = generate_duplicate_events(
            evento=evento_original,
            quantidade_duplicatas=1,
        )

        lote.extend(duplicata)

    return lote
