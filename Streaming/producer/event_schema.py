
"""
Módulo: event_schema.py

Descrição:
    Define o contrato dos eventos simulados de atualização de indicadores
    educacionais utilizados no pipeline de Streaming.

    O evento é dividido em duas partes:
        1. Envelope: informações fixas de identificação e rastreabilidade.
        2. Payload: informações específicas da atualização do indicador.

Autor: Tiago Eneas Antunes
Data de atualização: 29/12/2026
Versão do contrato: 1.0
"""

from datetime import UTC, datetime
from math import isfinite
from typing import Any
from uuid import uuid4

# ============================================================
# CONSTANTES DO CONTRATO
# ============================================================

# Identifica o tipo de evento que está sendo produzido.
EVENT_TYPE = "INDICADOR_ATUALIZADO"

# Define a versão atual da estrutura do evento.
SCHEMA_VERSION = "1.0"

# Identifica que o evento foi gerado pelo simulador.
EVENT_ORIGIN = "simulado"


# ============================================================
# FUNÇÕES AUXILIARES DE VALIDAÇÃO
# ============================================================


def _validar_codigo(nome_campo: str, valor: str | int) -> str:
    """
    Valida e normaliza códigos utilizados na identificação dos dados.

    Os códigos são convertidos para string para preservar identificadores
    que possam conter zeros à esquerda.

    Args:
        nome_campo: Nome do campo que está sendo validado.
        valor: Código recebido.

    Returns:
        Código normalizado como string.

    Raises:
        TypeError: Quando o código não é string ou inteiro.
        ValueError: Quando o código está vazio.
    """

    if isinstance(valor, bool) or not isinstance(valor, str | int):
        raise TypeError(
            f"O campo '{nome_campo}' deve ser uma string ou um inteiro."
        )

    codigo = str(valor).strip()

    if not codigo:
        raise ValueError(
            f"O campo '{nome_campo}' não pode estar vazio."
        )

    return codigo


def _validar_ano(ano: int | str) -> int:
    """
    Valida o ano de referência do indicador.

    Aceita anos informados como inteiro ou como string numérica,
    convertendo o resultado para inteiro.

    Args:
        ano: Ano de referência do indicador.

    Returns:
        Ano normalizado como inteiro.

    Raises:
        TypeError: Quando o ano possui um tipo inválido.
        ValueError: Quando o ano não é válido ou é menor ou igual a zero.
    """

    if isinstance(ano, bool):
        raise TypeError("O campo 'ano' deve ser um número inteiro.")

    try:
        ano_normalizado = int(ano)
    except (TypeError, ValueError) as erro:
        raise ValueError(
            "O campo 'ano' deve conter um ano numérico válido."
        ) from erro

    # Evita truncar valores fracionários, como 2025.5 para 2025.
    if isinstance(ano, float) and not ano.is_integer():
        raise ValueError("O campo 'ano' não pode conter casas decimais.")

    if ano_normalizado <= 0:
        raise ValueError("O campo 'ano' deve ser maior que zero.")

    return ano_normalizado


def _validar_valor(valor: int | float) -> float:
    """
    Valida e normaliza o valor do indicador.

    Verifica se o valor pode ser convertido para número decimal
    e se não contém valores infinitos ou inválidos (NaN).

    Args:
        valor: Valor numérico do indicador.

    Returns:
        Valor normalizado como float.

    Raises:
        TypeError: Quando o valor informado é booleano.
        ValueError: Quando o valor não é numérico ou não é finito.
    """

    if isinstance(valor, bool):
        raise TypeError("O campo 'valor' deve ser numérico.")

    try:
        valor_normalizado = float(valor)
    except (TypeError, ValueError) as erro:
        raise ValueError(
            "O campo 'valor' deve conter um número válido."
        ) from erro

    if not isfinite(valor_normalizado):
        raise ValueError(
            "O campo 'valor' não pode ser infinito ou NaN."
        )

    return valor_normalizado


# ============================================================
# CRIAÇÃO DO EVENTO
# ============================================================


def create_indicator_event(
    id_municipio: str | int,
    ano: int | str,
    serie: str | int,
    rede: str | int,
    indicador: str,
    valor: int | float,
) -> dict[str, Any]:
    """
    Cria um evento simulado de atualização de indicador educacional.

    O evento segue o contrato definido com a equipe de Streaming,
    utilizando um envelope padronizado e um payload extensível.

    Args:
        id_municipio: Código IBGE do município.
        ano: Ano de referência do indicador.
        serie: Código da série escolar.
        rede: Código da rede de ensino.
        indicador: Nome do indicador educacional atualizado.
        valor: Valor numérico do indicador.

    Returns:
        Dicionário contendo o evento completo, pronto para serialização
        e publicação pelo Producer.

    Raises:
        TypeError: Quando algum campo apresenta tipo incompatível.
        ValueError: Quando algum campo apresenta valor inválido.

    Example:
        >>> evento = create_indicator_event(
        ...     id_municipio="3550308",
        ...     ano=2025,
        ...     serie="2",
        ...     rede="3",
        ...     indicador="taxa_alfabetizacao",
        ...     valor=72.5,
        ... )
    """

    # Valida e normaliza os campos recebidos.
    id_municipio = _validar_codigo("id_municipio", id_municipio)
    serie = _validar_codigo("serie", serie)
    rede = _validar_codigo("rede", rede)

    ano = _validar_ano(ano)
    valor = _validar_valor(valor)

    # O nome do indicador deve ser informado como texto.
    if not isinstance(indicador, str):
        raise TypeError("O campo 'indicador' deve ser uma string.")

    indicador = indicador.strip()

    if not indicador:
        raise ValueError("O campo 'indicador' não pode estar vazio.")

    # Gera a data e hora atual em UTC, utilizando o padrão ISO 8601.
    produzido_em = datetime.now(UTC).isoformat().replace("+00:00", "Z")

    # Monta o evento seguindo o contrato compartilhado com o Consumer.
    evento = {
        # --------------------------------------------------------
        # ENVELOPE: identificação e rastreabilidade do evento
        # --------------------------------------------------------
        "event_id": str(uuid4()),
        "event_type": EVENT_TYPE,
        "schema_version": SCHEMA_VERSION,
        "produced_at": produzido_em,
        "origem": EVENT_ORIGIN,

        # --------------------------------------------------------
        # PAYLOAD: informações específicas do indicador
        # --------------------------------------------------------
        "payload": {
            "id_municipio": id_municipio,
            "ano": ano,
            "serie": serie,
            "rede": rede,
            "indicador": indicador,
            "valor": valor,
        },
    }

    return evento
