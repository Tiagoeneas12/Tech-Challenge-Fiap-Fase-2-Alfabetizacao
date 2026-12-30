
"""
Módulo: sqs_client.py

Descrição:
    Responsável por disponibilizar o cliente AWS do Amazon SQS.

    Utiliza a fábrica centralizada de clientes AWS do projeto,
    respeitando as configurações de região e autenticação.

Autor: Tiago Eneas Antunes
Data de criação/atualização: 29/12/2026
Versão: 1.0
"""

from typing import Any

from main.aws.clients import aws_client


def get_sqs_client() -> Any:
    """
    Cria e retorna um cliente boto3 para o Amazon SQS.

    A conexão utiliza a configuração centralizada do projeto,
    evitando duplicação da lógica de autenticação AWS.

    Returns:
        Cliente boto3 configurado para operações no Amazon SQS.

    Example:
        >>> client = get_sqs_client()
        >>> print(client)
    """

    return aws_client("sqs")
