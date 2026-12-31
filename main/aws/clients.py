"""
Módulo: clients.py

Descrição:
    Fornece sessões, clientes e resources boto3 com cache em memória baseados
    na cadeia padrão de credenciais da AWS (perfil local via `aws login` ou
    execution role na AWS Lambda, sem credenciais fixas em código).

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

from functools import lru_cache

import boto3

from main.config.settings import Settings


def aws_session() -> boto3.Session:
    """
    Cria sessão AWS usando perfil local, SSO ou role da AWS.
    Em Lambda, não configure AWS_PROFILE: será usada a execution role.
    """
    settings = Settings.from_env()
    kwargs = {"region_name": settings.aws_region}
    if settings.aws_profile:
        kwargs["profile_name"] = settings.aws_profile
    return boto3.Session(**kwargs)


@lru_cache(maxsize=16)
def _cached_client(service_name, region, profile, resource):
    session = boto3.Session(region_name=region, profile_name=profile)
    return session.resource(service_name) if resource else session.client(service_name)


def aws_client(service_name: str):
    """Retorna cliente boto3 para o serviço solicitado."""
    settings = Settings.from_env()
    return _cached_client(service_name, settings.aws_region, settings.aws_profile, False)


def aws_resource(service_name: str):
    """Retorna resource boto3 (por exemplo, tabela DynamoDB)."""
    settings = Settings.from_env()
    return _cached_client(service_name, settings.aws_region, settings.aws_profile, True)
