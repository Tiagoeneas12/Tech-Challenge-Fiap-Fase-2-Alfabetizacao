"""Clientes AWS baseados na cadeia padrão de credenciais do boto3."""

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


def aws_client(service_name: str):
    """Retorna cliente boto3 para o serviço solicitado."""
    return aws_session().client(service_name)


def aws_resource(service_name: str):
    """Retorna resource boto3 (por exemplo, tabela DynamoDB)."""
    return aws_session().resource(service_name)
