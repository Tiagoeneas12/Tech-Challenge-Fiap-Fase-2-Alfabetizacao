"""Medições básicas de armazenamento S3 e consultas Athena."""

from main.aws.clients import aws_client


def s3_prefix_size(bucket: str, prefix: str) -> tuple[int, int]:
    """Retorna (bytes, objetos) encontrados em um prefixo S3."""
    paginator = aws_client("s3").get_paginator("list_objects_v2")
    total_bytes, total_objects = 0, 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            total_bytes += int(obj["Size"])
            total_objects += 1
    return total_bytes, total_objects


def athena_query_stats(query_execution_id: str) -> dict:
    """Retorna bytes escaneados e tempo real da consulta Athena."""
    response = aws_client("athena").get_query_execution(
        QueryExecutionId=query_execution_id
    )
    stats = response["QueryExecution"].get("Statistics", {})
    return {
        "data_scanned_bytes": int(stats.get("DataScannedInBytes", 0)),
        "engine_execution_ms": int(stats.get("EngineExecutionTimeInMillis", 0)),
        "query_execution_id": query_execution_id,
    }
