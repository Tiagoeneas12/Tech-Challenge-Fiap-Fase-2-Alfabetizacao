"""Execução de uma instrução SQL no Amazon Athena."""

import time

from main.aws.clients import aws_client
from main.config.settings import Settings


def execute_athena_query(sql: str, settings: Settings) -> dict:
    """
    Inicia a consulta e aguarda conclusão.
    Um arquivo SQL por execução deve conter apenas uma instrução.
    """
    settings.validate_athena()
    if not sql.strip():
        raise ValueError("O arquivo SQL está vazio.")
    if "TODO" in sql.upper():
        raise ValueError("O SQL ainda contém TODO e não pode ser executado.")

    client = aws_client("athena")
    response = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": settings.athena_database},
        ResultConfiguration={"OutputLocation": settings.athena_results_s3_uri},
        WorkGroup=settings.athena_workgroup,
    )
    query_execution_id = response["QueryExecutionId"]

    while True:
        status_response = client.get_query_execution(
            QueryExecutionId=query_execution_id
        )
        execution = status_response["QueryExecution"]
        state = execution["Status"]["State"]

        if state == "SUCCEEDED":
            stats = execution.get("Statistics", {})
            return {
                "query_execution_id": query_execution_id,
                "state": state,
                "data_scanned_bytes": stats.get("DataScannedInBytes", 0),
                "engine_execution_ms": stats.get("EngineExecutionTimeInMillis", 0),
            }
        if state in {"FAILED", "CANCELLED"}:
            reason = execution["Status"].get("StateChangeReason", "Motivo não informado")
            raise RuntimeError(
                f"A consulta Athena {query_execution_id} terminou como {state}: {reason}"
            )
        time.sleep(2)
