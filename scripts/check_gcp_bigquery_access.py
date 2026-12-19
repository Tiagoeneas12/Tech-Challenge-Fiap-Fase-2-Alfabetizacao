"""Verifica acesso de leitura ao BigQuery; não cria recursos no GCP."""

from main.config.settings import Settings
from main.gcp.bigquery_source import create_bigquery_client


def main() -> None:
    settings = Settings.from_env()
    client = create_bigquery_client(settings)
    rows = list(client.query("SELECT 1 AS connection_test").result())
    print("BigQuery acessível:", rows[0]["connection_test"])


if __name__ == "__main__":
    main()
