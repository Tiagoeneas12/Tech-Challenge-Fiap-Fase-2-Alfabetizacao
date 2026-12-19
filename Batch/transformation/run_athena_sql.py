"""Executa um arquivo SQL no Athena. Execute o comando a partir da raiz do projeto."""

import argparse
from pathlib import Path

from main.aws.athena import execute_athena_query
from main.config.settings import Settings


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Executa uma instrução SQL no Amazon Athena."
    )
    parser.add_argument("--file", required=True, help="Caminho do arquivo .sql")
    args = parser.parse_args()

    sql_path = Path(args.file).expanduser().resolve()
    if not sql_path.is_file() or sql_path.suffix.lower() != ".sql":
        raise SystemExit(f"Arquivo SQL não encontrado ou inválido: {sql_path}")

    sql = sql_path.read_text(encoding="utf-8")
    result = execute_athena_query(sql, Settings.from_env())
    print(result)


if __name__ == "__main__":
    main()
