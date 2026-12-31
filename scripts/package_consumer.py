"""
Módulo: package_consumer.py

Descrição:
    Empacota o código do Consumer Streaming (módulos main/ e Streaming/consumer/)
    e a dependência python-dotenv em dist/consumer.zip para implantação na
    AWS Lambda (Python 3.12), mantendo .env e credenciais fora do pacote.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import dotenv


def main():
    root = Path(__file__).resolve().parents[1]
    output = root / "dist" / "consumer.zip"
    output.parent.mkdir(exist_ok=True)
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as package:
        for folder in (
            "main",
            "main/aws",
            "main/config",
            "main/monitoring",
            "Streaming",
            "Streaming/consumer",
        ):
            for path in (root / folder).glob("*.py"):
                package.write(path, path.relative_to(root).as_posix())
        for path in Path(dotenv.__file__).parent.glob("*.py"):
            package.write(path, f"dotenv/{path.name}")
    print(output)


if __name__ == "__main__":
    main()
