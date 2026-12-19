"""Verifica identidade AWS e acesso ao bucket configurado."""

import sys

from main.aws.clients import aws_client
from main.config.settings import Settings


def main() -> int:
    settings = Settings.from_env()
    if not settings.s3_bucket:
        print("Configure AWS_S3_BUCKET no arquivo .env.")
        return 2

    identity = aws_client("sts").get_caller_identity()
    print("AWS identity:", identity.get("Arn", "ARN não retornado"))
    aws_client("s3").head_bucket(Bucket=settings.s3_bucket)
    print(f"Acesso ao bucket S3 confirmado: {settings.s3_bucket}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
