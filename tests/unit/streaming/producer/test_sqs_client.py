from unittest.mock import patch

from Streaming.messaging.sqs_client import get_sqs_client


def test_get_sqs_client():
    """Verifica se o cliente solicitado é o Amazon SQS."""

    with patch(
        "Streaming.messaging.sqs_client.aws_client"
    ) as mock_aws_client:

        cliente = get_sqs_client()

        mock_aws_client.assert_called_once_with("sqs")
        assert cliente is mock_aws_client.return_value