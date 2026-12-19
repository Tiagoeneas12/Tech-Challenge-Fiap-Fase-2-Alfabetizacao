"""Publicação opcional de métricas customizadas no Amazon CloudWatch."""

from main.aws.clients import aws_client


def publish_metric(name: str, value: float, unit: str = "Count") -> None:
    aws_client("cloudwatch").put_metric_data(
        Namespace="TechChallenge/Alfabetizacao",
        MetricData=[{"MetricName": name, "Value": value, "Unit": unit}],
    )
