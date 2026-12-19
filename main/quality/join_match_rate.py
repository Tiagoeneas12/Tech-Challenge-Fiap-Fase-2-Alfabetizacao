"""Funções puras para medir a taxa de correspondência de joins."""


def calculate_match_rate(total_rows: int, matched_rows: int) -> float:
    if total_rows < 0 or matched_rows < 0 or matched_rows > total_rows:
        raise ValueError("Contagens inválidas para cálculo do match rate.")
    if total_rows == 0:
        return 1.0
    return matched_rows / total_rows


def assert_minimum_match_rate(
    total_rows: int,
    matched_rows: int,
    minimum_rate: float,
    join_name: str,
) -> float:
    if not 0 <= minimum_rate <= 1:
        raise ValueError("minimum_rate deve estar entre 0 e 1.")
    rate = calculate_match_rate(total_rows, matched_rows)
    if rate < minimum_rate:
        raise RuntimeError(
            f"Join bloqueado: {join_name} teve match rate {rate:.2%}; "
            f"mínimo exigido: {minimum_rate:.2%}."
        )
    return rate
