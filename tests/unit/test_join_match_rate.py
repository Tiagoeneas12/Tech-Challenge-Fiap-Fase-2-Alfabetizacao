import pytest

from main.quality.join_match_rate import (
    assert_minimum_match_rate,
    calculate_match_rate,
)


def test_calculate_match_rate():
    assert calculate_match_rate(100, 95) == 0.95


def test_zero_rows_returns_one():
    assert calculate_match_rate(0, 0) == 1.0


def test_blocking_match_rate_failure():
    with pytest.raises(RuntimeError):
        assert_minimum_match_rate(100, 80, 0.90, "municipio_meta")
