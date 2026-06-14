import pytest

from src.metrics import average, median, minute_metrics


def test_average_rounds_to_two_digits():
    assert average([10.0, 11.0, 12.5]) == 11.17


def test_median_supports_even_and_odd_lengths():
    assert median([10, 30, 20]) == 20
    assert median([10, 40, 20, 30]) == 25


def test_minute_metrics_validates_matching_lengths():
    assert minute_metrics([20, 22], [60, 80]) == (21, 70)
    with pytest.raises(ValueError):
        minute_metrics([20], [60, 70])

