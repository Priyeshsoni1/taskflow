import pytest

from taskflow.core.backoff import backoff_seconds


@pytest.mark.parametrize(
    ("attempts", "expected_raw"),
    [(1, 2), (2, 4), (3, 8), (4, 16), (5, 32)],
)
def test_exponential_growth_without_jitter(attempts: int, expected_raw: float) -> None:
    # rand() = 0.5 -> jitter factor exactly 1.0
    assert backoff_seconds(attempts, 2, 300, rand=lambda: 0.5) == expected_raw


def test_cap_applies_before_jitter() -> None:
    assert backoff_seconds(20, 2, 300, rand=lambda: 0.5) == 300
    assert backoff_seconds(20, 2, 300, rand=lambda: 0.0) == 150  # 0.5x
    assert backoff_seconds(20, 2, 300, rand=lambda: 0.999999) == pytest.approx(450, rel=1e-5)


def test_jitter_bounds() -> None:
    for _ in range(1000):
        value = backoff_seconds(3, 2, 300)
        assert 4.0 <= value <= 12.0  # 8 * [0.5, 1.5]


def test_attempt_zero_and_huge_attempts_are_safe() -> None:
    assert backoff_seconds(0, 2, 300, rand=lambda: 0.5) == 2
    assert backoff_seconds(10_000, 2, 300, rand=lambda: 0.5) == 300
