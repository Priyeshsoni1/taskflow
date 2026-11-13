"""Exponential backoff with jitter."""

from __future__ import annotations

import random
from collections.abc import Callable


def backoff_seconds(
    attempts: int,
    base: float,
    maximum: float,
    rand: Callable[[], float] = random.random,
) -> float:
    """Delay before the next attempt.

    ``min(maximum, base * 2^(attempts-1)) * U(0.5, 1.5)``

    ``attempts`` is the number of attempts already made (>= 1). The exponential
    part is capped *before* jitter so the cap stays meaningful; jitter spreads
    retries of jobs that failed together (e.g. a downstream outage) so they do
    not hammer the dependency in lockstep when it comes back.
    """
    exponent = max(attempts - 1, 0)
    # Cap the exponent to avoid float overflow for absurd attempt counts.
    raw = base * (2 ** min(exponent, 62))
    capped = min(maximum, raw)
    return float(capped * (0.5 + rand()))
