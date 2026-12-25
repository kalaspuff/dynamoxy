"""The seed of the tests that draw their cases at random.

It is a fixed one, so that a pull request passes or fails by what it changes. The Fuzz workflow draws others every week,
with its run's number for a seed, which the head of pytest's output shows. To replay a failure, run the test with it::

    DYNAMOXY_TEST_SEED=<seed> HYPOTHESIS_PROFILE=long uv run pytest <test>
"""

from __future__ import annotations

import os
import random

SEED = os.environ.get("DYNAMOXY_TEST_SEED", "0")


def drawn(*names: str) -> random.Random:
    """What the test ``names`` draws by: always the same for a seed."""
    return random.Random(" ".join((SEED, *names)))


def replay(test: str) -> str:
    """How to draw the cases of ``test`` again, for the message of its failure."""
    settings = {"DYNAMOXY_TEST_SEED": SEED}
    settings |= {name: os.environ[name] for name in ("HYPOTHESIS_PROFILE", "DYNAMOXY_SEQUENCES") if name in os.environ}
    return " ".join([*(f"{name}={value}" for name, value in settings.items()), "uv run pytest", test])
