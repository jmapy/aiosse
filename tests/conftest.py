# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

from types import SimpleNamespace

import pytest

# aiosse is not imported here: pytest loads this file before pytest-cov starts
# measuring in an xdist worker, which would hide the import from coverage.


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record how long ``EventSource`` waits to reconnect, without waiting."""
    slept: list[float] = []

    async def sleep(delay: float) -> None:
        slept.append(delay)

    # Only the library's own `asyncio.sleep`: the event loop keeps the real one.
    monkeypatch.setattr("aiosse.source.asyncio", SimpleNamespace(sleep=sleep))
    return slept
