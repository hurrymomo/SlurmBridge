from __future__ import annotations

from slurmbridge import remote


@remote
class Counter:
    """Small example object useful for checking an HTTP deployment without a GPU."""

    def __init__(self, initial: int = 0) -> None:
        self._value = initial

    def increment(self, amount: int = 1) -> int:
        self._value += amount
        return self._value

    def value(self) -> int:
        return self._value
