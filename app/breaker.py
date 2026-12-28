import asyncio
import time
from collections.abc import Callable
from enum import IntEnum


class BreakerState(IntEnum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


class CircuitBreaker:
    """Per-provider circuit breaker with generation guards for stale results."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_s: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
        on_state_change: Callable[[BreakerState], None] | None = None,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._cooldown_s = cooldown_s
        self._clock = clock
        self._on_state_change = on_state_change
        self._lock = asyncio.Lock()
        self._state = BreakerState.CLOSED
        self._generation = 0
        self._consecutive_failures = 0
        self._open_until = 0.0

    @property
    def state(self) -> BreakerState:
        return self._state

    @property
    def generation(self) -> int:
        return self._generation

    def _set_state(self, new_state: BreakerState) -> None:
        if new_state != self._state:
            self._state = new_state
            self._generation += 1
            if self._on_state_change is not None:
                self._on_state_change(new_state)

    async def try_acquire(self, *, full_cap_available: bool) -> int | None:
        """Reserve permission to call the provider, or return None to skip it."""
        async with self._lock:
            if self._state is BreakerState.CLOSED:
                return self._generation
            if self._state is BreakerState.HALF_OPEN:
                return None
            if self._clock() >= self._open_until and full_cap_available:
                self._set_state(BreakerState.HALF_OPEN)
                return self._generation
            return None

    async def record_success(self, generation: int) -> None:
        async with self._lock:
            if generation != self._generation:
                return
            self._consecutive_failures = 0
            if self._state is BreakerState.HALF_OPEN:
                self._set_state(BreakerState.CLOSED)

    async def record_failure(
        self,
        generation: int,
        *,
        counts_toward_breaker: bool,
    ) -> None:
        async with self._lock:
            if generation != self._generation:
                return
            if self._state is BreakerState.HALF_OPEN:
                self._consecutive_failures = 0
                self._open_until = self._clock() + self._cooldown_s
                self._set_state(BreakerState.OPEN)
                return
            if not counts_toward_breaker:
                return
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._failure_threshold:
                self._consecutive_failures = 0
                self._open_until = self._clock() + self._cooldown_s
                self._set_state(BreakerState.OPEN)

    async def record_probe_cancelled(self, generation: int) -> None:
        async with self._lock:
            if generation != self._generation:
                return
            if self._state is BreakerState.HALF_OPEN:
                self._consecutive_failures = 0
                self._open_until = self._clock() + self._cooldown_s
                self._set_state(BreakerState.OPEN)
