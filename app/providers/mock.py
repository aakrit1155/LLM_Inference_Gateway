import asyncio
import random
from collections import deque
from collections.abc import Iterable

from app.providers.base import Completion, ProviderError, ProviderRequest, ProviderServerError

MockOutcome = Completion | Exception


class DeterministicMockProvider:
    """In-memory provider adapter for deterministic tests and local experiments."""

    def __init__(
        self,
        *,
        name: str = "mock_a",
        reply: str = "Synthetic response from mock_a.",
        delay_s: float = 0.0,
        outcomes: Iterable[MockOutcome] | None = None,
        failure_rate: float = 0.0,
        failure_seed: int | None = None,
    ) -> None:
        if not 0.0 <= failure_rate <= 1.0:
            raise ValueError("failure_rate must be between 0.0 and 1.0.")
        self.name = name
        self.reply = reply
        self.delay_s = delay_s
        self._failure_rate = failure_rate
        self._rng = random.Random(failure_seed)
        self._outcomes: deque[MockOutcome] = (
            deque(outcomes) if outcomes is not None else deque()
        )
        self.call_count = 0
        self.timeouts_seen: list[float] = []

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        del request
        self.call_count += 1
        self.timeouts_seen.append(timeout_s)
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        if self._outcomes:
            outcome = self._outcomes.popleft()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        if self._failure_rate > 0.0 and self._rng.random() < self._failure_rate:
            raise ProviderServerError("injected mock failure")
        return Completion(content=self.reply, provider=self.name)


def validate_completion_text(completion: Completion) -> Completion:
    if not isinstance(completion.content, str) or not completion.content.strip():
        raise ProviderError("malformed", "provider returned empty content")
    return completion
