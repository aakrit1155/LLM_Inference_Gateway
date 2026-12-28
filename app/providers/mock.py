from app.providers.base import Completion, ProviderRequest


class DeterministicMockProvider:
    def __init__(
        self,
        *,
        name: str = "mock_a",
        reply: str = "Synthetic response from mock_a.",
    ) -> None:
        self.name = name
        self.reply = reply
        self.call_count = 0

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion:
        del request, timeout_s
        self.call_count += 1
        return Completion(content=self.reply, provider=self.name)
