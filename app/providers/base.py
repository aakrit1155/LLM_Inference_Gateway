from dataclasses import dataclass
from typing import Literal, Protocol

Role = Literal["system", "user", "assistant"]


@dataclass(frozen=True, slots=True)
class ProviderMessage:
    role: Role
    content: str


@dataclass(frozen=True, slots=True)
class ProviderRequest:
    messages: tuple[ProviderMessage, ...]


@dataclass(frozen=True, slots=True)
class Completion:
    content: str
    provider: str


class ChatProvider(Protocol):
    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion: ...
