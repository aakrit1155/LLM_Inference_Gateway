from dataclasses import dataclass
from typing import Literal, Protocol

Role = Literal["system", "user", "assistant"]
ProviderErrorKind = Literal[
    "connection",
    "timeout",
    "rate_limit",
    "server",
    "client",
    "malformed",
]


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
    usage: dict[str, int] | None = None


class ProviderError(Exception):
    """Normalized error raised by a provider adapter."""

    def __init__(
        self,
        kind: ProviderErrorKind,
        message: str = "",
        *,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(message or kind)
        self.kind = kind
        self.retry_after_s = retry_after_s


class ProviderConnectionError(ProviderError):
    def __init__(self, message: str = "connection failed") -> None:
        super().__init__("connection", message)


class ProviderTimeoutError(ProviderError):
    def __init__(self, message: str = "provider timed out") -> None:
        super().__init__("timeout", message)


class ProviderRateLimitError(ProviderError):
    def __init__(
        self,
        message: str = "provider rate limited",
        *,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__("rate_limit", message, retry_after_s=retry_after_s)


class ProviderServerError(ProviderError):
    def __init__(self, message: str = "provider server error") -> None:
        super().__init__("server", message)


class ProviderClientError(ProviderError):
    def __init__(self, message: str = "provider rejected request") -> None:
        super().__init__("client", message)


class ProviderMalformedResponseError(ProviderError):
    def __init__(self, message: str = "provider returned malformed response") -> None:
        super().__init__("malformed", message)


class ChatProvider(Protocol):
    name: str

    async def complete(
        self, request: ProviderRequest, *, timeout_s: float
    ) -> Completion: ...
