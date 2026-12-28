from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

LATENCY_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0)


def status_class_label(status_code: int) -> str:
    return f"{status_code // 100}xx"


class GatewayMetrics:
    """Bounded-label Prometheus instrumentation isolated per registry."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry if registry is not None else CollectorRegistry()
        self.requests_total = Counter(
            "gateway_requests_total",
            "Total completed chat requests by HTTP status class.",
            labelnames=("status_class",),
            registry=self.registry,
        )
        self.request_duration_seconds = Histogram(
            "gateway_request_duration_seconds",
            "End-to-end chat request duration in seconds.",
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.queue_depth = Gauge(
            "gateway_queue_depth",
            "Current number of pending jobs in Redis.",
            registry=self.registry,
        )
        self.active_workers = Gauge(
            "gateway_active_workers",
            "Current number of workers executing inference calls.",
            registry=self.registry,
        )
        self.queue_wait_seconds = Histogram(
            "gateway_queue_wait_seconds",
            "Time spent queued before worker claim by priority.",
            labelnames=("priority",),
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.provider_duration_seconds = Histogram(
            "gateway_provider_duration_seconds",
            "Duration of individual provider calls in seconds.",
            labelnames=("provider",),
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.provider_attempts_total = Counter(
            "gateway_provider_attempts_total",
            "Provider call attempts by provider and bounded outcome.",
            labelnames=("provider", "outcome"),
            registry=self.registry,
        )
        self.retries_total = Counter(
            "gateway_retries_total",
            "Same-provider retries performed.",
            labelnames=("provider",),
            registry=self.registry,
        )
        self.fallbacks_total = Counter(
            "gateway_fallbacks_total",
            "Requests routed to a fallback provider.",
            registry=self.registry,
        )
        self.expired_jobs_total = Counter(
            "gateway_expired_jobs_total",
            "Queued jobs discarded after expiring before inference.",
            registry=self.registry,
        )
        self.breaker_state = Gauge(
            "gateway_breaker_state",
            "Circuit breaker state by provider (0=closed, 1=half-open, 2=open).",
            labelnames=("provider",),
            registry=self.registry,
        )
        # Initialize idle gauges so dashboards have samples from startup.
        self.queue_depth.set(0)
        self.active_workers.set(0)

    def record_request(self, status_code: int, duration_s: float) -> None:
        self.requests_total.labels(status_class=status_class_label(status_code)).inc()
        self.request_duration_seconds.observe(max(0.0, duration_s))

    def set_queue_depth(self, depth: int) -> None:
        self.queue_depth.set(max(0, depth))

    def set_active_workers(self, count: int) -> None:
        self.active_workers.set(max(0, count))

    def observe_queue_wait(self, priority: str, wait_s: float) -> None:
        self.queue_wait_seconds.labels(priority=priority).observe(max(0.0, wait_s))

    def observe_provider_duration(self, provider: str, duration_s: float) -> None:
        self.provider_duration_seconds.labels(provider=provider).observe(
            max(0.0, duration_s)
        )

    def record_provider_attempt(self, provider: str, outcome: str) -> None:
        self.provider_attempts_total.labels(provider=provider, outcome=outcome).inc()

    def record_retry(self, provider: str) -> None:
        self.retries_total.labels(provider=provider).inc()

    def record_fallback(self) -> None:
        self.fallbacks_total.inc()

    def record_expired_job(self) -> None:
        self.expired_jobs_total.inc()

    def set_breaker_state(self, provider: str, state_value: int) -> None:
        self.breaker_state.labels(provider=provider).set(state_value)

    def render_prometheus(self) -> bytes:
        return generate_latest(self.registry)
