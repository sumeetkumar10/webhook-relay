"""Reads metrics in tests, from a registry or over HTTP."""

from prometheus_client import CollectorRegistry

type Samples = dict[str, float]


def samples(registry: CollectorRegistry) -> Samples:
    """Every value of our own metrics, by its name and labels as Prometheus shows them."""
    found = {}
    for metric in registry.collect():
        for sample in metric.samples:
            if sample.name.startswith("webhook_relay_"):
                labels = ",".join(f"{name}={value}" for name, value in sample.labels.items())
                name = sample.name.removeprefix("webhook_relay_")
                found[f"{name}{{{labels}}}" if labels else name] = sample.value
    return found


def counts(registry: CollectorRegistry, *ignore: str) -> Samples:
    """Everything that was counted, without buckets, sums, gauges and zeros.

    Comparing all of it also finds what was counted by mistake.
    """
    return {
        name: value
        for name, value in samples(registry).items()
        if value
        and name.partition("{")[0].endswith(("_total", "_count"))
        and not name.startswith(ignore or ("claim_duration_seconds",))
    }
