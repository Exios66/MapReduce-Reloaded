"""Writes the Prometheus text format, mirroring go/internal/promtext."""

# The Content-Type of a /metrics response: the text format, version 0.0.4.
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def label(v: str) -> str:
    """Quotes v as a label value, as go/internal/promtext.Label."""
    return '"' + v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


def family(name: str, kind: str, help: str) -> list[str]:
    """Returns the HELP and TYPE lines of the metric family name."""
    return [f"# HELP {name} {help}", f"# TYPE {name} {kind}"]
