"""Backward-compatible shim for Tandem CSV parsing and registry-backed CSV auto-detection."""

from __future__ import annotations

from .providers import default_registry
from .providers.base import ProviderConfigError
from .providers.tandem.parser import parse_tandem_csv


def detect_and_parse_telemetry_csv(
    csv_text: str,
    provider: str = "auto",
    tz_offset_mins: int = 0,
) -> tuple[str, str, list[dict]]:
    """Auto-detect or parse any registered `csv_import` provider's CSV export.

    Returns `(detected_provider, source_unit, events)`.
    """
    try:
        res = default_registry.detect_and_parse_csv(
            csv_text=csv_text,
            provider=provider,
            tz_offset_mins=tz_offset_mins,
        )
    except ProviderConfigError as exc:
        raise ValueError(str(exc)) from exc
    return res.provider_id, res.source_unit, res.events


__all__ = [
    "detect_and_parse_telemetry_csv",
    "parse_tandem_csv",
]
