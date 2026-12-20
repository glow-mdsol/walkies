"""Tandem t:connect CSV-only ProviderAdapter implementation."""

from __future__ import annotations

from ..base import (
    CsvImportResult,
    ProviderAdapter,
    ProviderContext,
    ProviderManifest,
    ProviderStatus,
)
from .parser import parse_tandem_csv


class TandemProviderAdapter(ProviderAdapter):
    """Tandem t:connect CSV export provider adapter."""

    manifest = ProviderManifest(
        id="tandem",
        display_name="Tandem t:connect",
        category="pump",
        description="Tandem Control-IQ pump & CGM telemetry via CSV export.",
        auth_flow="csv_only",
        capabilities=("cgm", "insulin", "csv_import"),
        supports_date_range=False,
        csv_format_label="Tandem t:connect CSV",
    )

    def get_status(self, ctx: ProviderContext) -> ProviderStatus:
        _ = ctx
        return ProviderStatus(provider_id="tandem", status="disconnected")

    def detect_csv(self, csv_text: str) -> bool:
        sample = csv_text.lstrip("\ufeff")[:8192].lower()
        return (
            "eventdatetime" in sample
            or "bolusvolumedelivered" in sample
            or "controliq" in sample
            or "readings (mg/dl)" in sample
            or "readings (mmol/l)" in sample
        )

    def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult:
        events, unit = parse_tandem_csv(csv_text.lstrip("\ufeff"), tz_offset_mins=tz_offset_mins)
        return CsvImportResult(provider_id="tandem", source_unit=unit, events=events)
