"""Central ProviderRegistry for discovering, invoking, and auto-detecting providers."""

from __future__ import annotations

from collections import OrderedDict

from .base import CsvImportResult, ProviderAdapter, ProviderConfigError


class ProviderRegistry:
    """In-memory registry of all available Walkies telemetry providers."""

    def __init__(self) -> None:
        self._adapters: OrderedDict[str, ProviderAdapter] = OrderedDict()

    def register(self, adapter: ProviderAdapter) -> ProviderAdapter:
        pid = adapter.manifest.id.strip().lower()
        if not pid:
            raise ValueError("Provider manifest.id must be non-empty")
        self._adapters[pid] = adapter
        return adapter

    def unregister(self, provider_id: str) -> ProviderAdapter | None:
        return self._adapters.pop(provider_id.strip().lower(), None)

    def get(self, provider_id: str) -> ProviderAdapter | None:
        return self._adapters.get(provider_id.strip().lower())

    def require(self, provider_id: str) -> ProviderAdapter:
        adapter = self.get(provider_id)
        if adapter is None:
            raise KeyError(f"Unknown provider: {provider_id}")
        return adapter

    def is_registered(self, provider_id: str) -> bool:
        return provider_id.strip().lower() in self._adapters

    def list_all(self) -> list[ProviderAdapter]:
        return list(self._adapters.values())

    def list_by_capability(self, capability: str) -> list[ProviderAdapter]:
        return [a for a in self._adapters.values() if capability in a.manifest.capabilities]

    def detect_and_parse_csv(
        self,
        csv_text: str,
        provider: str = "auto",
        tz_offset_mins: int = 0,
    ) -> CsvImportResult:
        """Auto-detect or dispatch CSV parsing across registered `csv_import` providers."""
        hint = (provider or "auto").strip().lower()
        csv_adapters = self.list_by_capability("csv_import")

        if hint and hint != "auto":
            adapter = self.get(hint)
            if adapter is None or "csv_import" not in adapter.manifest.capabilities:
                supported = ", ".join(a.manifest.id for a in csv_adapters)
                raise ValueError(f"Unsupported CSV provider '{hint}'. Supported providers: {supported}")
            return adapter.parse_csv(csv_text, tz_offset_mins=tz_offset_mins)

        # Auto-detect by asking each registered csv_import provider in registration order
        for adapter in csv_adapters:
            try:
                if adapter.detect_csv(csv_text):
                    return adapter.parse_csv(csv_text, tz_offset_mins=tz_offset_mins)
            except Exception:
                continue

        # Fallback: attempt parsing across csv_import providers if headers were non-standard
        for adapter in csv_adapters:
            try:
                res = adapter.parse_csv(csv_text, tz_offset_mins=tz_offset_mins)
                if res.events:
                    return res
            except Exception:
                continue

        supported_names = ", ".join(a.manifest.display_name for a in csv_adapters)
        raise ProviderConfigError(
            f"Could not detect CSV format. Supported exports: {supported_names}."
        )
