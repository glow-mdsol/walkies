"""Generic FastAPI router exposing /api/providers/* backed by ProviderRegistry."""

from __future__ import annotations

from typing import Any, Callable

from fastapi import APIRouter, Body, Depends, HTTPException, Request

from analytics import clear_provider_connection, mark_provider_connection_expired

from .base import (
    ProviderAuthError,
    ProviderContext,
    ProviderError,
)
from .registry import ProviderRegistry


def provider_error_to_http(exc: ProviderError) -> HTTPException:
    return HTTPException(status_code=getattr(exc, "http_status", 500), detail=str(exc))


def build_providers_router(
    *,
    require_user: Callable,
    build_context: Callable[[str], ProviderContext],
    registry: ProviderRegistry,
) -> APIRouter:
    """Create a FastAPI APIRouter for dynamic, registry-backed provider management."""
    router = APIRouter(prefix="/api/providers", tags=["providers"])

    def _resolve_adapter(provider_id: str):
        adapter = registry.get(provider_id)
        if adapter is None:
            raise HTTPException(status_code=404, detail=f"Unknown provider: {provider_id}")
        return adapter

    @router.get("")
    def list_providers(user: dict = Depends(require_user)):
        user_sub = user["sub"]
        ctx = build_context(user_sub)
        items: list[dict[str, Any]] = []
        for adapter in registry.list_all():
            status_obj = adapter.get_status(ctx)
            items.append({**adapter.manifest.to_dict(), **status_obj.to_dict()})
        return {"providers": items}

    @router.post("/{provider_id}/connect")
    async def connect_provider(
        provider_id: str,
        request: Request,
        user: dict = Depends(require_user),
    ):
        adapter = _resolve_adapter(provider_id)
        ctx = build_context(user["sub"])

        content_type = (request.headers.get("content-type") or "").lower()
        payload: dict[str, Any] = {}
        file_bytes: bytes | None = None
        filename: str | None = None

        if "multipart/form-data" in content_type:
            form = await request.form()
            for key, val in form.multi_items():
                if hasattr(val, "read"):
                    file_bytes = await val.read()
                    filename = getattr(val, "filename", None)
                else:
                    payload[key] = val
        else:
            raw = await request.body()
            if raw:
                try:
                    parsed = await request.json()
                    if isinstance(parsed, dict):
                        payload = parsed
                except Exception as exc:
                    raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

        try:
            return adapter.connect(ctx, payload=payload, file_bytes=file_bytes, filename=filename)
        except ProviderError as exc:
            raise provider_error_to_http(exc) from exc

    @router.post("/{provider_id}/sync")
    def sync_provider(
        provider_id: str,
        payload: dict | None = Body(default=None),
        user: dict = Depends(require_user),
    ):
        adapter = _resolve_adapter(provider_id)
        ctx = build_context(user["sub"])
        try:
            result = adapter.sync(ctx, options=payload or {})
            return result.to_response()
        except ProviderAuthError as exc:
            mark_provider_connection_expired(ctx.user_sub, adapter.manifest.id, reason=str(exc))
            raise provider_error_to_http(exc) from exc
        except ProviderError as exc:
            raise provider_error_to_http(exc) from exc

    @router.post("/{provider_id}/disconnect")
    def disconnect_provider(
        provider_id: str,
        user: dict = Depends(require_user),
    ):
        adapter = _resolve_adapter(provider_id)
        ctx = build_context(user["sub"])
        try:
            adapter.disconnect(ctx)
            clear_provider_connection(ctx.user_sub, adapter.manifest.id)
        except ProviderError as exc:
            raise provider_error_to_http(exc) from exc
        return {"status": "disconnected", "provider_id": adapter.manifest.id}

    return router
