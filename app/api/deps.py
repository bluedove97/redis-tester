from __future__ import annotations

from fastapi import HTTPException, Request

from app.services.run_manager import ConflictError, NotFoundError, RunManager


def get_manager(request: Request) -> RunManager:
    return request.app.state.manager


def http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, NotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, ConflictError):
        return HTTPException(status_code=409, detail=str(exc))
    raise exc
