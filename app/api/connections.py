from __future__ import annotations

from fastapi import APIRouter, Request

from app.models.connection import ConnectionTestRequest, ConnectionTestResult
from app.services.connection_service import test_connection

router = APIRouter(prefix="/api/connections", tags=["connections"])


@router.post("/test", response_model=ConnectionTestResult)
async def connection_test(body: ConnectionTestRequest, request: Request) -> ConnectionTestResult:
    return await test_connection(body.connection, request.app.state.target_factory)
