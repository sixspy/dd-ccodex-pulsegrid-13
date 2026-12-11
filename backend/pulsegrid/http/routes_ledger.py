"""遥测册、隔离廊、链路窗。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from pulsegrid.http.deps import get_principal
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


@router.get("/telemetry")
def telemetry(
    request: Request,
    bay: str = "",
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    rows = request.app.state.store.list_telemetry(limit=limit, bay=bay.strip())
    # PG-JRN-13 乙口径读侧闸门：缺字段的半写残行、未结半写批次的行
    # 一律不得作为完整正式行点亮遥测册。
    journal = getattr(request.app.state, "journal", None)
    if journal is not None:
        rows = journal.filter_formal_rows(rows)
    return {"rows": rows}


@router.get("/quarantine")
def quarantine(
    request: Request,
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_quarantine(limit=limit)}


@router.get("/link-board")
def link_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    return {"rows": request.app.state.store.list_link_board()}
