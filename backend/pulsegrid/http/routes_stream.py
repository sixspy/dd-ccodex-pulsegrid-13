"""字节流：间隔树、入箱、预览、入册。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from pulsegrid.http.deps import get_principal
from pulsegrid.pipeline.hexbody import HexSyntax
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


class PreviewBody(BaseModel):
    hex_body: str = Field(min_length=2, max_length=20000)
    note: str = Field(default="", max_length=200)


class IngestBody(BaseModel):
    batch_no: str = Field(min_length=1, max_length=40)
    hex_body: str = Field(min_length=2, max_length=20000)
    note: str = Field(default="", max_length=200)
    # 显式现场故障标记：PG-JRN-13 时走半写复现+乙口径收口（普通入册不受影响）。
    fault_code: str = Field(default="", max_length=40)


@router.get("/yard")
def yard(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    return request.app.state.yard.to_tree()


@router.get("/inbox")
def inbox(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    rows = request.app.state.store.list_inbox()
    journal = getattr(request.app.state, "journal", None)
    if journal is not None:
        for row in rows:
            spine = request.app.state.store.get_spine_by_inbox(row["id"])
            row["journal"] = spine
    return {"rows": rows}


@router.post("/preview")
def preview(body: PreviewBody, request: Request, principal: Principal = Depends(get_principal)) -> dict:
    try:
        return request.app.state.pipeline.preview(body.hex_body, body.note, principal.badge)
    except HexSyntax as exc:
        raise HTTPException(status_code=400, detail=exc.message) from exc


@router.post("/ingest")
def ingest(body: IngestBody, request: Request, principal: Principal = Depends(get_principal)) -> dict:
    # 标准帧入册台携带 PG-JRN-13 故障标记时，进入稳定半写复现与乙口径收口。
    if body.fault_code.strip().upper() == "PG-JRN-13":
        journal = request.app.state.journal
        try:
            return journal.trigger_half_write(
                badge=principal.badge,
                batch_no=body.batch_no.strip(),
                note=body.note,
                hex_body=body.hex_body,
            )
        except Exception as exc:  # 口径守卫错误统一映射，其余也不得让进程崩
            from pulsegrid.journal.journal_guard import JournalGateError

            if isinstance(exc, JournalGateError):
                raise HTTPException(status_code=exc.status, detail=f"{exc.code}: {exc.message}") from exc
            raise
    try:
        return request.app.state.pipeline.ingest(
            badge=principal.badge,
            batch_no=body.batch_no.strip(),
            hex_body=body.hex_body,
            note=body.note,
        )
    except HexSyntax as exc:
        raise HTTPException(status_code=400, detail=exc.message) from exc
