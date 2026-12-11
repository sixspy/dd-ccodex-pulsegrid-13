"""分阶段管道：入箱 → 校验 → 遥测册或隔离廊。链路帧只拨计数。"""

from __future__ import annotations

from pulsegrid.asdu.cot_book import cot_fits
from pulsegrid.asdu.decode import AsduView, decode_asdu
from pulsegrid.asdu.measurand import ENGINEERING_TYPES
from pulsegrid.asdu.type_catalog import TypeCatalog
from pulsegrid.link.apci import parse_apci
from pulsegrid.link.seq_window import PeerSlot
from pulsegrid.pipeline.hexbody import FrameSlice, HexSyntax, ca_hint, parse_hex, split_apdu
from pulsegrid.pipeline.reasons import explain
from pulsegrid.pipeline.verdict import FrameVerdict
from pulsegrid.journal.journal_guard import POLICY as JOURNAL_POLICY
from pulsegrid.store.sqlite_store import SqliteStore
from pulsegrid.yard.catalog import Point, YardBook, kind_accepts


def _blend_limit(point: Point, type_id: int, numeric: float | None, quality: str) -> str:
    if numeric is None or type_id not in ENGINEERING_TYPES:
        return quality
    extra = ""
    if point.low is not None and numeric < point.low:
        extra = "越下限"
    elif point.high is not None and numeric > point.high:
        extra = "越上限"
    if not extra:
        return quality
    if not quality or quality == "正常":
        return extra
    return f"{quality}、{extra}"


class Dispatcher:
    def __init__(self, store: SqliteStore, yard: YardBook, catalog: TypeCatalog):
        self.store = store
        self.yard = yard
        self.catalog = catalog

    def preview(self, hex_body: str, note: str, badge: str) -> dict:
        slices = self._slices(hex_body)
        slots = self._load_slots()
        verdicts = self._walk(slices, slots, badge, note)
        return {"frames": [item.to_dict() for item in verdicts]}

    def ingest(self, *, badge: str, batch_no: str, hex_body: str, note: str) -> dict:
        with self.store.transaction():
            verdicts, detail_rows, baselines, slots = self.prepare_batch(hex_body, note, badge)
            inbox_id = self.store.insert_inbox(batch_no, hex_body.strip(), note, len(verdicts), badge)
            # 册脊与测点明细基线和正式行同事务落盘：正常路径要么全成、要么全回滚，
            # 从写路径上杜绝“册脊在、明细半”的半写正式行。
            spine_id = self.store.insert_journal_spine(
                {
                    "batch_no": batch_no,
                    "inbox_id": inbox_id,
                    "fault_code": "",
                    "policy": JOURNAL_POLICY,
                    "origin": "INGEST",
                    "expected_frames": len(verdicts),
                    "expected_details": len(detail_rows),
                    "written_details": len(detail_rows),
                    "status": "INTACT",
                    "note": note[:200],
                }
            )
            for baseline in baselines:
                baseline["spine_id"] = spine_id
                baseline["batch_no"] = batch_no
            self.store.insert_journal_baselines(baselines)

            ledger_rows = 0
            for row in detail_rows:
                row["inbox_id"] = inbox_id
                row["batch_no"] = batch_no
                self.store.insert_telemetry(row)
                ledger_rows += 1
            quarantine_rows = 0
            for item in verdicts:
                if item.disposition == "quarantine":
                    self.store.insert_quarantine(
                        {
                            "inbox_id": inbox_id,
                            "batch_no": batch_no,
                            "frame_index": item.index,
                            "reason_code": item.reason_code,
                            "reason_text": item.reason_text,
                            "hex_slice": item.hex_slice,
                            "type_id": item.type_id,
                            "common_addr": item.common_addr,
                            "ioa": item.ioa,
                        }
                    )
                    quarantine_rows += 1
            for slot in slots.values():
                if slot.dirty:
                    self.store.save_link(slot.to_row())
        return {
            "inbox_id": inbox_id,
            "batch_no": batch_no,
            "frame_count": len(verdicts),
            "ledger_rows": ledger_rows,
            "quarantine_rows": quarantine_rows,
            "journal": {
                "spine_id": spine_id,
                "status": "INTACT",
                "policy": JOURNAL_POLICY,
                "expected_details": len(detail_rows),
            },
            "frames": [item.to_dict() for item in verdicts],
        }

    def prepare_batch(
        self, hex_body: str, note: str, badge: str = ""
    ) -> tuple[list[FrameVerdict], list[dict], list[dict], dict[int, PeerSlot]]:
        """切帧 → 裁决 → 测点成型，产出可落库的正式明细行、册脊基线与链路槽。

        纯规划：不写库；返回的 slots 是已推进序列号的内存对象，由调用方决定是否持久化。
        """
        slices = self._slices(hex_body)
        slots = self._load_slots()
        verdicts = self._walk(slices, slots, badge, note)
        detail_rows: list[dict] = []
        baselines: list[dict] = []
        for item in verdicts:
            if item.disposition != "ledger":
                continue
            for obj in item.objects:
                detail_rows.append(
                    {
                        "frame_index": item.index,
                        "type_id": item.type_id,
                        "type_name": item.type_name,
                        "cot": item.cot,
                        "cot_name": item.cot_name,
                        "common_addr": item.common_addr,
                        "ioa": obj["ioa"],
                        "value_text": obj["value_text"],
                        "quality": obj["quality"],
                        "time_tag": obj["time_tag"],
                        "ns": item.ns if item.ns is not None else 0,
                        "nr": item.nr if item.nr is not None else 0,
                        "bay_code": obj.get("bay_code") or item.bay_code,
                    }
                )
                point = (
                    self.yard.point_at(int(item.common_addr or 0), int(obj["ioa"]))
                    if item.common_addr is not None
                    else None
                )
                baselines.append(
                    {
                        "frame_index": item.index,
                        "type_id": item.type_id,
                        "type_name": item.type_name,
                        "cot": item.cot or 0,
                        "cot_name": item.cot_name,
                        "common_addr": int(item.common_addr or 0),
                        "ioa": int(obj["ioa"]),
                        "bay_code": obj.get("bay_code") or item.bay_code,
                        "point_name": point.name if point is not None else "",
                        "value_text": obj["value_text"],
                        "quality": obj["quality"],
                        "time_tag": obj["time_tag"],
                    }
                )
        return verdicts, detail_rows, baselines, slots

    def plan_journal(self, hex_body: str, note: str = "") -> tuple[list[FrameVerdict], list[dict], list[dict]]:
        """对账补建册脊时使用：只规划基线，不推进/持久化链路计数。"""
        verdicts, detail_rows, baselines, _slots = self.prepare_batch(hex_body, note, badge="")
        return verdicts, detail_rows, baselines

    def _slices(self, hex_body: str) -> list[FrameSlice]:
        buf = parse_hex(hex_body)
        slices = split_apdu(buf)
        if not slices:
            raise HexSyntax("没有可切的字节")
        if len(slices) > 64:
            raise HexSyntax("单批帧数超过64")
        return slices

    def _load_slots(self) -> dict[int, PeerSlot]:
        return {int(row["common_addr"]): PeerSlot.from_row(row) for row in self.store.list_link_board()}

    def _slot_for(self, slots: dict[int, PeerSlot], common_addr: int) -> PeerSlot | None:
        if common_addr != 0 and not self.yard.has_ca(common_addr):
            return None
        if common_addr not in slots:
            if common_addr == 0:
                slots[0] = PeerSlot.fresh(0, "链路广播")
            else:
                k_max, w_max = self.yard.window_of(common_addr)
                slots[common_addr] = PeerSlot.fresh(
                    common_addr,
                    self.yard.peer_name(common_addr),
                    self.yard.phase_of(common_addr),
                    k_max,
                    w_max,
                )
        return slots[common_addr]

    def _walk(self, slices, slots, badge: str, note: str) -> list[FrameVerdict]:
        hinted = ca_hint(note)
        focus: int | None = None
        verdicts: list[FrameVerdict] = []
        for index, piece in enumerate(slices):
            hx = piece.raw.hex()
            if piece.garbage:
                verdicts.append(self._bad(index, hx, "BAD", "APCI_START", "出现无法对齐的字节"))
                continue
            if piece.broken:
                detail = "声明长度超出剩余缓冲" if piece.declared is not None else "长度字节缺失"
                verdicts.append(self._bad(index, hx, "BAD", "APCI_LEN", detail))
                continue
            apci = parse_apci(piece.raw)
            if apci.error:
                verdicts.append(self._bad(index, hx, "BAD", apci.error, ""))
                continue
            if apci.kind == "U":
                verdicts.append(self._on_u(index, hx, apci, slots, hinted, focus))
                continue
            if apci.kind == "S":
                verdicts.append(self._on_s(index, hx, apci, slots, hinted, focus))
                continue
            verdict, focus_ca = self._on_i(index, hx, apci, slots, badge)
            if focus_ca is not None:
                focus = focus_ca
            verdicts.append(verdict)
        return verdicts

    def _pick_ca(self, hinted: int | None, focus: int | None) -> int:
        if hinted is not None:
            return hinted
        if focus is not None:
            return focus
        return 0

    def _on_u(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "U", "CA_UNKNOWN", f"公共地址{common}", common_addr=common)
        slot.note_u(apci.u_name)
        return FrameVerdict(index, "U", "link", f"{apci.u_label} · {slot.peer_name}", common_addr=common, hex_slice=hx)

    def _on_s(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "S", "CA_UNKNOWN", f"公共地址{common}", common_addr=common, nr=apci.nr)
        slot.note_s(apci.nr or 0)
        return FrameVerdict(
            index, "S", "link", f"监视确认 N(R)={apci.nr} · {slot.peer_name}", common_addr=common, nr=apci.nr, hex_slice=hx
        )

    def _on_i(self, index, hx, apci, slots, badge) -> tuple[FrameVerdict, int | None]:
        if not apci.asdu:
            return self._bad(index, hx, "I", "ASDU_SHORT", "", ns=apci.ns, nr=apci.nr), None
        view = decode_asdu(apci.asdu, self.catalog)
        if view.error_code:
            return self._from_view(index, hx, view, "quarantine", view.error_code, view.error_text, apci.ns, apci.nr), view.common_addr or None
        if not cot_fits(view.direction, view.cot):
            return self._from_view(index, hx, view, "quarantine", "COT_MISMATCH", "", apci.ns, apci.nr), view.common_addr
        shaped, clash = self._shape_objects(view)
        if clash is not None:
            code, detail, ioa, bay = clash
            verdict = self._from_view(index, hx, view, "quarantine", code, detail, apci.ns, apci.nr)
            verdict.ioa = ioa
            verdict.bay_code = bay
            verdict.objects = []
            return verdict, view.common_addr
        slot = self._slot_for(slots, view.common_addr)
        if slot is None:
            return self._from_view(index, hx, view, "quarantine", "CA_UNKNOWN", "", apci.ns, apci.nr), None
        decision = slot.accept_i(apci.ns or 0, apci.nr or 0, badge)
        if not decision.ok:
            verdict = self._from_view(index, hx, view, "quarantine", decision.reason, decision.detail, apci.ns, apci.nr)
            verdict.objects = []
            return verdict, view.common_addr
        if view.formal == 0:
            slot.u_testfr += 1
            summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
            verdict = self._from_view(index, hx, view, "link", "", "", apci.ns, apci.nr)
            verdict.summary = f"测试不入册 · {summary}"
            verdict.objects = shaped
            return verdict, view.common_addr
        verdict = self._from_view(index, hx, view, "ledger", "", "", apci.ns, apci.nr)
        verdict.objects = shaped
        verdict.summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
        if shaped:
            verdict.ioa = shaped[0]["ioa"]
            verdict.bay_code = shaped[0]["bay_code"]
        return verdict, view.common_addr

    def _shape_objects(self, view: AsduView):
        shaped: list[dict] = []
        for obj in view.objects:
            ok, code, bay = self.yard.allow(view.common_addr, obj.ioa, view.direction)
            if not ok:
                return [], (code, "", obj.ioa, bay)
            point = self.yard.point_at(view.common_addr, obj.ioa)
            if point is not None and not kind_accepts(point.kind, view.type_id):
                return [], ("KIND_CLASH", f"{point.name}是{point.kind}", obj.ioa, bay)
            text = obj.value_text
            quality = obj.quality
            if point is not None:
                text = f"{point.name} {obj.value_text}"
                if obj.numeric is not None and point.unit and view.type_id in ENGINEERING_TYPES:
                    text = f"{text} {point.unit}"
                quality = _blend_limit(point, view.type_id, obj.numeric, quality)
            shaped.append(
                {
                    "ioa": obj.ioa,
                    "value_text": text,
                    "quality": quality,
                    "time_tag": obj.time_tag,
                    "bay_code": bay,
                    "raw_hex": obj.raw_hex,
                }
            )
        return shaped, None

    def _bad(self, index, hx, kind, code, detail, common_addr=None, ns=None, nr=None) -> FrameVerdict:
        return FrameVerdict(
            index=index,
            kind=kind,
            disposition="quarantine",
            summary=explain(code, detail),
            reason_code=code,
            reason_text=explain(code, detail),
            common_addr=common_addr,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )

    def _from_view(self, index, hx, view: AsduView, disposition, code, detail, ns, nr) -> FrameVerdict:
        reason = explain(code, detail) if code else ""
        ioa = view.objects[0].ioa if view.objects else None
        return FrameVerdict(
            index=index,
            kind="I",
            disposition=disposition,
            summary=reason or view.type_name,
            reason_code=code,
            reason_text=reason,
            type_id=view.type_id,
            type_name=view.type_name,
            cot=view.cot,
            cot_name=view.cot_name,
            common_addr=view.common_addr,
            ioa=ioa,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )
