"""本地文件库。表：duty_ops、apdu_inbox、telemetry_ledger、quarantine_lane、
link_counters、type_catalog、journal_spine、journal_baseline。

PG-JRN-13（远动日志半写）口径为乙路径：册脊 journal_spine 与测点明细基线
journal_baseline 先落盘可对照；半写残件退入 quarantine_lane，正式表
telemetry_ledger 只允许完整正式行。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pulsegrid.security.pin_seal import seal_pin

SCHEMA = """
CREATE TABLE IF NOT EXISTS duty_ops (
    badge TEXT PRIMARY KEY,
    display TEXT NOT NULL,
    pin_hash TEXT NOT NULL,
    shift_name TEXT NOT NULL,
    bay_scope TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS apdu_inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no TEXT NOT NULL,
    hex_body TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL,
    frame_count INTEGER NOT NULL,
    operator_badge TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS telemetry_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    type_id INTEGER NOT NULL,
    type_name TEXT NOT NULL,
    cot INTEGER NOT NULL,
    cot_name TEXT NOT NULL,
    common_addr INTEGER NOT NULL,
    ioa INTEGER NOT NULL,
    value_text TEXT NOT NULL,
    quality TEXT NOT NULL,
    time_tag TEXT NOT NULL,
    ns INTEGER NOT NULL,
    nr INTEGER NOT NULL,
    bay_code TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS quarantine_lane (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    reason_code TEXT NOT NULL,
    reason_text TEXT NOT NULL,
    hex_slice TEXT NOT NULL,
    type_id INTEGER,
    common_addr INTEGER,
    ioa INTEGER,
    recorded_at TEXT NOT NULL,
    spine_id INTEGER,
    lane_status TEXT NOT NULL DEFAULT 'OPEN',
    missing_json TEXT NOT NULL DEFAULT '[]',
    detail_json TEXT NOT NULL DEFAULT '{}',
    repair_batch_no TEXT NOT NULL DEFAULT '',
    confirmed_by TEXT NOT NULL DEFAULT '',
    repaired_at TEXT NOT NULL DEFAULT '',
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS link_counters (
    common_addr INTEGER PRIMARY KEY,
    peer_name TEXT NOT NULL,
    expected_ns INTEGER NOT NULL,
    unacked INTEGER NOT NULL,
    last_nr INTEGER NOT NULL,
    phase TEXT NOT NULL,
    k_max INTEGER NOT NULL,
    w_max INTEGER NOT NULL,
    u_startdt INTEGER NOT NULL,
    u_stopdt INTEGER NOT NULL,
    u_testfr INTEGER NOT NULL,
    s_frames INTEGER NOT NULL,
    i_frames INTEGER NOT NULL,
    holder_badge TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    window_state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS type_catalog (
    type_id INTEGER PRIMARY KEY,
    mnemonic TEXT NOT NULL,
    title_zh TEXT NOT NULL,
    group_name TEXT NOT NULL,
    info_width INTEGER NOT NULL,
    has_time INTEGER NOT NULL,
    direction TEXT NOT NULL,
    formal INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS journal_spine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no TEXT NOT NULL,
    inbox_id INTEGER UNIQUE,
    fault_code TEXT NOT NULL DEFAULT '',
    policy TEXT NOT NULL DEFAULT 'B_ISOLATE',
    origin TEXT NOT NULL DEFAULT 'INGEST',
    expected_frames INTEGER NOT NULL DEFAULT 0,
    expected_details INTEGER NOT NULL DEFAULT 0,
    written_details INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'INTACT',
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS journal_baseline (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    spine_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    type_id INTEGER NOT NULL,
    type_name TEXT NOT NULL DEFAULT '',
    cot INTEGER NOT NULL DEFAULT 0,
    cot_name TEXT NOT NULL DEFAULT '',
    common_addr INTEGER NOT NULL,
    ioa INTEGER NOT NULL,
    bay_code TEXT NOT NULL DEFAULT '',
    point_name TEXT NOT NULL DEFAULT '',
    value_text TEXT NOT NULL DEFAULT '',
    quality TEXT NOT NULL DEFAULT '',
    time_tag TEXT NOT NULL DEFAULT '',
    UNIQUE(batch_no, frame_index, ioa)
);
CREATE INDEX IF NOT EXISTS idx_inbox_batch ON apdu_inbox(batch_no);
CREATE INDEX IF NOT EXISTS idx_tel_bay ON telemetry_ledger(bay_code, common_addr);
CREATE INDEX IF NOT EXISTS idx_tel_batch ON telemetry_ledger(batch_no);
CREATE INDEX IF NOT EXISTS idx_tel_inbox ON telemetry_ledger(inbox_id);
CREATE INDEX IF NOT EXISTS idx_quar_reason ON quarantine_lane(reason_code);
CREATE INDEX IF NOT EXISTS idx_quar_spine ON quarantine_lane(spine_id);
CREATE INDEX IF NOT EXISTS idx_journal_spine_status ON journal_spine(status);
CREATE INDEX IF NOT EXISTS idx_journal_spine_batch ON journal_spine(batch_no);
CREATE INDEX IF NOT EXISTS idx_journal_base_spine ON journal_baseline(spine_id);
"""

# 旧库平滑迁移：隔离廊新增的对账/补齐列。
_QUARANTINE_MIGRATION = (
    ("spine_id", "INTEGER"),
    ("lane_status", "TEXT NOT NULL DEFAULT 'OPEN'"),
    ("missing_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("detail_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("repair_batch_no", "TEXT NOT NULL DEFAULT ''"),
    ("confirmed_by", "TEXT NOT NULL DEFAULT ''"),
    ("repaired_at", "TEXT NOT NULL DEFAULT ''"),
)


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SqliteStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._conn: sqlite3.Connection | None = None
        # 进程内所有库访问串行化：FastAPI 同步端点跑在线程池，
        # 共享一条 sqlite 连接时必须由这把闸保证语句/事务不交错。
        self.gate = threading.RLock()

    def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            # WAL 下 NORMAL 只在检查点落盘 fsync：进程抖动/被杀不丢已提交事务，
            # 显著降低高频半写压测下的提交延迟；防的是进程故障而非掉电。
            conn.execute("PRAGMA synchronous = NORMAL")
        except sqlite3.DatabaseError:
            # 某些挂载文件系统不支持 WAL 共享内存，退回默认回滚日志。
            pass
        self._conn = conn

    def close(self) -> None:
        with self.gate:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("文件库尚未连接")
        return self._conn

    def commit(self) -> None:
        self.conn.commit()

    def ensure_schema(self) -> None:
        with self.gate:
            self.conn.executescript(SCHEMA)
            self._migrate_quarantine()
            self.conn.commit()

    def _migrate_quarantine(self) -> None:
        existing = {row["name"] for row in self.conn.execute("PRAGMA table_info(quarantine_lane)")}
        for column, ddl in _QUARANTINE_MIGRATION:
            if column not in existing:
                self.conn.execute(f"ALTER TABLE quarantine_lane ADD COLUMN {column} {ddl}")

    def _count(self, table: str) -> int:
        allowed = {
            "duty_ops",
            "apdu_inbox",
            "telemetry_ledger",
            "quarantine_lane",
            "link_counters",
            "type_catalog",
            "journal_spine",
            "journal_baseline",
        }
        if table not in allowed:
            raise ValueError("未知表")
        row = self.conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
        return int(row["n"])

    def count_inbox(self) -> int:
        with self.gate:
            return self._count("apdu_inbox")

    def count_telemetry(self) -> int:
        with self.gate:
            return self._count("telemetry_ledger")

    def seed_reference(self, duties: list[dict], type_rows: list[dict], peers: list[dict]) -> None:
        with self.gate:
            if self._count("type_catalog") == 0:
                self.conn.executemany(
                    """
                    INSERT INTO type_catalog (
                        type_id, mnemonic, title_zh, group_name, info_width, has_time, direction, formal
                    ) VALUES (
                        :type_id, :mnemonic, :title_zh, :group_name, :info_width, :has_time, :direction, :formal
                    )
                    """,
                    type_rows,
                )
            if self._count("duty_ops") == 0:
                for item in duties:
                    self.conn.execute(
                        """
                        INSERT INTO duty_ops (badge, display, pin_hash, shift_name, bay_scope)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            item["badge"],
                            item["display"],
                            seal_pin(item["badge"], item["pin"]),
                            item["shift_name"],
                            item["bay_scope"],
                        ),
                    )
            if self._count("link_counters") == 0:
                stamp = utc_stamp()
                for peer in peers:
                    self.save_link(
                        {
                            "common_addr": peer["common_addr"],
                            "peer_name": peer["peer_name"],
                            "expected_ns": 0,
                            "unacked": 0,
                            "last_nr": 0,
                            "phase": peer["phase"],
                            "k_max": peer["k_max"],
                            "w_max": peer["w_max"],
                            "u_startdt": 0,
                            "u_stopdt": 0,
                            "u_testfr": 0,
                            "s_frames": 0,
                            "i_frames": 0,
                            "holder_badge": "",
                            "last_seen": stamp,
                            "window_state": peer["phase"],
                        }
                    )
            self.conn.commit()

    def duty_by_badge(self, badge: str) -> dict | None:
        with self.gate:
            row = self.conn.execute("SELECT * FROM duty_ops WHERE badge = ?", (badge,)).fetchone()
            return dict(row) if row else None

    def list_types(self) -> list[dict]:
        with self.gate:
            return [dict(row) for row in self.conn.execute("SELECT * FROM type_catalog ORDER BY type_id")]

    def list_link_board(self) -> list[dict]:
        with self.gate:
            return [dict(row) for row in self.conn.execute("SELECT * FROM link_counters ORDER BY common_addr")]

    def list_inbox(self, limit: int = 40) -> list[dict]:
        with self.gate:
            rows = self.conn.execute(
                """
                SELECT id, batch_no, hex_body, note, received_at, frame_count, operator_badge
                FROM apdu_inbox ORDER BY id DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def get_inbox(self, inbox_id: int) -> dict | None:
        with self.gate:
            row = self.conn.execute("SELECT * FROM apdu_inbox WHERE id = ?", (inbox_id,)).fetchone()
            return dict(row) if row else None

    def list_telemetry(self, limit: int = 200, bay: str = "") -> list[dict]:
        with self.gate:
            if bay:
                rows = self.conn.execute(
                    "SELECT * FROM telemetry_ledger WHERE bay_code = ? ORDER BY id DESC LIMIT ?",
                    (bay, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM telemetry_ledger ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(row) for row in rows]

    def list_ledger_by_inbox(self, inbox_id: int) -> list[dict]:
        with self.gate:
            rows = self.conn.execute(
                "SELECT * FROM telemetry_ledger WHERE inbox_id = ? ORDER BY frame_index, ioa",
                (inbox_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def delete_ledger_rows(self, ids: list[int]) -> int:
        if not ids:
            return 0
        with self.gate:
            self.conn.executemany("DELETE FROM telemetry_ledger WHERE id = ?", [(i,) for i in ids])
            return len(ids)

    def list_quarantine(self, limit: int = 200) -> list[dict]:
        with self.gate:
            rows = self.conn.execute(
                "SELECT * FROM quarantine_lane ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def get_quarantine(self, lane_id: int) -> dict | None:
        with self.gate:
            row = self.conn.execute("SELECT * FROM quarantine_lane WHERE id = ?", (lane_id,)).fetchone()
            return dict(row) if row else None

    def find_open_lane_by_spine(self, spine_id: int) -> dict | None:
        with self.gate:
            row = self.conn.execute(
                """
                SELECT * FROM quarantine_lane
                WHERE spine_id = ? AND reason_code = ? AND lane_status = 'OPEN'
                ORDER BY id DESC LIMIT 1
                """,
                (spine_id, "PG_JRN_13_HALF"),
            ).fetchone()
            return dict(row) if row else None

    def find_open_half_lane_by_batch(self, batch_no: str) -> dict | None:
        with self.gate:
            row = self.conn.execute(
                """
                SELECT * FROM quarantine_lane
                WHERE batch_no = ? AND reason_code = 'PG_JRN_13_HALF' AND lane_status = 'OPEN'
                ORDER BY id DESC LIMIT 1
                """,
                (batch_no,),
            ).fetchone()
            return dict(row) if row else None

    def insert_inbox(self, batch_no: str, hex_body: str, note: str, frame_count: int, badge: str) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO apdu_inbox (batch_no, hex_body, note, received_at, frame_count, operator_badge)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (batch_no, hex_body, note, utc_stamp(), frame_count, badge),
        )
        return int(cur.lastrowid)

    def insert_telemetry(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO telemetry_ledger (
                inbox_id, batch_no, frame_index, type_id, type_name, cot, cot_name,
                common_addr, ioa, value_text, quality, time_tag, ns, nr, bay_code, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["inbox_id"],
                row["batch_no"],
                row["frame_index"],
                row["type_id"],
                row["type_name"],
                row["cot"],
                row["cot_name"],
                row["common_addr"],
                row["ioa"],
                row["value_text"],
                row["quality"],
                row["time_tag"],
                row["ns"],
                row["nr"],
                row["bay_code"],
                utc_stamp(),
            ),
        )

    def insert_quarantine(self, row: dict) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO quarantine_lane (
                inbox_id, batch_no, frame_index, reason_code, reason_text, hex_slice,
                type_id, common_addr, ioa, recorded_at,
                spine_id, lane_status, missing_json, detail_json, repair_batch_no, confirmed_by, repaired_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["inbox_id"],
                row["batch_no"],
                row["frame_index"],
                row["reason_code"],
                row["reason_text"],
                row["hex_slice"],
                row.get("type_id"),
                row.get("common_addr"),
                row.get("ioa"),
                utc_stamp(),
                row.get("spine_id"),
                row.get("lane_status", "OPEN"),
                row.get("missing_json", "[]"),
                row.get("detail_json", "{}"),
                row.get("repair_batch_no", ""),
                row.get("confirmed_by", ""),
                row.get("repaired_at", ""),
            ),
        )
        return int(cur.lastrowid)

    def update_quarantine_residual(
        self,
        lane_id: int,
        *,
        reason_text: str | None = None,
        missing_json: str | None = None,
        detail_json: str | None = None,
        frame_index: int | None = None,
        type_id: int | None = None,
        common_addr: int | None = None,
        ioa: int | None = None,
    ) -> None:
        sets: list[str] = []
        params: list = []
        for column, value in (
            ("reason_text", reason_text),
            ("missing_json", missing_json),
            ("detail_json", detail_json),
            ("frame_index", frame_index),
            ("type_id", type_id),
            ("common_addr", common_addr),
            ("ioa", ioa),
        ):
            if value is not None:
                sets.append(f"{column} = ?")
                params.append(value)
        if not sets:
            return
        params.append(lane_id)
        with self.gate:
            self.conn.execute(f"UPDATE quarantine_lane SET {', '.join(sets)} WHERE id = ?", params)

    def mark_lane_repaired(self, lane_id: int, repair_batch_no: str, confirmed_by: str) -> None:
        with self.gate:
            self.conn.execute(
                """
                UPDATE quarantine_lane
                SET lane_status = 'REPAIRED', repair_batch_no = ?, confirmed_by = ?, repaired_at = ?
                WHERE id = ?
                """,
                (repair_batch_no, confirmed_by, utc_stamp(), lane_id),
            )

    # ---- 远动日志册脊与明细基线（PG-JRN-13） ----

    def insert_journal_spine(self, row: dict) -> int:
        stamp = utc_stamp()
        cur = self.conn.execute(
            """
            INSERT INTO journal_spine (
                batch_no, inbox_id, fault_code, policy, origin,
                expected_frames, expected_details, written_details, status, note,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["batch_no"],
                row.get("inbox_id"),
                row.get("fault_code", ""),
                row.get("policy", "B_ISOLATE"),
                row.get("origin", "INGEST"),
                int(row.get("expected_frames", 0)),
                int(row.get("expected_details", 0)),
                int(row.get("written_details", 0)),
                row.get("status", "INTACT"),
                row.get("note", "")[:200],
                stamp,
                stamp,
            ),
        )
        return int(cur.lastrowid)

    def insert_journal_baselines(self, rows: list[dict]) -> None:
        if not rows:
            return
        self.conn.executemany(
            """
            INSERT INTO journal_baseline (
                spine_id, batch_no, frame_index, type_id, type_name, cot, cot_name,
                common_addr, ioa, bay_code, point_name, value_text, quality, time_tag
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    row["spine_id"],
                    row["batch_no"],
                    row["frame_index"],
                    row["type_id"],
                    row.get("type_name", ""),
                    row.get("cot", 0),
                    row.get("cot_name", ""),
                    row["common_addr"],
                    row["ioa"],
                    row.get("bay_code", ""),
                    row.get("point_name", ""),
                    row.get("value_text", ""),
                    row.get("quality", ""),
                    row.get("time_tag", ""),
                )
                for row in rows
            ],
        )

    def get_spine(self, spine_id: int) -> dict | None:
        with self.gate:
            row = self.conn.execute("SELECT * FROM journal_spine WHERE id = ?", (spine_id,)).fetchone()
            return dict(row) if row else None

    def get_spine_by_inbox(self, inbox_id: int) -> dict | None:
        with self.gate:
            row = self.conn.execute("SELECT * FROM journal_spine WHERE inbox_id = ?", (inbox_id,)).fetchone()
            return dict(row) if row else None

    def get_latest_spine_by_batch(self, batch_no: str) -> dict | None:
        with self.gate:
            row = self.conn.execute(
                "SELECT * FROM journal_spine WHERE batch_no = ? ORDER BY id DESC LIMIT 1",
                (batch_no,),
            ).fetchone()
            return dict(row) if row else None

    def spine_batch_exists(self, batch_no: str) -> bool:
        with self.gate:
            row = self.conn.execute(
                "SELECT 1 FROM journal_spine WHERE batch_no = ? LIMIT 1", (batch_no,)
            ).fetchone()
            return row is not None

    def list_spines(self, limit: int = 200, status: str = "") -> list[dict]:
        with self.gate:
            if status:
                rows = self.conn.execute(
                    "SELECT * FROM journal_spine WHERE status = ? ORDER BY id DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM journal_spine ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(row) for row in rows]

    def list_baseline(self, spine_id: int) -> list[dict]:
        with self.gate:
            rows = self.conn.execute(
                "SELECT * FROM journal_baseline WHERE spine_id = ? ORDER BY frame_index, ioa",
                (spine_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def update_spine_status(
        self,
        spine_id: int,
        status: str,
        *,
        written_details: int | None = None,
        fault_code: str | None = None,
    ) -> None:
        sets = ["status = ?", "updated_at = ?"]
        params: list = [status, utc_stamp()]
        if written_details is not None:
            sets.append("written_details = ?")
            params.append(int(written_details))
        if fault_code is not None:
            sets.append("fault_code = ?")
            params.append(fault_code)
        params.append(spine_id)
        with self.gate:
            self.conn.execute(f"UPDATE journal_spine SET {', '.join(sets)} WHERE id = ?", params)

    def half_spine_inbox_ids(self) -> set[int]:
        with self.gate:
            rows = self.conn.execute(
                "SELECT inbox_id FROM journal_spine WHERE status = 'HALF_ISOLATED' AND inbox_id IS NOT NULL"
            ).fetchall()
            return {int(row["inbox_id"]) for row in rows}

    def save_link(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO link_counters (
                common_addr, peer_name, expected_ns, unacked, last_nr, phase,
                k_max, w_max, u_startdt, u_stopdt, u_testfr, s_frames, i_frames,
                holder_badge, last_seen, window_state
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(common_addr) DO UPDATE SET
                peer_name = excluded.peer_name,
                expected_ns = excluded.expected_ns,
                unacked = excluded.unacked,
                last_nr = excluded.last_nr,
                phase = excluded.phase,
                k_max = excluded.k_max,
                w_max = excluded.w_max,
                u_startdt = excluded.u_startdt,
                u_stopdt = excluded.u_stopdt,
                u_testfr = excluded.u_testfr,
                s_frames = excluded.s_frames,
                i_frames = excluded.i_frames,
                holder_badge = excluded.holder_badge,
                last_seen = excluded.last_seen,
                window_state = excluded.window_state
            """,
            (
                row["common_addr"],
                row["peer_name"],
                row["expected_ns"],
                row["unacked"],
                row["last_nr"],
                row["phase"],
                row["k_max"],
                row["w_max"],
                row["u_startdt"],
                row["u_stopdt"],
                row["u_testfr"],
                row["s_frames"],
                row["i_frames"],
                row["holder_badge"],
                row["last_seen"],
                row["window_state"],
            ),
        )

    @contextmanager
    def transaction(self):
        # 一把可重入闸把整段读写包成临界区；嵌套调用（同一线程内的
        # 其它 store 方法）不会自锁。
        with self.gate:
            try:
                yield
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise
