# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上当班条，左侧间隔树，中间字节入流和即时译码，底下遥测册、隔离廊、链路窗。

## 一键起

```bash
docker compose up -d --build
```

浏览器 http://127.0.0.1:15123  工牌 `grid01` / 口令 `grid01`

## 本地

```bash
pip install -r requirements.txt
set PULSEGRID_DB=data/pulsegrid.sqlite
set PYTHONPATH=backend
uvicorn pulsegrid.app:app --host 0.0.0.0 --port 15111
pytest -q
python scripts/count_loc.py
```

Linux 上若 pip 受 PEP 668 限制，改用虚拟环境：`python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`，
随后用 `.venv/bin/python -m pytest -q` 与 `.venv/bin/python -m uvicorn ...`。

## PG-JRN-13 远动日志半写（cut13，已武装 · 选定乙口径）

故障编号 `pulsegrid-13` / 现场码 `PG-JRN-13`。选定口径唯一且不混用：

> **乙路径 B_ISOLATE**：半写残件退入隔离廊（`PG_JRN_13_HALF`），补齐确认前正式完整遥测行零增；
> 补齐必须经帧入册台完整重发形成新正式批次，确认只关闭残件、**绝不直接晋升**。
> 日志完整面（册脊 `journal_spine` + 明细基线 `journal_baseline` + 对账）、
> 遥测册（读侧完整性闸门 + `✓ 完整` 列）、齐套展示栏（顶栏红/绿状态）三面同时满足。

稳定复现与验收（真实 HTTP / 真实浏览器，证据见 `reports/`）：

```bash
# 起服务后：
.venv/bin/python scripts/pg_jrn_13_repro.py      # 单次 canonical 复现 + 三面 + 防晋升核对
.venv/bin/python scripts/pg_jrn_13_stress.py --rounds 300 --concurrency 16   # 高频并发压测与延迟预算
.venv/bin/python scripts/ui_verify.py             # Playwright 驱动真实页面并截图到 reports/screenshots/
.venv/bin/python -m pytest -q                     # 19 passed（含 tests/test_cut13_journal_half.py）
```

界面上可直接点顶栏或「帧入册台」里的 **触发 PG-JRN-13 半写 / 两路并发触发 / 对账扫册**，
并在隔离廊残件行点 **补齐重发**（走完整正常入册）或 **确认补齐**（需先在帧入册台完整重发）。

完整口径、HTTP 契约、数据模型与实测数字见 [`PG-JRN-13.md`](PG-JRN-13.md)。
