const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;

const SAMPLE = "68 0E 00 00 00 00 01 01 03 00 0B 00 F3 03 00 01";
const PG_HALF_REASON = "PG_JRN_13_HALF";

function readDetail(payload) {
  if (!payload) return "请求失败";
  if (typeof payload.detail === "string") return payload.detail;
  if (payload.detail && typeof payload.detail === "object" && payload.detail.message) {
    return `${payload.detail.code || "错误"}：${payload.detail.message}`;
  }
  return "请求格式不对";
}

function jsonArrayLen(text) {
  try {
    const value = JSON.parse(text || "[]");
    return Array.isArray(value) ? value.length : 0;
  } catch (err) {
    return 0;
  }
}

createApp({
  setup() {
    const token = ref(sessionStorage.getItem("pulsegrid.token") || "");
    const badge = ref("grid01");
    const pin = ref("grid01");
    const me = ref(null);
    const stations = ref([]);
    const inbox = ref([]);
    const telemetry = ref([]);
    const quarantine = ref([]);
    const links = ref([]);
    const frames = ref([]);
    const journal = ref(null);
    const pgResult = ref(null);
    const batchNo = ref("");
    const hexBody = ref("");
    const note = ref("");
    const selected = ref("");
    const clock = ref("");
    const error = ref("");
    const busy = ref(false);
    let timer = 0;
    let refreshTimer = 0;

    const signedIn = computed(() => Boolean(token.value && me.value));
    const selectedBay = computed(() => {
      for (const station of stations.value) {
        for (const bay of station.bays) {
          if (bay.code === selected.value) return { station, bay };
        }
      }
      return null;
    });
    const visibleTelemetry = computed(() => {
      const bay = selected.value;
      if (!bay) return telemetry.value;
      return telemetry.value.filter((row) => row.bay_code === bay);
    });
    const visibleQuarantine = computed(() => quarantine.value);
    const linkHint = computed(() => {
      const found = selectedBay.value;
      if (!found) return "未选间隔时，启动帧记到链路广播";
      return `当前公共地址 ${found.station.common_addr} · ${found.station.link_phase}`;
    });
    const boardSummary = computed(() => (journal.value ? journal.value.summary : null));
    const suiteClass = computed(() => {
      const summary = boardSummary.value;
      if (!summary) return "suite-unknown";
      return summary.suite_complete ? "suite-ok" : "suite-bad";
    });
    const suiteText = computed(() => {
      const summary = boardSummary.value;
      if (!summary) return "口径看板加载中";
      if (summary.suite_complete) return "三面齐套 · 遥测册仅正式完整行";
      return `半写残件已入隔离廊 · 待补齐（半写册脊 ${summary.half_spines} / 待补 ${summary.open_half_residuals}）`;
    });

    function spineStatusText(status) {
      return {
        INTACT: "齐套",
        WRITING: "写入中",
        HALF_ISOLATED: "半写隔离",
        REPAIRED: "已补齐",
      }[status] || status || "—";
    }
    function spineBadgeClass(status) {
      if (status === "INTACT") return "jok";
      if (status === "REPAIRED") return "jok";
      if (status === "HALF_ISOLATED" || status === "WRITING") return "jbad";
      return "jmuted";
    }
    function dotClass(status) {
      if (status === "INTACT" || status === "REPAIRED") return "dot-ok";
      if (status === "HALF_ISOLATED" || status === "WRITING") return "dot-bad";
      return "dot-muted";
    }
    function missingCount(missingJson) {
      return jsonArrayLen(missingJson);
    }

    function tick() {
      const now = new Date();
      const pad = (n) => String(n).padStart(2, "0");
      clock.value = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
    }

    async function api(path, options) {
      const headers = Object.assign({ "Content-Type": "application/json" }, (options && options.headers) || {});
      if (token.value) headers.Authorization = `Bearer ${token.value}`;
      const response = await fetch(path, Object.assign({}, options, { headers }));
      const text = await response.text();
      let payload = {};
      if (text) {
        try { payload = JSON.parse(text); } catch (err) { payload = { detail: text }; }
      }
      if (response.status === 401) {
        logout();
        throw new Error(readDetail(payload));
      }
      if (!response.ok) throw new Error(readDetail(payload));
      return payload;
    }

    async function doRefresh() {
      const [yard, box, tel, quar, board, journalBoard] = await Promise.all([
        api("/api/stream/yard"),
        api("/api/stream/inbox"),
        api("/api/ledger/telemetry"),
        api("/api/ledger/quarantine"),
        api("/api/ledger/link-board"),
        api("/api/journal/board"),
      ]);
      stations.value = yard.stations || [];
      inbox.value = box.rows || [];
      telemetry.value = tel.rows || [];
      quarantine.value = quar.rows || [];
      links.value = board.rows || [];
      journal.value = journalBoard;
    }

    // 轮询与动作后的刷新可能重叠；合并在途刷新，避免旧响应乱序覆盖新状态。
    let refreshInFlight = null;
    function refresh() {
      if (refreshInFlight) return refreshInFlight;
      refreshInFlight = doRefresh().finally(() => { refreshInFlight = null; });
      return refreshInFlight;
    }

    async function enter() {
      error.value = "";
      busy.value = true;
      try {
        const session = await api("/api/gate/login", {
          method: "POST",
          body: JSON.stringify({ badge: badge.value.trim(), pin: pin.value }),
        });
        token.value = session.token;
        sessionStorage.setItem("pulsegrid.token", session.token);
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "登录失败";
      } finally {
        busy.value = false;
      }
    }

    function logout() {
      token.value = "";
      me.value = null;
      sessionStorage.removeItem("pulsegrid.token");
    }

    function chooseBay(station, bay) {
      selected.value = selected.value === bay.code ? "" : bay.code;
      if (!note.value.includes("公共地址")) {
        note.value = `公共地址${station.common_addr}`;
      }
    }

    function fillSample() {
      hexBody.value = SAMPLE;
      if (!batchNo.value) batchNo.value = "手输-接地刀";
      const found = selectedBay.value;
      note.value = found ? `公共地址${found.station.common_addr}` : "公共地址11";
    }

    async function fillRepairHex() {
      error.value = "";
      try {
        const sample = await api("/api/journal/complete-hex");
        hexBody.value = sample.hex_body;
        batchNo.value = sample.batch_hint || "pulsegrid-13-补齐";
        note.value = sample.note || "公共地址11";
      } catch (err) {
        error.value = err.message || "取补齐帧失败";
      }
    }

    async function preview() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/preview", {
          method: "POST",
          body: JSON.stringify({ hex_body: hexBody.value, note: note.value }),
        });
        frames.value = result.frames || [];
      } catch (err) {
        error.value = err.message || "预览失败";
      } finally {
        busy.value = false;
      }
    }

    async function ingest() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/ingest", {
          method: "POST",
          body: JSON.stringify({
            batch_no: batchNo.value.trim(),
            hex_body: hexBody.value,
            note: note.value,
          }),
        });
        frames.value = result.frames || [];
        await refresh();
      } catch (err) {
        error.value = err.message || "入册失败";
      } finally {
        busy.value = false;
      }
    }

    async function triggerPg(routes) {
      error.value = "";
      pgResult.value = null;
      busy.value = true;
      try {
        if (routes && routes > 1) {
          pgResult.value = await api("/api/journal/pg-jrn-13/contention", {
            method: "POST",
            body: JSON.stringify({ routes: routes, prefix: `pg13-ui-${Date.now()}` }),
          });
        } else {
          pgResult.value = await api("/api/journal/pg-jrn-13/trigger", {
            method: "POST",
            body: JSON.stringify({ batch_no: "pulsegrid-13" }),
          });
        }
        await refresh();
      } catch (err) {
        error.value = err.message || "PG-JRN-13 半写触发失败";
      } finally {
        busy.value = false;
      }
    }

    async function reconcileNow() {
      error.value = "";
      busy.value = true;
      try {
        const report = await api("/api/journal/reconcile", { method: "POST" });
        pgResult.value = { reconcile: report };
        await refresh();
      } catch (err) {
        error.value = err.message || "对账扫册失败";
      } finally {
        busy.value = false;
      }
    }

    async function repairResidual(row) {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/journal/pg-jrn-13/repair", {
          method: "POST",
          body: JSON.stringify({ lane_id: row.id, source_batch_no: row.batch_no }),
        });
        pgResult.value = result;
        await refresh();
      } catch (err) {
        error.value = err.message || "补齐重发失败";
      } finally {
        busy.value = false;
      }
    }

    async function confirmResidual(row) {
      const defaultBatch = row.repair_batch_no || "";
      const answer = window.prompt(
        "请输入已通过「字节入流 · 入册」完整重发的补齐批次号（确认不会直接晋升残件）：",
        defaultBatch,
      );
      if (answer === null) return;
      const repairBatchNo = answer.trim();
      if (!repairBatchNo) {
        error.value = "补齐批次号不能为空";
        return;
      }
      error.value = "";
      busy.value = true;
      try {
        const confirmation = await api(`/api/journal/quarantine/${row.id}/confirm`, {
          method: "POST",
          body: JSON.stringify({ repair_batch_no: repairBatchNo }),
        });
        pgResult.value = {
          confirmation,
          repair_batch_no: confirmation.repair_batch_no,
          source_batch_no: confirmation.original_batch,
        };
        await refresh();
      } catch (err) {
        error.value = err.message || "补齐确认失败";
      } finally {
        busy.value = false;
      }
    }

    function showRow(row) {
      frames.value = [{
        index: row.frame_index,
        kind: "I",
        disposition: row.reason_code ? "quarantine" : "ledger",
        summary: row.value_text || row.reason_text,
        reason_code: row.reason_code || "",
        reason_text: row.reason_text || "",
        type_name: row.type_name || "",
        cot_name: row.cot_name || "",
        ioa: row.ioa,
        hex_slice: row.hex_slice || "",
        objects: [],
      }];
    }

    onMounted(async () => {
      tick();
      timer = setInterval(tick, 1000);
      refreshTimer = setInterval(() => {
        if (signedIn.value) refresh().catch(() => {});
      }, 5000);
      if (!token.value) return;
      try {
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "";
      }
    });
    onBeforeUnmount(() => {
      clearInterval(timer);
      clearInterval(refreshTimer);
    });

    return {
      badge, pin, me, stations, inbox, telemetry, quarantine, links, frames, journal, pgResult,
      batchNo, hexBody, note, selected, clock, error, busy, signedIn,
      visibleTelemetry, visibleQuarantine, linkHint, selectedBay, boardSummary, suiteClass, suiteText,
      spineStatusText, spineBadgeClass, dotClass, missingCount, PG_HALF_REASON,
      enter, logout, chooseBay, fillSample, fillRepairHex, preview, ingest, showRow,
      triggerPg, reconcileNow, repairResidual, confirmResidual,
    };
  },
  template: `
    <div v-if="!signedIn" class="login-layer">
      <form class="login-card" @submit.prevent="enter">
        <h1>脉冲网远动调度台</h1>
        <p>IEC 60870-5-104 · 工牌进入当班</p>
        <label>工牌<input v-model="badge" autocomplete="username"/></label>
        <label>口令<input v-model="pin" type="password" autocomplete="current-password"/></label>
        <button class="primary" :disabled="busy">进入调度台</button>
        <div class="error">{{ error }}</div>
        <div class="muted">当班工牌 grid01 / grid01（值班员甲 · 青浦变）</div>
      </form>
    </div>
    <div v-else class="console">
      <header class="status">
        <div class="status-top">
          <div class="brand">
            <strong>脉冲网远动调度台</strong>
            <span>{{ me.display }} · {{ me.shift_name }} · {{ me.bay_scope }} · {{ clock }}</span>
          </div>
          <div class="pills">
            <span class="pill">遥测 {{ telemetry.length }}</span>
            <span class="pill">隔离 {{ quarantine.length }}</span>
            <span class="pill">链路 {{ links.length }}</span>
          </div>
          <button @click="logout">交班</button>
        </div>
        <div class="suite-bar" :class="suiteClass">
          <span class="suite-policy">口径锁定 · 乙 B_ISOLATE：半写残件退隔离廊，补齐确认不晋升</span>
          <span class="suite-light">● {{ suiteText }}</span>
          <span class="suite-stat">正式完整 {{ boardSummary ? boardSummary.formal_rows : telemetry.length }}</span>
          <span class="suite-stat">册脊齐 {{ boardSummary ? boardSummary.complete_spines : 0 }}</span>
          <span class="suite-stat">半写册脊 {{ boardSummary ? boardSummary.half_spines : 0 }}</span>
          <span class="suite-stat">待补残件 {{ boardSummary ? boardSummary.open_half_residuals : 0 }}</span>
          <span class="suite-stat">已补齐 {{ boardSummary ? boardSummary.repaired_half_residuals : 0 }}</span>
          <span class="suite-spacer"></span>
          <button class="mini" :disabled="busy" @click="reconcileNow">对账扫册</button>
          <button class="mini" :disabled="busy" @click="triggerPg(2)">并发双发</button>
          <button class="mini primary" :disabled="busy" @click="triggerPg(1)">触发 PG-JRN-13 半写</button>
        </div>
      </header>
      <aside class="bay">
        <h2>间隔树</h2>
        <div v-for="station in stations" :key="station.code">
          <div class="tree-station">{{ station.name }} · 公共地址 {{ station.common_addr }} · {{ station.link_phase }}</div>
          <div v-for="bay in station.bays" :key="bay.code" class="tree-bay" :class="{active: selected===bay.code}" @click="chooseBay(station, bay)">
            {{ bay.name }} · {{ bay.voltage_kv }}kV
            <div v-for="point in bay.points" :key="point.ioa" class="tree-point">{{ point.ioa }} {{ point.name }}</div>
          </div>
        </div>
      </aside>
      <section class="center">
        <div class="pane">
          <h2>帧入册台 · 字节入流</h2>
          <div class="form">
            <div class="rowline">
              <input class="grow" v-model="batchNo" placeholder="批次号"/>
              <button @click="fillSample">填入接地刀样例</button>
            </div>
            <textarea v-model="hexBody" placeholder="68 开头的 104 十六进制"></textarea>
            <input v-model="note" placeholder="备注，可写公共地址11"/>
            <div class="muted">{{ linkHint }}</div>
            <div class="rowline">
              <button :disabled="busy" @click="preview">预览</button>
              <button class="primary" :disabled="busy" @click="ingest">入册</button>
              <button :disabled="busy" @click="fillRepairHex">填入完整补齐帧</button>
            </div>
            <div class="pg-block">
              <div class="pg-title">PG-JRN-13 远动日志半写 · 现场故障稳定复现（乙口径）</div>
              <div class="rowline wrap">
                <button class="mini primary" :disabled="busy" @click="triggerPg(1)">稳定触发半写</button>
                <button class="mini" :disabled="busy" @click="triggerPg(2)">两路并发触发</button>
                <button class="mini" :disabled="busy" @click="reconcileNow">册脊对账</button>
              </div>
              <div v-if="pgResult" class="pg-card">
                <template v-if="pgResult.results">
                  <div class="pg-line"><b>并发争用复现</b>：{{ pgResult.routes }} 路 · 两条残件全部隔离 = {{ pgResult.all_isolated ? '是' : '否' }} · 总耗时 {{ pgResult.elapsed_ms }}ms</div>
                  <div v-for="r in pgResult.results" :key="r.batch_no" class="pg-line">
                    {{ r.batch_no }}：<span :class="r.ok ? 'ok' : 'bad'">{{ r.ok ? r.report.status + ' · 正式零增 · 残件#' + (r.report.residual && r.report.residual.id) : r.error }}</span>
                  </div>
                </template>
                <template v-else-if="pgResult.reconcile">
                  <div class="pg-line"><b>对账扫册完成</b>：扫描入箱 {{ pgResult.reconcile.scanned_inboxes }} · 补建册脊 {{ pgResult.reconcile.created_spines }} · 齐套 {{ pgResult.reconcile.intact }} · 半写 {{ pgResult.reconcile.half }} · 迁入隔离廊残行 {{ pgResult.reconcile.relocated_rows }}</div>
                  <div v-for="d in pgResult.reconcile.details" :key="d.spine_id" class="pg-line muted">
                    {{ d.batch_no }}：缺口 {{ d.missing }} 点，迁出 {{ d.relocated }} 行，廊号 #{{ d.lane_id }}
                  </div>
                </template>
                <template v-else-if="pgResult.confirmation">
                  <div class="pg-line ok"><b>补齐确认完成</b>：{{ pgResult.confirmation.message }}</div>
                  <div class="pg-line muted">原批次 {{ pgResult.source_batch_no || pgResult.confirmation.original_batch }} → 补齐批次 {{ pgResult.repair_batch_no || pgResult.confirmation.repair_batch_no }}；残件未晋升（promoted_rows=0）</div>
                </template>
                <template v-else>
                  <div class="pg-line"><b>{{ pgResult.batch_no }}</b> · {{ pgResult.status }} · 应到明细 {{ pgResult.expected_details }} · 抖动时已写 {{ pgResult.partial_written }} · 隔离后正式行 {{ pgResult.formal_ledger_rows_after }}</div>
                  <div class="pg-line">隔离廊残件 #{{ pgResult.residual && pgResult.residual.id }}（{{ pgResult.residual && pgResult.residual.reason_code }}）· 缺口 {{ pgResult.missing_keys.length }} 测点 · 守卫判定 {{ pgResult.isolate_ms }}ms / 端到端 {{ pgResult.elapsed_ms }}ms（预算 {{ pgResult.budget_ms }}ms）</div>
                  <div class="muted">{{ pgResult.fault_detail }}</div>
                </template>
              </div>
            </div>
            <div class="error">{{ error }}</div>
            <div class="muted">最近入箱 {{ inbox.length }} 批（册脊编号 ↔ 明细基线）</div>
            <div v-for="row in inbox" :key="row.id" class="tree-point inbox-line">
              <span class="jdot" :class="dotClass(row.journal && row.journal.status)"></span>
              <span>{{ row.batch_no }} · {{ row.frame_count }} 帧 · {{ row.note }}</span>
              <span v-if="row.journal" class="jbadge" :class="spineBadgeClass(row.journal.status)">{{ spineStatusText(row.journal.status) }}</span>
            </div>
            <div class="journal-spines">
              <div class="muted journal-head">册脊对账 · 最近 {{ (journal && journal.spines || []).slice(0, 8).length }} 条</div>
              <div v-for="sp in (journal && journal.spines || []).slice(0, 8)" :key="sp.id" class="journal-line">
                <span class="jdot" :class="dotClass(sp.status)"></span>
                <span class="grow">{{ sp.batch_no }}</span>
                <span class="muted">{{ sp.expected_details }} 基线 / 正式 {{ sp.formal_rows }}</span>
                <span class="jbadge" :class="spineBadgeClass(sp.status)">{{ spineStatusText(sp.status) }}</span>
              </div>
            </div>
          </div>
        </div>
        <div class="pane">
          <h2>即时译码</h2>
          <div class="decode">
            <div v-if="!frames.length" class="empty">预览或入册后，帧裁决显示在这里。PG-JRN-13 半写的收口结果见左侧「PG-JRN-13」卡片与隔离廊。</div>
            <article v-for="frame in frames" :key="frame.index" class="frame">
              <div :class="frame.disposition === 'quarantine' ? 'bad' : (frame.disposition === 'link' ? 'linkish' : 'ok')">
                #{{ frame.index }} {{ frame.kind }} · {{ frame.disposition === 'ledger' ? '入册' : (frame.disposition === 'link' ? '链路' : '隔离') }}
              </div>
              <div>{{ frame.summary }}</div>
              <div class="muted" v-if="frame.type_name">{{ frame.type_name }} · {{ frame.cot_name }} · IOA {{ frame.ioa }}</div>
              <div class="bad" v-if="frame.reason_text">{{ frame.reason_text }}</div>
              <div class="hex" v-if="frame.hex_slice">{{ frame.hex_slice }}</div>
            </article>
          </div>
        </div>
      </section>
      <section class="dock">
        <div class="dock-col">
          <h2>遥测册 · 正式完整</h2>
          <table>
            <thead><tr><th>间隔</th><th>点号</th><th>值</th><th>品质</th><th>齐套</th><th>原因</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleTelemetry" :key="row.id" @click="showRow(row)">
                <td>{{ row.bay_code }}</td>
                <td>{{ row.ioa }}</td>
                <td>{{ row.value_text }}</td>
                <td>{{ row.quality }}</td>
                <td class="ok">✓ 完整</td>
                <td>{{ row.cot_name }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleTelemetry.length" class="empty">这一侧还没有通过完整性闸门的正式入册值。</div>
        </div>
        <div class="dock-col">
          <h2>隔离廊 · 残件待补</h2>
          <table>
            <thead><tr><th>批次</th><th>原因</th><th>说明</th><th>状态</th><th>补齐处置</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleQuarantine" :key="row.id" @click="showRow(row)">
                <td>{{ row.batch_no }}</td>
                <td class="bad">{{ row.reason_code }}</td>
                <td>{{ row.reason_text }}</td>
                <td>
                  <span v-if="row.reason_code === PG_HALF_REASON" class="jbadge" :class="row.lane_status === 'OPEN' ? 'jbad' : 'jok'">
                    {{ row.lane_status === 'OPEN' ? '待补齐·缺' + missingCount(row.missing_json) : '已补齐' }}
                  </span>
                  <span v-else class="muted">常规拒收</span>
                </td>
                <td @click.stop>
                  <template v-if="row.reason_code === PG_HALF_REASON && row.lane_status === 'OPEN'">
                    <button class="mini primary" :disabled="busy" @click="repairResidual(row)">补齐重发</button>
                    <button class="mini" :disabled="busy" @click="confirmResidual(row)">确认补齐</button>
                  </template>
                  <span v-else-if="row.reason_code === PG_HALF_REASON" class="muted">{{ row.repair_batch_no || '已闭环' }}</span>
                </td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleQuarantine.length" class="empty">隔离廊是空的。</div>
        </div>
        <div class="dock-col">
          <h2>链路窗</h2>
          <table>
            <thead><tr><th>对端</th><th>相位</th><th>待收</th><th>积压</th></tr></thead>
            <tbody>
              <tr v-for="row in links" :key="row.common_addr">
                <td>{{ row.peer_name }}</td>
                <td>{{ row.phase }}</td>
                <td>{{ row.expected_ns }}</td>
                <td>{{ row.unacked }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  `,
}).mount("#app");
