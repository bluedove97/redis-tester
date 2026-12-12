"use strict";
// 비밀번호를 포함한 연결 정보는 이 페이지의 메모리에만 있으며 localStorage/sessionStorage에 저장하지 않는다.

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const form = $("#conn-form");

const state = {
  testedConn: null,     // 마지막으로 연결 테스트에 성공한 설정(JSON 문자열)
  runId: null,
  es: null,
  lastRun: null,
  lastVerification: null,
  missingOffset: 0,
  missingLoadedFor: null,
  prefixPoll: null,
};
const PAGE = 100;
const TERMINAL = new Set(["completed", "stopped", "failed"]);

// ---------------------------------------------------------------- utils
const fmtNum = (n) => (n === null || n === undefined ? "-" : Number(n).toLocaleString("ko-KR"));
function fmtDur(sec) {
  if (sec === null || sec === undefined) return "-";
  sec = Math.max(0, Math.round(sec));
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
  return h ? `${h}시간 ${m}분 ${s}초` : m ? `${m}분 ${s}초` : `${s}초`;
}
const fmtTime = (iso) => (iso ? new Date(iso).toLocaleTimeString("ko-KR", { hour12: false }) : "-");
const setText = (id, v) => { $(id).textContent = v; };

async function api(method, url, body) {
  const res = await fetch(url, {
    method,
    headers: body ? { "Content-Type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  let data = null;
  try { data = await res.json(); } catch { /* empty */ }
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    if (data && data.detail) {
      msg = Array.isArray(data.detail)
        ? data.detail.map((d) => `${(d.loc || []).slice(1).join(".")}: ${d.msg}`).join("\n")
        : data.detail;
    }
    throw new Error(msg);
  }
  return data;
}

// ---------------------------------------------------------------- 연결 폼
function addNodeRow(listId, host = "", port = "") {
  const list = document.getElementById(listId);
  const row = document.createElement("div");
  row.className = "node-row";
  row.innerHTML = `<input class="n-host" placeholder="host"><input class="n-port" type="number" min="1" max="65535"><button type="button" class="btn small" title="삭제">✕</button>`;
  $(".n-host", row).value = host;
  $(".n-port", row).value = port || list.dataset.defaultPort || "";
  $("button", row).addEventListener("click", () => {
    if ($$(".node-row", list).length > 1) { row.remove(); onConnChanged(); }
  });
  list.appendChild(row);
}
$$("[data-add-node]").forEach((btn) => {
  const list = document.getElementById(btn.dataset.addNode);
  list.dataset.defaultPort = btn.dataset.defaultPort;
  addNodeRow(btn.dataset.addNode);
  btn.addEventListener("click", () => { addNodeRow(btn.dataset.addNode); onConnChanged(); });
});

const currentMode = () => $("input[name=mode]:checked", form).value;
function showModePanels() {
  const mode = currentMode();
  $$(".mode-panel").forEach((p) => { p.hidden = p.dataset.mode !== mode; });
}
$$("input[name=mode]").forEach((r) => r.addEventListener("change", () => { showModePanels(); onConnChanged(); }));

function readNodes(listId) {
  return $$(`#${listId} .node-row`)
    .map((r) => ({ host: $(".n-host", r).value.trim(), port: Number($(".n-port", r).value) }))
    .filter((n) => n.host);
}

// 모드별로 필요한 필드만 담는다(다른 모드의 값이 섞여 전달되지 않도록).
function buildConnection() {
  const f = form.elements;
  const common = {
    username: f.username.value.trim() || null,
    password: f.password.value || null,
    connect_timeout: Number(f.connect_timeout.value) || 3,
    socket_timeout: Number(f.socket_timeout.value) || 3,
    tls: {
      enabled: f.tls_enabled.checked,
      verify_cert: f.tls_verify.checked,
      check_hostname: f.tls_hostname.checked,
      ca_cert_pem: f.tls_ca.value.trim() || null,
    },
  };
  const mode = currentMode();
  if (mode === "standalone") {
    return { mode, host: f.sa_host.value.trim(), port: Number(f.sa_port.value), db: Number(f.sa_db.value) || 0, ...common };
  }
  if (mode === "sentinel") {
    return {
      mode, sentinels: readNodes("sentinel-nodes"), master_name: f.se_master.value.trim(),
      db: Number(f.se_db.value) || 0,
      sentinel_username: f.se_user.value.trim() || null, sentinel_password: f.se_pass.value || null, ...common,
    };
  }
  return { mode, nodes: readNodes("cluster-nodes"), ...common };
}

function onConnChanged() {
  if (state.testedConn && JSON.stringify(buildConnection()) !== state.testedConn) {
    state.testedConn = null;
    setSettingsEnabled(false);
    const st = $("#conn-status");
    st.className = "status-line";
    st.textContent = "연결 설정이 변경되었습니다. 다시 연결 테스트를 실행하세요.";
  }
}
form.addEventListener("input", onConnChanged);

function setSettingsEnabled(on) {
  $("#settings-fieldset").disabled = !on;
  $("#settings-lock").hidden = on;
}

$("#btn-conn-test").addEventListener("click", async () => {
  const btn = $("#btn-conn-test"), st = $("#conn-status"), det = $("#conn-details");
  const conn = buildConnection();
  btn.disabled = true;
  st.className = "status-line";
  st.textContent = "연결 확인 중…";
  det.hidden = true;
  try {
    const r = await api("POST", "/api/connections/test", { connection: conn });
    if (r.ok) {
      state.testedConn = JSON.stringify(conn);
      st.className = "status-line ok";
      st.textContent = `✔ ${r.message} (Redis ${r.server_version || "?"}, PING ${r.latency_ms}ms)`;
      det.textContent = JSON.stringify(r.details, null, 2);
      det.hidden = false;
      setSettingsEnabled(true);
    } else {
      state.testedConn = null;
      st.className = "status-line bad";
      st.textContent = `✖ [${r.error_code}] ${r.message}`;
      setSettingsEnabled(false);
    }
  } catch (e) {
    st.className = "status-line bad";
    st.textContent = `✖ ${e.message}`;
    setSettingsEnabled(false);
  } finally {
    btn.disabled = false;
  }
});

// ---------------------------------------------------------------- 입력 설정
function buildSettings() {
  const fs = $("#settings-fieldset");
  const v = (n) => fs.querySelector(`[name=${n}]`);
  const num = (n) => Number(v(n).value);
  return {
    tps: num("tps"),
    total_count: num("total_count"),
    key_prefix: v("key_prefix").value.trim(),
    sequence_width: num("sequence_width"),
    value_padding_bytes: num("value_padding_bytes") || 0,
    ttl_seconds: v("ttl_seconds").value ? num("ttl_seconds") : null,
    batch_max: num("batch_max"),
    max_retries: num("max_retries"),
    max_in_flight: num("max_in_flight"),
    retry_backoff_ms: num("retry_backoff_ms"),
    catch_up: v("catch_up").checked,
  };
}
function updateKeyPreview() {
  const s = buildSettings();
  const w = Math.min(20, Math.max(6, s.sequence_width || 12));
  setText("#key-preview", `${s.key_prefix || "?"}:<run_id>:${"1".padStart(w, "0")}`);
}
$("#settings-fieldset").addEventListener("input", updateKeyPreview);
updateKeyPreview();

$("#btn-start").addEventListener("click", async () => {
  if (!state.testedConn) return;
  const btn = $("#btn-start");
  btn.disabled = true;
  try {
    const run = await api("POST", "/api/runs", { connection: JSON.parse(state.testedConn), settings: buildSettings() });
    await refreshRuns(run.run_id);
    selectRun(run.run_id);
  } catch (e) {
    alert(`입력 시작 실패:\n${e.message}`);
  } finally {
    btn.disabled = false;
  }
});

// ---------------------------------------------------------------- 실행 목록 / SSE
async function refreshRuns(selectId) {
  const runs = await api("GET", "/api/runs");
  const sel = $("#run-select");
  const keep = selectId || sel.value;
  sel.innerHTML = '<option value="">(실행 선택)</option>';
  for (const r of runs) {
    const o = document.createElement("option");
    o.value = r.run_id;
    o.textContent = `${r.run_id} · ${r.settings.key_prefix} · ${r.status} · ${fmtNum(r.succeeded)}/${fmtNum(r.total_count)}`;
    sel.appendChild(o);
  }
  if (keep && runs.some((r) => r.run_id === keep)) sel.value = keep;
  return runs;
}
$("#btn-refresh-runs").addEventListener("click", () => refreshRuns());
$("#run-select").addEventListener("change", (e) => selectRun(e.target.value));

function selectRun(runId) {
  if (state.es) { state.es.close(); state.es = null; }
  state.runId = runId || null;
  state.lastVerification = null;
  state.missingLoadedFor = null;
  state.missingOffset = 0;
  $("#run-view").hidden = !runId;
  $("#verify-view").hidden = true;
  $("#delete-view").hidden = true;
  $("#btn-delete-run").disabled = true;
  $("#verify-fieldset").disabled = true;
  const badge = $("#sse-status");
  if (!runId) { badge.className = "badge muted"; badge.textContent = "미연결"; return; }
  $("#run-select").value = runId;
  const es = new EventSource(`/api/runs/${encodeURIComponent(runId)}/events`);
  state.es = es;
  es.addEventListener("open", () => { badge.className = "badge live"; badge.textContent = "실시간 수신 중"; });
  es.addEventListener("error", () => { badge.className = "badge muted"; badge.textContent = "재연결 중…"; });
  es.addEventListener("gone", () => { es.close(); badge.textContent = "실행 정보 없음"; });
  es.addEventListener("progress", (ev) => {
    const data = JSON.parse(ev.data);
    renderRun(data.run);
    renderVerification(data.verification || null);
    renderDeletion(data.deletion || null);
  });
}

function setBadge(el, status) { el.className = `badge ${status}`; el.textContent = status; }

function renderRun(r) {
  const prev = state.lastRun;
  state.lastRun = r;
  setText("#r-run-id", r.run_id);
  setBadge($("#r-status"), r.status);
  const c = r.connection;
  setText("#r-conn", `${c.mode} · ${c.endpoint || (c.sentinels || c.nodes || []).join(", ")}${c.master_name ? " · " + c.master_name : ""} · prefix ${r.settings.key_prefix}`);
  const pct = Math.min(100, r.progress_pct);
  $("#r-bar").style.width = `${pct}%`;
  setText("#r-pct", `${pct.toFixed(1)}%  (전송 ${fmtNum(r.attempted)} / ${fmtNum(r.total_count)})`);
  setText("#r-target-tps", fmtNum(r.target_tps));
  setText("#r-cur-tps", fmtNum(Math.round(r.current_tps)));
  setText("#r-ok-tps", fmtNum(Math.round(r.success_tps)));
  setText("#r-inflight", fmtNum(r.in_flight));
  setText("#r-dropped", fmtNum(r.dropped));
  setText("#r-avg-tps", fmtNum(Math.round(r.average_tps)));
  setText("#r-total", fmtNum(r.total_count));
  setText("#r-succ", fmtNum(r.succeeded));
  setText("#r-fail", fmtNum(r.failed));
  setText("#r-remaining", fmtNum(r.remaining));
  setText("#r-elapsed", fmtDur(r.elapsed_s));
  setText("#r-eta", r.status === "running" ? fmtDur(r.eta_s) : "-");
  setText("#r-last-seq", fmtNum(r.last_attempted_seq));
  setText("#r-last-ok", fmtNum(r.last_success_seq));
  setText("#r-retry", `${fmtNum(r.retry_count)} / ${fmtNum(r.error_count)}`);
  $("#r-below").hidden = !r.below_target;
  const err = $("#r-error");
  err.hidden = !r.last_error;
  err.textContent = r.last_error ? `최근 오류 (${fmtTime(r.last_error_at)}): ${r.last_error}` : "";
  const fr = r.failed_ranges.map(([a, b]) => (a === b ? `${a}` : `${a}-${b}`)).join(", ");
  setText("#r-failed-ranges", r.failed ? `실패 sequence 구간(${fmtNum(r.failed_range_count)}개): ${fr}${r.failed_range_count > r.failed_ranges.length ? " …" : ""}` : "");

  const terminal = TERMINAL.has(r.status);
  $("#btn-stop").disabled = terminal || r.status === "stopping";
  $("#btn-stop").textContent = r.status === "stopping" ? "중단 처리 중…" : "입력 중단";
  const vBusy = r.verification_status && !TERMINAL.has(r.verification_status);
  const dBusy = r.deletion_status && !TERMINAL.has(r.deletion_status);
  $("#verify-fieldset").disabled = !terminal || dBusy;
  $("#btn-verify").disabled = !!vBusy;
  $("#btn-verify-stop").disabled = !vBusy;
  $("#btn-delete-run").disabled = !terminal || vBusy || dBusy;
  if (!prev || prev.status !== r.status) refreshRuns(r.run_id).catch(() => {});
}

$("#btn-stop").addEventListener("click", async () => {
  if (!state.runId) return;
  try { await api("POST", `/api/runs/${state.runId}/stop`); } catch (e) { alert(e.message); }
});

// ---------------------------------------------------------------- 검증
$("#btn-verify").addEventListener("click", async () => {
  const fs = $("#verify-fieldset");
  const v = (n) => fs.querySelector(`[name=${n}]`);
  const body = {
    wait_seconds: Number(v("wait_seconds").value) || 0,
    scope: v("scope").value,
    batch_size: Number(v("batch_size").value),
    max_keys_per_sec: Number(v("max_keys_per_sec").value),
    check_values: v("check_values").checked,
  };
  state.missingLoadedFor = null;
  state.missingOffset = 0;
  try { await api("POST", `/api/runs/${state.runId}/verify`, body); } catch (e) { alert(`검증 시작 실패:\n${e.message}`); }
});
$("#btn-verify-stop").addEventListener("click", async () => {
  try { await api("POST", `/api/runs/${state.runId}/verification/stop`); } catch (e) { alert(e.message); }
});

function renderVerification(v) {
  state.lastVerification = v;
  $("#verify-view").hidden = !v;
  if (!v) return;
  setBadge($("#v-status"), v.status);
  setText("#v-range", `검사 범위: sequence ${fmtNum(v.range_start)} ~ ${fmtNum(v.range_end)}`);
  $("#v-bar").style.width = `${v.progress_pct}%`;
  setText("#v-pct", `${v.progress_pct.toFixed(1)}%  (${fmtNum(v.checked)} / ${fmtNum(v.total_to_check)})`);
  setText("#v-total", fmtNum(v.total_to_check));
  setText("#v-present", fmtNum(v.present));
  setText("#v-missing", fmtNum(v.missing));
  setText("#v-loss", `${v.loss_rate_pct.toFixed(4)}%`);
  setText("#v-ack-missing", fmtNum(v.missing_after_ack));
  setText("#v-ack-loss", `${v.ack_loss_rate_pct.toFixed(4)}%`);
  setText("#v-wf", fmtNum(v.missing_write_failed));
  setText("#v-na", fmtNum(v.missing_not_attempted));
  setText("#v-pwf", fmtNum(v.present_but_write_failed));
  setText("#v-mismatch", fmtNum(v.mismatched));
  setText("#v-unknown", fmtNum(v.unknown));
  setText("#v-times", `${fmtTime(v.started_at)} ~ ${fmtTime(v.finished_at)}`);
  setText("#v-note", v.note);
  const err = $("#v-error");
  err.hidden = !v.last_error;
  err.textContent = v.last_error ? `최근 오류: ${v.last_error}` : "";

  const ranges = v.missing_ranges.map(([a, b]) => (a === b ? `${a}` : `${a}-${b}`)).join(", ");
  setText("#v-missing-ranges", v.missing ? `누락 구간 ${fmtNum(v.missing_range_count)}개: ${ranges}${v.missing_range_count > v.missing_ranges.length ? " …" : ""}` : "");
  $("#v-missing-box").hidden = !v.missing;
  $("#v-csv").href = `/api/runs/${encodeURIComponent(v.run_id)}/verification/missing.csv`;

  const tb = $("#v-mismatch-rows");
  tb.replaceChildren(...v.mismatch_samples.map((m) => row([m.sequence, m.reason])));
  $("#v-mismatch-box").hidden = !v.mismatch_samples.length;

  const key = `${v.run_id}|${v.created_at}|${v.status}`;
  if (TERMINAL.has(v.status) && v.missing && state.missingLoadedFor !== key) {
    state.missingLoadedFor = key;
    loadMissing(0);
  }
}

function row(cells) {
  const tr = document.createElement("tr");
  for (const c of cells) { const td = document.createElement("td"); td.textContent = c; tr.appendChild(td); }
  return tr;
}

async function loadMissing(offset) {
  if (!state.runId) return;
  try {
    const p = await api("GET", `/api/runs/${state.runId}/verification/missing?offset=${offset}&limit=${PAGE}`);
    state.missingOffset = p.offset;
    $("#v-missing-rows").replaceChildren(...p.sequences.map((s, i) => row([s, p.keys[i]])));
    const end = Math.min(p.total, p.offset + p.sequences.length);
    setText("#v-page-info", `${fmtNum(p.total ? p.offset + 1 : 0)}–${fmtNum(end)} / ${fmtNum(p.total)}`);
    $("#btn-miss-prev").disabled = p.offset <= 0;
    $("#btn-miss-next").disabled = end >= p.total;
  } catch (e) { setText("#v-page-info", e.message); }
}
$("#btn-miss-prev").addEventListener("click", () => loadMissing(Math.max(0, state.missingOffset - PAGE)));
$("#btn-miss-next").addEventListener("click", () => loadMissing(state.missingOffset + PAGE));

// ---------------------------------------------------------------- 삭제
const dialog = $("#confirm-dialog");
function confirmDelete({ title, info, expect, prompt }) {
  setText("#cd-title", title);
  const dl = $("#cd-info");
  dl.replaceChildren();
  for (const [k, v] of info) {
    const dt = document.createElement("dt"); dt.textContent = k;
    const dd = document.createElement("dd"); dd.textContent = v ?? "-";
    dl.append(dt, dd);
  }
  setText("#cd-prompt", prompt);
  const input = $("#cd-input"), ok = $("#cd-ok");
  input.value = "";
  ok.disabled = true;
  input.oninput = () => { ok.disabled = input.value.trim() !== expect; };
  dialog.returnValue = "";
  dialog.showModal();
  input.focus();
  return new Promise((resolve) => {
    dialog.addEventListener("close", () => resolve(dialog.returnValue === "ok" ? input.value.trim() : null), { once: true });
  });
}

$("#btn-delete-run").addEventListener("click", async () => {
  if (!state.runId) return;
  try {
    const p = await api("GET", `/api/runs/${state.runId}/delete/preview`);
    const c = p.connection;
    const confirmText = await confirmDelete({
      title: "선택한 실행의 테스트 데이터 삭제",
      info: [
        ["연결", `${c.mode} · ${c.endpoint || (c.sentinels || c.nodes || []).join(", ")}`],
        ["Key prefix", p.key_prefix],
        ["run_id", p.run_id],
        ["SCAN 패턴", p.pattern],
        ["삭제 키 형식", p.key_regex],
        ["예상 범위", p.first_key ? `${p.first_key}\n~ ${p.last_key}` : "(기록된 키 없음)"],
        ["예상 최대 건수", fmtNum(p.expected_max_keys)],
      ],
      expect: p.run_id,
      prompt: "확인을 위해 run_id를 입력하세요",
    });
    if (!confirmText) return;
    await api("POST", `/api/runs/${state.runId}/delete`, { confirm_run_id: confirmText });
  } catch (e) { alert(`삭제 실패:\n${e.message}`); }
});

function renderDeletion(d, viewSel = "#delete-view") {
  const view = $(viewSel);
  if (viewSel === "#delete-view") {
    view.hidden = !d;
    $("#btn-delete-stop").hidden = !d || TERMINAL.has(d.status);
    if (d) $("#btn-delete-stop").dataset.jobId = d.job_id;
  }
  if (!d) return;
  setBadge($("#d-status"), d.status);
  setText("#d-pattern", d.pattern);
  setText("#d-scanned", fmtNum(d.scanned));
  setText("#d-matched", fmtNum(d.matched));
  setText("#d-deleted", fmtNum(d.deleted));
  setText("#d-foreign", fmtNum(d.skipped_foreign));
  setText("#d-errors", fmtNum(d.errors));
  setText("#d-cmd", `${d.delete_command} / ${d.passes}회`);
  const err = $("#d-error");
  err.hidden = !d.last_error;
  err.textContent = d.last_error || "";
}
$("#btn-delete-stop").addEventListener("click", async (e) => {
  const id = e.target.dataset.jobId;
  if (id) { try { await api("POST", `/api/deletions/${id}/stop`); } catch (err) { alert(err.message); } }
});

$("#btn-delete-prefix").addEventListener("click", async () => {
  if (!state.testedConn) { alert("먼저 1번에서 연결 테스트에 성공해야 합니다."); return; }
  const prefix = $("#prefix-del-input").value.trim();
  try {
    const p = await api("POST", "/api/deletions/prefix/preview", { key_prefix: prefix });
    const conn = JSON.parse(state.testedConn);
    const confirmText = await confirmDelete({
      title: "Prefix 전체 테스트 데이터 삭제",
      info: [
        ["연결", `${conn.mode} · ${conn.host ? conn.host + ":" + conn.port : (conn.sentinels || conn.nodes || []).map((n) => `${n.host}:${n.port}`).join(", ")}`],
        ["Key prefix", p.key_prefix],
        ["SCAN 패턴", p.pattern],
        ["삭제 키 형식", p.key_regex],
        ["범위", "이 prefix로 생성된 모든 실행(run_id)의 데이터"],
      ],
      expect: p.key_prefix,
      prompt: "확인을 위해 prefix를 입력하세요",
    });
    if (!confirmText) return;
    const job = await api("POST", "/api/deletions/prefix", { connection: conn, key_prefix: prefix, confirm_text: confirmText });
    pollPrefixDeletion(job.job_id);
  } catch (e) { alert(`삭제 실패:\n${e.message}`); }
});

function pollPrefixDeletion(jobId) {
  clearInterval(state.prefixPoll);
  const out = $("#prefix-delete-view");
  const tick = async () => {
    try {
      const d = await api("GET", `/api/deletions/${jobId}`);
      out.innerHTML = "";
      const line = document.createElement("div");
      line.textContent = `[${d.status}] ${d.pattern} · SCAN ${fmtNum(d.scanned)} · 대상 ${fmtNum(d.matched)} · 삭제 ${fmtNum(d.deleted)} · 제외 ${fmtNum(d.skipped_foreign)} · 오류 ${fmtNum(d.errors)} (${d.delete_command})${d.last_error ? " · " + d.last_error : ""}`;
      out.appendChild(line);
      if (!TERMINAL.has(d.status)) {
        const stop = document.createElement("button");
        stop.className = "btn small"; stop.type = "button"; stop.textContent = "삭제 중단";
        stop.onclick = () => api("POST", `/api/deletions/${jobId}/stop`).catch((e) => alert(e.message));
        out.appendChild(stop);
      } else {
        clearInterval(state.prefixPoll);
      }
    } catch (e) { out.textContent = e.message; clearInterval(state.prefixPoll); }
  };
  tick();
  state.prefixPoll = setInterval(tick, 500);
}

// ---------------------------------------------------------------- 초기화
showModePanels();
refreshRuns().then((runs) => {
  const active = runs.find((r) => !TERMINAL.has(r.status)) || runs[0];
  if (active) selectRun(active.run_id);
}).catch(() => {});
