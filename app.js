/* 지표 사전 — 화면.
 *
 * 이 파일에는 지표 이름도, «무엇을 셀지»도 없다. metrics/ 폴더의 정의서(JSON)를 읽고 그대로 계산한다.
 * 정의서를 고치면 코드를 고치지 않아도 카드가 바뀐다.
 *
 * 정의서 한 장(JSON)에 들어 있는 것
 *   name · purpose · unit · kind("base" 테이블에서 계산 | "derived" 다른 지표로 계산)
 *   elements  분자 · 분모 · 기간 · 거르기 · 제외 · 최소 표본 — 빈 요소가 있으면 카드에 «정의 미완성»이 뜬다
 *   sql       numerator(와 denominator) 열을 돌려주는 SELECT. {month} · {month_start} · {month_end} 를 기준월로 바꿔 돌린다
 *   sources   어느 테이블의 어느 컬럼에서 오는지 (계보)
 *   rejected  버린 정의 — 이름 · SQL · 버린 이유. 같은 달 숫자를 나란히 보여 준다
 *   inputs · formula   derived 일 때: 다른 지표의 id 와 계산식 (예: a / b)
 *
 * DuckDB-WASM 이 브라우저 안에서 parquet 을 읽는다. 실행하는 SQL은 전부 «읽기 전용» 검사를 거친다.
 *
 * 대시보드 탭: 어느 지표를 어느 칸에 둘지는 dashboard.json 에 지표 id 로만 적는다.
 * 대시보드는 SQL을 돌리지 않는다. 지표 카드가 계산해 둔 값(S.series)을 그대로 읽는다.
 */
import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm";

const $ = s => document.querySelector(s);
const esc = v => String(v ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
const MONTHS = Array.from({ length: 12 }, (_, i) => `2025-${String(i + 1).padStart(2, "0")}`);
const S = { db: null, conn: null, loaded: new Set(), schema: null, metrics: [], byId: {}, series: {}, month: "2025-12",
  dash: null, dashError: null, failed: false };

// ── 엔진 ─────────────────────────────────────────────
async function startEngine() {
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  const workerUrl = URL.createObjectURL(new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" }));
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(workerUrl));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  S.db = db;
  S.conn = await db.connect();
}

async function ensureTables(sql) {
  const names = Object.keys(S.schema.tables).filter(t => new RegExp(`\\b${t}\\b`, "i").test(sql));
  for (const t of names) {
    if (S.loaded.has(t)) continue;
    $("#engine").textContent = `테이블 «${t}» 받는 중…`;
    const buf = new Uint8Array(await (await fetch(`data/${t}.parquet`)).arrayBuffer());
    await S.db.registerFileBuffer(`${t}.parquet`, buf);
    await S.conn.query(`CREATE VIEW ${t} AS SELECT * FROM '${t}.parquet'`);
    S.loaded.add(t);
  }
}

const FORBIDDEN = /\b(insert|update|delete|drop|create|alter|attach|detach|copy|pragma|install|load|export|import|call|set)\b/i;
function readOnly(sql) {
  const s = String(sql || "").replace(/--[^\n]*/g, "").trim().replace(/;\s*$/, "").trim();
  if (!s || s.includes(";")) return null;
  if (!/^(select|with)\b/i.test(s)) return null;
  if (FORBIDDEN.test(s.replace(/'[^']*'/g, "''"))) return null;
  return s;
}

function monthParts(m) {
  const [y, mo] = m.split("-").map(Number);
  return { start: `${m}-01`, end: new Date(Date.UTC(y, mo, 0)).toISOString().slice(0, 10) };
}
function fill(sql, m) {
  const { start, end } = monthParts(m);
  return String(sql).replaceAll("{month_start}", start).replaceAll("{month_end}", end).replaceAll("{month}", m);
}

// 정의의 SQL 한 번 = 한 달의 분자(와 분모)
async function runDef(sql, m) {
  const safe = readOnly(fill(sql, m));
  if (!safe) throw new Error("읽기(SELECT · WITH)만 실행합니다. 한 문장만, 바꾸는 명령 없이.");
  await ensureTables(safe);
  const t = await S.conn.query(safe);
  const names = t.schema.fields.map(f => f.name.toLowerCase());
  if (!names.includes("numerator")) throw new Error("SQL이 numerator 열을 돌려주지 않습니다.");
  const r = t.toArray()[0];
  const get = k => { const f = t.schema.fields.find(x => x.name.toLowerCase() === k); return f ? r[f.name] : null; };
  const num = get("numerator"), den = names.includes("denominator") ? get("denominator") : null;
  return { num: num == null ? null : Number(num), den: den == null ? null : Number(den) };
}

// ── 정의서 읽기 · 점검 ───────────────────────────────────
const ELEMENTS = [["numerator", "분자"], ["denominator", "분모"], ["period", "기간"], ["filter", "거르기"], ["exclusion", "제외"]];
const blank = v => v == null || String(v).trim() === "";

function problems(m) {
  if (m.loadError) return [m.loadError];
  const p = [], e = m.elements || {};
  if (blank(m.name)) p.push("지표 이름이 없다");
  if (blank(m.purpose)) p.push("무엇을 재려는지(purpose)가 없다");
  for (const [k, label] of ELEMENTS) if (blank(e[k])) p.push(`${label}가 비어 있다`);
  if (!e.min_sample || blank(e.min_sample.reason)) p.push("최소 표본과 그 이유가 비어 있다");
  if (m.kind === "derived") {
    if (!m.inputs || blank(m.formula)) p.push("계산식(inputs · formula)이 없다");
    else for (const id of Object.values(m.inputs)) if (!S.byId[id]) p.push(`가져다 쓰는 지표 «${id}»가 사전에 없다`);
  } else {
    if (blank(m.sql)) p.push("계산 SQL이 없다");
    if (!(m.sources || []).length) p.push("출처(sources)가 없다");
  }
  const rej = m.rejected || [];
  if (!rej.length) p.push("버린 정의가 없다");
  rej.forEach((r, i) => {
    if (blank(r.name)) p.push(`버린 정의 ${i + 1}의 이름이 없다`);
    if (blank(r.reason)) p.push(`버린 정의 «${r.name || i + 1}»의 이유가 비어 있다`);
    if (m.kind !== "derived" && blank(r.sql)) p.push(`버린 정의 «${r.name || i + 1}»의 SQL이 없다`);
  });
  return p;
}

async function loadMetrics() {
  // 정의서는 자주 고치므로 브라우저 캐시를 쓰지 않는다 (고친 뒤 새로고침하면 바로 반영)
  const names = await (await fetch("metrics/index.json", { cache: "no-store" })).json();
  const out = [];
  for (const n of names) {
    try {
      const j = await (await fetch(`metrics/${encodeURIComponent(n)}`, { cache: "no-store" })).json();
      out.push({ ...j, file: n });
    } catch (err) {
      out.push({ id: n, name: n, file: n, loadError: `정의서 파일을 읽지 못했다: ${err.message}` });
    }
  }
  S.metrics = out;
  S.byId = Object.fromEntries(out.map(m => [m.id, m]));
}

// ── 계산 ─────────────────────────────────────────────
function valueOf(m, num, den) {
  const scale = m.scale ?? (den != null ? 100 : 1);
  if (den != null) return den === 0 ? null : (num / den) * scale;
  return num == null ? null : num * scale;
}
function hidden(m, num, den) {
  const ms = m.elements?.min_sample;
  if (!ms || ms.value == null) return false;
  const basis = ms.applies_to === "numerator" ? num : (den ?? num);
  return basis != null && basis < ms.value;
}
function evalFormula(f, vars) {
  if (!/^[a-z0-9_+\-*/().\s]+$/i.test(f)) throw new Error("계산식에는 변수 · 숫자 · + − × ÷ ( )만 쓸 수 있습니다.");
  const ids = f.match(/[a-z_][a-z0-9_]*/gi) || [];
  for (const id of ids) if (!(id in vars)) throw new Error(`계산식의 «${id}»가 inputs에 없습니다.`);
  const v = Function(...Object.keys(vars), `"use strict"; return (${f});`)(...Object.values(vars));
  return Number.isFinite(v) ? v : null;
}

async function seriesOf(id, stack = []) {
  if (S.series[id]) return S.series[id];
  const m = S.byId[id];
  if (stack.includes(id)) throw new Error(`지표가 서로를 가져다 씁니다: ${[...stack, id].join(" → ")}`);
  const res = { months: {}, rej: [], error: null };
  S.series[id] = res;
  if (m.loadError || problems(m).some(p => /SQL이 없다|계산식|사전에 없다/.test(p))) {
    res.error = "정의서가 완성되지 않아 계산하지 않았습니다.";
    res.done = true;
    return res;
  }
  try {
    if (m.kind === "derived") {
      const inp = {};
      for (const [k, sid] of Object.entries(m.inputs)) inp[k] = await seriesOf(sid, [...stack, id]);
      for (const mo of MONTHS) {
        const vars = {};
        let ok = true;
        for (const [k, s] of Object.entries(inp)) { const v = s.months[mo]?.value; if (v == null) ok = false; vars[k] = v; }
        res.months[mo] = { value: ok ? evalFormula(m.formula, vars) : null, parts: vars };
      }
    } else {
      for (const mo of MONTHS) {
        const { num, den } = await runDef(m.sql, mo);
        res.months[mo] = { num, den, value: hidden(m, num, den) ? null : valueOf(m, num, den), hidden: hidden(m, num, den) };
      }
      for (const r of m.rejected || []) {
        if (blank(r.sql)) continue;
        const row = { name: r.name, months: {} };
        for (const mo of MONTHS) { const { num, den } = await runDef(r.sql, mo); row.months[mo] = valueOf(m, num, den); }
        res.rej.push(row);
      }
    }
  } catch (err) {
    res.error = err.message;
  }
  res.done = true; // 대시보드가 «계산 중»과 «다 됨»을 가르는 표시
  return res;
}

// ── 화면 ─────────────────────────────────────────────
const hasDen = m => Object.values(S.series[m.id]?.months || {}).some(x => x.den != null);
const decimalsOf = m => m.decimals ?? (hasDen(m) ? 1 : 0);
const unitOf = m => m.unit ?? (hasDen(m) ? "%" : "");
function fmt(v, m) {
  if (v == null) return "—";
  const d = decimalsOf(m);
  return v.toLocaleString("ko-KR", { minimumFractionDigits: d, maximumFractionDigits: d });
}

function spark(s) {
  const vals = MONTHS.map(mo => s.months[mo]?.value);
  const nums = vals.filter(v => v != null);
  if (nums.length < 2) return "";
  const lo = Math.min(...nums), hi = Math.max(...nums), w = 120, h = 28;
  const x = i => (i / 11) * (w - 4) + 2, y = v => hi === lo ? h / 2 : h - 3 - ((v - lo) / (hi - lo)) * (h - 6);
  const pts = vals.map((v, i) => v == null ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`).filter(Boolean).join(" ");
  const cur = MONTHS.indexOf(S.month);
  const cv = vals[cur];
  return `<svg class="spark" viewBox="0 0 ${w} ${h}" aria-hidden="true"><polyline points="${pts}"/>${cv == null ? "" : `<circle cx="${x(cur).toFixed(1)}" cy="${y(cv).toFixed(1)}" r="2.6"/>`}</svg>`;
}

function chart(m, s) {
  const lines = [{ name: "채택한 정의", cls: "l0", vals: MONTHS.map(mo => s.months[mo]?.value) },
    ...s.rej.map((r, i) => ({ name: r.name, cls: `l${i + 1}`, vals: MONTHS.map(mo => r.months[mo]) }))];
  if (lines.length < 2) return "";
  const all = lines.flatMap(l => l.vals).filter(v => v != null);
  const hi = Math.max(...all, 0), lo = Math.min(...all, 0);
  const W = 640, H = 190, L = 56, R = 12, T = 12, B = 26;
  const x = i => L + (i / 11) * (W - L - R), y = v => T + (1 - (v - lo) / ((hi - lo) || 1)) * (H - T - B);
  const cur = MONTHS.indexOf(S.month);
  const grid = [lo, (lo + hi) / 2, hi].map(v => `<line class="g" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text class="t" x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${esc(fmt(v, m))}</text>`).join("");
  const xs = MONTHS.map((mo, i) => `<text class="t" x="${x(i)}" y="${H - 8}" text-anchor="middle">${i + 1}월</text>`).join("");
  const paths = lines.map(l => {
    const pts = l.vals.map((v, i) => v == null ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`).filter(Boolean).join(" ");
    const cv = l.vals[cur];
    return `<polyline class="ln ${l.cls}" points="${pts}"/>${cv == null ? "" : `<circle class="dot ${l.cls}" cx="${x(cur)}" cy="${y(cv)}" r="4"/>`}`;
  }).join("");
  const legend = lines.map(l => `<span class="lg"><i class="sw ${l.cls}"></i>${esc(l.name)}</span>`).join("");
  return `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="월별 값 — 채택한 정의와 버린 정의">${grid}${xs}<line class="cur" x1="${x(cur)}" x2="${x(cur)}" y1="${T}" y2="${H - B}"/>${paths}</svg><div class="legend">${legend}</div>`;
}

// 지표 카드와 대시보드가 같이 쓰는 정의서 상태 표시
function statusPill(m, s) {
  const n = problems(m).length;
  return s?.error ? `<span class="pill warn">계산 오류</span>` : n ? `<span class="pill warn">정의 미완성 ${n}</span>` : `<span class="pill ok">정의서 완성</span>`;
}

function cardHtml(m) {
  const s = S.series[m.id];
  const probs = problems(m);
  const cur = s?.months[S.month];
  let value;
  if (s?.error) value = `<span class="v none">계산 못 함</span>`;
  else if (cur?.hidden) value = `<span class="v none">표시 안 함</span><span class="sub">분모 ${cur.den?.toLocaleString("ko-KR")} — 최소 표본 ${m.elements.min_sample.value.toLocaleString("ko-KR")} 미만</span>`;
  else value = `<span class="v">${fmt(cur?.value, m)}<small>${esc(unitOf(m))}</small></span>${cur?.den != null ? `<span class="sub">${cur.num.toLocaleString("ko-KR")} ÷ ${cur.den.toLocaleString("ko-KR")}</span>` : ""}`;
  const pill = statusPill(m, s);

  const e = m.elements || {};
  const rows = [
    ...ELEMENTS.map(([k, label]) => `<tr><th>${label}</th><td class="${blank(e[k]) ? "empty" : ""}">${blank(e[k]) ? "비어 있음" : esc(e[k])}</td></tr>`),
    `<tr><th>최소 표본</th><td class="${blank(e.min_sample?.reason) ? "empty" : ""}">${blank(e.min_sample?.reason) ? "비어 있음" : `${e.min_sample.value == null ? "없음" : `${e.min_sample.value.toLocaleString("ko-KR")} 미만이면 값을 표시하지 않는다`} — ${esc(e.min_sample.reason)}`}</td></tr>`,
    ...(m.kind === "derived" && m.formula ? [`<tr><th>계산식</th><td><code>${esc(m.formula)}</code> — ${Object.entries(m.inputs || {}).map(([k, id]) => `${esc(k)} = ${esc(S.byId[id]?.name || id)}`).join(" · ")}</td></tr>`] : [])
  ].join("");

  const mine = cur && !s.error ? (cur.hidden ? null : cur.value) : null;
  const cmpRows = [`<tr class="adopt"><td>★ 채택 — ${esc(m.name)}</td><td class="n">${fmt(mine, m)}</td><td class="n">—</td><td>${esc(m.purpose || "")}</td></tr>`]
    .concat((m.rejected || []).map(r => {
      const rs = s?.rej.find(x => x.name === r.name);
      const v = rs?.months[S.month];
      const diff = v != null && mine != null ? v - mine : null;
      return `<tr><td>${esc(r.name)}</td><td class="n">${v == null ? "—" : fmt(v, m)}</td><td class="n">${diff == null ? "—" : (diff > 0 ? "+" : "") + fmt(diff, m)}</td><td class="${blank(r.reason) ? "empty" : ""}">${blank(r.reason) ? "이유 미기재" : esc(r.reason)}</td></tr>`;
    })).join("");

  const chips = [...(m.sources || []).map(x => `<span class="chip tb">${esc(x)}</span>`),
    ...Object.values(m.inputs || {}).map(id => `<span class="chip mt">${esc(S.byId[id]?.name || id)}</span>`)].join("") || `<span class="muted small">출처가 적혀 있지 않다</span>`;
  const used = S.metrics.filter(o => Object.values(o.inputs || {}).includes(m.id)).map(o => `<span class="chip mt">${esc(o.name)}</span>`).join("");

  const sqls = m.kind === "derived" ? "" : `<details class="sql"><summary>SQL 보기 — 모든 숫자 옆에 SQL이 있습니다</summary>
      <p class="label">채택한 정의</p><pre>${esc(m.sql || "")}</pre>
      ${(m.rejected || []).map(r => `<p class="label">버린 정의 — ${esc(r.name)}</p><pre>${esc(r.sql || "")}</pre>`).join("")}</details>`;

  return `<details class="mcard" data-id="${esc(m.id)}">
    <summary>
      <span class="name"><b>${esc(m.name)}</b><span class="purpose">${esc(m.purpose || "")}</span></span>
      <span class="val">${value}</span>
      ${s && !s.error ? spark(s) : ""}
      ${pill}
    </summary>
    <div class="body">
      ${probs.length ? `<div class="alert"><b>정의서에 빠진 곳</b><ul>${probs.map(p => `<li>${esc(p)}</li>`).join("")}</ul></div>` : ""}
      ${s?.error ? `<div class="alert"><b>계산하지 못했습니다</b><br>${esc(s.error)}</div>` : ""}
      <h3>정의서</h3>
      <table class="def"><tbody>${rows}</tbody></table>
      ${cmpRows && !s?.error ? `<h3>정의에 따라 숫자가 달라진다 <span class="muted small">${S.month}</span></h3>
      <div class="scroll"><table class="cmp"><thead><tr><th>정의</th><th>값</th><th>채택과의 차이</th><th>이유</th></tr></thead><tbody>${cmpRows}</tbody></table></div>
      ${s ? chart(m, s) : ""}` : ""}
      <h3>계보</h3>
      <div class="chips"><span class="muted small">이 숫자는</span>${chips}<span class="muted small">에서 온다</span></div>
      ${used ? `<div class="chips"><span class="muted small">이 지표를 가져다 쓰는 지표</span>${used}</div>` : ""}
      ${m.unanswerable ? `<h3>이 지표로 답할 수 없는 것</h3><p>${esc(m.unanswerable)}</p>` : ""}
      ${m.decision ? `<p class="small muted">결정 기록 ${esc(m.decision)}</p>` : ""}
      <p class="small muted">정의서 파일: <code>metrics/${esc(m.file)}</code></p>
      ${sqls}
    </div>
  </details>`;
}

function renderCards() {
  const open = new Set([...document.querySelectorAll(".mcard[open]")].map(d => d.dataset.id));
  $("#cards").innerHTML = S.metrics.length ? S.metrics.map(cardHtml).join("")
    : `<p class="muted">metrics/ 폴더에 정의서가 없습니다. 정의서를 넣고 metrics/index.json에 파일 이름을 적으면 카드가 생깁니다.</p>`;
  document.querySelectorAll(".mcard").forEach(d => { if (open.has(d.dataset.id)) d.open = true; });
}

// ── 계보 ─────────────────────────────────────────────
function renderLineage() {
  const base = S.metrics.filter(m => m.kind !== "derived");
  const derived = S.metrics.filter(m => m.kind === "derived");
  const cols = {};
  for (const m of base) for (const src of m.sources || []) { const [t, c] = src.split("."); (cols[t] ??= new Set()).add(c || ""); }
  const tables = Object.keys(cols).sort();
  const W = 230, H = 46, GX = 90, GY = 16;
  const colX = [0, W + GX, 2 * (W + GX)];
  const pos = {};
  tables.forEach((t, i) => pos["t:" + t] = { x: colX[0], y: i * (H + GY) });
  base.forEach((m, i) => pos["m:" + m.id] = { x: colX[1], y: i * (H + GY) });
  derived.forEach((m, i) => pos["m:" + m.id] = { x: colX[2], y: i * (H + GY) });
  const rows = Math.max(tables.length, base.length, derived.length, 1);
  const width = (derived.length ? 3 : 2) * W + (derived.length ? 2 : 1) * GX + 4, height = rows * (H + GY);
  const edge = (a, b) => { const x1 = a.x + W, y1 = a.y + H / 2, x2 = b.x, y2 = b.y + H / 2, c = (x2 - x1) / 2;
    return `<path class="edge" d="M${x1},${y1} C${x1 + c},${y1} ${x2 - c},${y2} ${x2},${y2}"/>`; };
  let edges = "";
  for (const m of base) for (const t of new Set((m.sources || []).map(s => s.split(".")[0]))) if (pos["t:" + t]) edges += edge(pos["t:" + t], pos["m:" + m.id]);
  for (const m of derived) for (const id of Object.values(m.inputs || {})) if (pos["m:" + id]) edges += edge(pos["m:" + id], pos["m:" + m.id]);
  const node = (p, cls, title, sub) => `<g class="nd ${cls}" transform="translate(${p.x},${p.y})"><rect width="${W}" height="${H}" rx="8"/><text x="12" y="20" class="n1">${esc(title)}</text><text x="12" y="37" class="n2">${esc(sub)}</text></g>`;
  const nodes = tables.map(t => node(pos["t:" + t], "tb", t, (j => j.length > 34 ? j.slice(0, 33) + "…" : j)([...cols[t]].filter(Boolean).join(" · "))))
    .concat(base.map(m => node(pos["m:" + m.id], "mt", m.name, `정의서 ${problems(m).length ? "미완성" : "완성"}`)))
    .concat(derived.map(m => node(pos["m:" + m.id], "dv", m.name, m.formula || "")));
  $("#lineage").innerHTML = `<div class="scroll"><svg class="lin" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="테이블에서 지표로 가는 계보">${edges}${nodes.join("")}</svg></div>`;
}

// ── 대시보드 ─────────────────────────────────────────
// dashboard.json = { "top": [지표 id…], "trend": [지표 id…] }. 이름도 계산도 여기 없다 — 정의서와 S.series 에서 온다.
const SLOTS = ["top", "trend"];

async function loadDashboard() {
  try {
    const r = await fetch("dashboard.json", { cache: "no-store" });
    if (!r.ok) throw new Error(`dashboard.json을 받지 못했다 (HTTP ${r.status})`);
    let j;
    try { j = await r.json(); } catch (err) { throw new Error(`dashboard.json이 JSON 형식이 아니다: ${err.message}`); }
    for (const k of SLOTS) {
      if (!Array.isArray(j?.[k]) || j[k].some(x => typeof x !== "string")) throw new Error(`dashboard.json의 «${k}»는 지표 id 목록(문자열 배열)이어야 한다`);
    }
    S.dash = j;
  } catch (err) {
    S.dashError = err.message;
  }
}

// 1억이 넘는 지표(청구 합계 등)는 «14.37억»처럼 줄여 쓰고, 전체 숫자는 아래 줄에 둔다
const isBig = m => MONTHS.some(mo => Math.abs(S.series[m.id]?.months[mo]?.value ?? 0) >= 1e8);
function compactKo(v) {
  const a = Math.abs(v);
  if (a >= 1e8) return (a / 1e8).toLocaleString("ko-KR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) + "억";
  if (a >= 1e4) return Math.round(a / 1e4).toLocaleString("ko-KR") + "만";
  return Math.round(a).toLocaleString("ko-KR");
}
const shown = (v, m) => v == null ? "—" : isBig(m) ? (v < 0 ? "−" : "") + compactKo(v) : fmt(v, m);
const withUnit = (v, m) => v == null ? "—" : `${shown(v, m)}${unitOf(m)}`;

function deltaText(m, s) {
  const i = MONTHS.indexOf(S.month);
  if (i <= 0) return "전월 값 없음";
  const cur = s.months[S.month]?.value, prev = s.months[MONTHS[i - 1]]?.value;
  if (cur == null || prev == null) return "전월 대비 —";
  const d = cur - prev;
  const mag = isBig(m) ? compactKo(d) : fmt(Math.abs(d), m);
  if (/^0([.,]0+)?$/.test(mag)) return "전월과 같음";
  return `전월 대비 ${d > 0 ? "+" : "−"}${mag}${unitOf(m) === "%" ? "%p" : unitOf(m)}`;
}

// 파생 지표는 계산식을 입력 지표 이름으로 풀어 쓴다 (예: a / b → 월 청구 합계 ÷ 월말 유지 고객 수)
const formulaText = m => String(m.formula || "")
  .replace(/[a-z_][a-z0-9_]*/gi, k => S.byId[m.inputs?.[k]]?.name ?? k)
  .replace(/\s*\/\s*/g, " ÷ ").replace(/\s*\*\s*/g, " × ");

function figureOf(m, s) {
  if (!s?.done) return { value: `<span class="tv none">${S.failed ? "계산 못 함" : "계산 중…"}</span>` };
  if (s.error) return { value: `<span class="tv none">계산 못 함</span>`, sub: s.error };
  const cur = s.months[S.month];
  if (cur?.hidden) return { value: `<span class="tv none">표시 안 함</span>`,
    sub: `분모 ${cur.den.toLocaleString("ko-KR")} — 최소 표본 ${m.elements.min_sample.value.toLocaleString("ko-KR")} 미만` };
  const v = cur?.value;
  const sub = cur?.den != null ? `${cur.num.toLocaleString("ko-KR")} ÷ ${cur.den.toLocaleString("ko-KR")}`
    : m.kind === "derived" ? formulaText(m)
    : isBig(m) && v != null ? `${fmt(v, m)}${unitOf(m)}` : "";
  return { value: `<span class="tv">${esc(shown(v, m))}<small>${esc(unitOf(m))}</small></span>`, sub, delta: deltaText(m, s) };
}

const idButton = id => `<button type="button" class="mid" data-goto="${esc(id)}" title="지표 카드에서 이 정의서 열기">${esc(id)}</button>`;
const missingHtml = (id, tag) => `<${tag} class="tile missing"><b>${esc(id)}</b>
  <span class="ts">이 id의 정의서가 사전에 없습니다. <code>metrics/index.json</code>에 올라 있는지, <code>dashboard.json</code>의 철자가 맞는지 확인하세요.</span></${tag}>`;

function tileHtml(id) {
  const m = S.byId[id];
  if (!m) return missingHtml(id, "article");
  const s = S.series[id], f = figureOf(m, s);
  return `<article class="tile">
    <div class="head"><b>${esc(m.name)}</b>${statusPill(m, s)}</div>
    ${idButton(id)}
    ${f.value}
    ${f.delta ? `<span class="td">${esc(f.delta)}</span>` : ""}
    ${f.sub ? `<span class="ts">${esc(f.sub)}</span>` : ""}
    ${s?.done && !s.error ? spark(s) : ""}
  </article>`;
}

// 추이 차트 — 한 지표에 선 하나. 세로축은 값 범위에 맞춰 눈금을 둥글게 잡는다(0에서 시작하지 않음, 눈금에 값이 적혀 있다)
const TW = 300, TH = 150, TL = 42, TR = 10, TT = 10, TB = 22;
const tx = i => TL + (i / (MONTHS.length - 1)) * (TW - TL - TR);
function niceScale(lo, hi) {
  if (lo === hi) { const p = Math.abs(lo) * 0.05 || 1; lo -= p; hi += p; }
  const raw = (hi - lo) / 3, mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map(k => k * mag).find(x => x >= raw);
  const dec = Math.max(0, Math.ceil(-Math.log10(step) - 1e-9));
  const a = Math.floor(lo / step + 1e-9) * step, b = Math.ceil(hi / step - 1e-9) * step;
  const ticks = [];
  for (let v = a; v <= b + step / 2; v += step) ticks.push(Number(v.toFixed(dec + 2)));
  return { lo: a, hi: b, ticks, dec };
}
const tickLabel = (v, sc, m) => isBig(m) ? (v < 0 ? "−" : "") + compactKo(v)
  : v.toLocaleString("ko-KR", { minimumFractionDigits: sc.dec, maximumFractionDigits: sc.dec });

function trendSvg(m, s) {
  const vals = MONTHS.map(mo => s.months[mo]?.value ?? null);
  const nums = vals.filter(v => v != null);
  if (!nums.length) return `<p class="muted small">이 기간에 표시할 값이 없습니다.</p>`;
  const sc = niceScale(Math.min(...nums), Math.max(...nums));
  const y = v => TT + (1 - (v - sc.lo) / (sc.hi - sc.lo)) * (TH - TT - TB);
  let d = "", pen = false;
  vals.forEach((v, i) => { if (v == null) { pen = false; return; } d += `${pen ? "L" : "M"}${tx(i).toFixed(1)},${y(v).toFixed(1)} `; pen = true; });
  const cur = MONTHS.indexOf(S.month), cv = vals[cur];
  const grid = sc.ticks.map(v => `<line class="g" x1="${TL}" x2="${TW - TR}" y1="${y(v).toFixed(1)}" y2="${y(v).toFixed(1)}"/><text class="t" x="${TL - 6}" y="${(y(v) + 3.5).toFixed(1)}" text-anchor="end">${esc(tickLabel(v, sc, m))}</text>`).join("");
  const xs = MONTHS.map((mo, i) => `<text class="t${i === cur ? " now" : ""}" x="${tx(i).toFixed(1)}" y="${TH - 6}" text-anchor="middle">${Number(mo.slice(5))}</text>`).join("");
  return `<svg class="tchart" viewBox="0 0 ${TW} ${TH}" data-lo="${sc.lo}" data-hi="${sc.hi}" aria-hidden="true">${grid}${xs}`
    + `<line class="hair" x1="0" x2="0" y1="${TT}" y2="${TH - TB}" visibility="hidden"/>`
    + `<path class="ln" d="${d.trim()}"/>`
    + (cv == null ? "" : `<circle class="cur-dot" cx="${tx(cur).toFixed(1)}" cy="${y(cv).toFixed(1)}" r="4"/>`)
    + `<circle class="hdot" cx="0" cy="0" r="4" visibility="hidden"/></svg>`;
}

function trendTable(m, s) {
  const nd = hasDen(m);
  const rows = MONTHS.map(mo => {
    const c = s.months[mo];
    const v = c?.hidden ? "표시 안 함" : withUnit(c?.value, m);
    return `<tr${mo === S.month ? ' class="now"' : ""}><td>${mo}</td><td class="n">${esc(v)}</td>${nd ? `<td class="n">${c?.den != null ? `${c.num.toLocaleString("ko-KR")} ÷ ${c.den.toLocaleString("ko-KR")}` : "—"}</td>` : ""}</tr>`;
  }).join("");
  return `<details class="tbl"><summary>표로 보기</summary><div class="scroll"><table>
    <thead><tr><th>월</th><th class="n">값</th>${nd ? '<th class="n">분자 ÷ 분모</th>' : ""}</tr></thead><tbody>${rows}</tbody></table></div></details>`;
}

function trendHtml(id) {
  const m = S.byId[id];
  if (!m) return missingHtml(id, "figure");
  const s = S.series[id];
  const ready = s?.done && !s.error;
  const cur = s?.months[S.month];
  const now = !s?.done ? (S.failed ? "계산 못 함" : "계산 중…")
    : s.error ? `계산 못 함 — ${s.error}`
    : cur?.hidden ? `${S.month} · 표시 안 함 (최소 표본 미만)`
    : `${S.month} · ${withUnit(cur?.value, m)} · ${deltaText(m, s)}`;
  return `<figure class="trend" data-id="${esc(id)}">
    <figcaption>
      <div class="head"><b>${esc(m.name)}</b>${statusPill(m, s)}</div>
      ${idButton(id)}
      <span class="td">${esc(now)}</span>
    </figcaption>
    ${ready ? `<div class="plot" tabindex="0" aria-label="${esc(m.name)} 월별 값 — 왼쪽·오른쪽 화살표로 달을 옮깁니다">${trendSvg(m, s)}<div class="tip" role="status" hidden></div></div>
    ${trendTable(m, s)}` : ""}
  </figure>`;
}

// 호버 · 키보드: 세로선이 가장 가까운 달에 붙고, 그 달의 값을 보여 준다
function bindTrend(fig) {
  const m = S.byId[fig.dataset.id], s = S.series[fig.dataset.id];
  const plot = fig.querySelector(".plot"), svg = plot?.querySelector("svg");
  if (!svg) return;
  const tip = plot.querySelector(".tip"), hair = svg.querySelector(".hair"), hdot = svg.querySelector(".hdot");
  const lo = Number(svg.dataset.lo), hi = Number(svg.dataset.hi);
  const y = v => TT + (1 - (v - lo) / (hi - lo)) * (TH - TT - TB);
  const last = MONTHS.length - 1;
  let at = MONTHS.indexOf(S.month);
  const show = i => {
    at = i;
    const mo = MONTHS[i], c = s.months[mo], x = tx(i);
    hair.setAttribute("x1", x); hair.setAttribute("x2", x); hair.style.visibility = "visible";
    if (c?.value != null) { hdot.setAttribute("cx", x); hdot.setAttribute("cy", y(c.value)); hdot.style.visibility = "visible"; }
    else hdot.style.visibility = "hidden";
    const b = document.createElement("b"), meta = document.createElement("span");
    b.textContent = c?.hidden ? "표시 안 함" : withUnit(c?.value, m);
    meta.textContent = mo + (c?.hidden ? ` · 분모 ${c.den.toLocaleString("ko-KR")} — 최소 표본 미만`
      : c?.den != null ? ` · ${c.num.toLocaleString("ko-KR")} ÷ ${c.den.toLocaleString("ko-KR")}` : "");
    tip.replaceChildren(b, meta);
    tip.hidden = false;
    tip.style.left = `${(x / TW) * 100}%`;
    // 가리키는 점을 덮지 않게 세로선 옆으로 비켜 띄운다 (왼쪽 절반은 오른쪽에, 오른쪽 절반은 왼쪽에)
    tip.style.transform = i <= last / 2 ? "translateX(10px)" : "translateX(calc(-100% - 10px))";
  };
  const hide = () => { hair.style.visibility = "hidden"; hdot.style.visibility = "hidden"; tip.hidden = true; };
  svg.addEventListener("pointermove", e => {
    const r = svg.getBoundingClientRect();
    const vx = ((e.clientX - r.left) / r.width) * TW;
    show(Math.max(0, Math.min(last, Math.round(((vx - TL) / (TW - TL - TR)) * last))));
  });
  svg.addEventListener("pointerleave", () => { if (document.activeElement !== plot) hide(); });
  plot.addEventListener("focus", () => show(MONTHS.indexOf(S.month)));
  plot.addEventListener("blur", hide);
  plot.addEventListener("keydown", e => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
    if (step == null) return;
    e.preventDefault();
    show(Math.max(0, Math.min(last, at + step)));
  });
}

function renderDashboard() {
  const box = $("#dash");
  if (S.dashError) { box.innerHTML = `<div class="alert"><b>대시보드 구성을 읽지 못했습니다</b><br>${esc(S.dashError)}</div>`; return; }
  if (!S.dash) { box.innerHTML = `<p class="muted small">대시보드 구성(dashboard.json)을 읽는 중…</p>`; return; }
  const open = new Set([...box.querySelectorAll(".trend details[open]")].map(d => d.closest(".trend").dataset.id));
  const empty = k => `<p class="muted small">dashboard.json의 «${k}»에 지표 id가 없습니다.</p>`;
  box.innerHTML = `
    <h2 class="dh">기준월 <span>${esc(S.month)}</span></h2>
    <div class="tiles">${S.dash.top.map(tileHtml).join("") || empty("top")}</div>
    <h2 class="dh">월별 추이 <span>${MONTHS[0]} ~ ${MONTHS[MONTHS.length - 1]} · 가로축은 월, 점은 기준월</span></h2>
    <div class="trends">${S.dash.trend.map(trendHtml).join("") || empty("trend")}</div>
    <p class="small muted dfoot">칸 배치는 <code>dashboard.json</code>에서, 숫자는 지표 카드와 같은 정의서 계산에서 옵니다. 지표 id를 누르면 그 정의서 카드가 열립니다.</p>`;
  box.querySelectorAll(".trend").forEach(f => {
    if (open.has(f.dataset.id)) { const d = f.querySelector("details"); if (d) d.open = true; }
    bindTrend(f);
  });
}

// ── 시작 ─────────────────────────────────────────────
function showTab(name) {
  document.querySelectorAll(".tabs button").forEach(x => x.setAttribute("aria-selected", String(x.dataset.tab === name)));
  document.querySelectorAll('.panel[id^="tab-"]').forEach(p => { p.hidden = p.id !== `tab-${name}`; });
}
function gotoCard(id) {
  showTab("cards");
  const d = [...document.querySelectorAll(".mcard")].find(x => x.dataset.id === id);
  if (!d) return;
  d.open = true;
  d.scrollIntoView({ behavior: "smooth", block: "start" });
}
document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => showTab(b.dataset.tab)));
$("#dash").addEventListener("click", e => { const b = e.target.closest("[data-goto]"); if (b) gotoCard(b.dataset.goto); });
$("#month").innerHTML = MONTHS.map(m => `<option value="${m}"${m === S.month ? " selected" : ""}>${m}</option>`).join("");
$("#month").addEventListener("change", e => { S.month = e.target.value; renderCards(); renderDashboard(); });

(async () => {
  try {
    S.schema = await (await fetch("schema.json")).json();
    await loadMetrics();
    await loadDashboard();
    renderCards();
    renderDashboard();
    $("#engine").textContent = "데이터 엔진 준비 중…";
    await startEngine();
    let done = 0;
    for (const m of S.metrics) {
      $("#engine").textContent = `계산 중 — ${m.name} (${++done}/${S.metrics.length})`;
      await seriesOf(m.id);
      renderCards();
      renderDashboard();
    }
    renderLineage();
    $("#engine").textContent = `준비됨 · 지표 ${S.metrics.length}개 · 불러온 테이블 ${S.loaded.size}개`;
    $("#engine").classList.add("ready");
    document.body.dataset.ready = "1";
  } catch (err) {
    $("#engine").textContent = `시작하지 못했습니다: ${err.message}`;
    document.body.dataset.ready = "error";
    S.failed = true;
    renderDashboard();
  }
})();
