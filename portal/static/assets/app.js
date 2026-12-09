/* Portal do portfólio: busca a API de dados e desenha linhagem, gráficos e console. */
(() => {
  "use strict";

  // Links pessoais exibidos no rodapé (preencha para aparecerem).
  const PROFILE = { linkedin: "", email: "" };

  const C = { ink: "#14213d", petrol: "#0f4c5c", signal: "#e36414", moss: "#4f7d55", rule: "#c9d1cf", muted: "#56636b", soft: "#dbe7e9", plum: "#5f0f40" };
  const state = { lang: "pt", produto: "GASOLINA_C", ordem: "baratos", cliente: null };
  const cache = new Map();
  const charts = new Map();

  try { state.lang = localStorage.getItem("lang") === "en" ? "en" : "pt"; } catch (_) { /* storage indisponível */ }

  const t = () => window.I18N_DYN[state.lang];
  const locale = () => (state.lang === "en" ? "en-US" : "pt-BR");
  const num = (v, d = 0) => (v == null ? "—" : new Intl.NumberFormat(locale(), { minimumFractionDigits: d, maximumFractionDigits: d }).format(v));
  const brl = (v, d = 2) => (v == null ? "—" : new Intl.NumberFormat(locale(), { style: "currency", currency: "BRL", minimumFractionDigits: d, maximumFractionDigits: d }).format(v));
  const compact = (v) => (v == null ? "—" : new Intl.NumberFormat(locale(), { notation: "compact", maximumFractionDigits: 1 }).format(v));
  const monthLabel = (iso) => new Date(iso + (iso.length === 10 ? "T12:00:00" : "")).toLocaleDateString(locale(), { month: "short", year: "2-digit" });
  const dayLabel = (iso) => new Date(iso + (iso.length === 10 ? "T12:00:00" : "")).toLocaleDateString(locale(), { day: "2-digit", month: "2-digit" });
  const $ = (sel) => document.querySelector(sel);

  async function api(path) {
    if (cache.has(path)) return cache.get(path);
    let result;
    try {
      const res = await fetch(path, { headers: { Accept: "application/json" } });
      result = { ok: res.ok, status: res.status, data: res.ok ? await res.json() : null };
    } catch (_) {
      result = { ok: false, status: 0, data: null };
    }
    cache.set(path, result);
    return result;
  }

  // ------------------------------------------------------------------ i18n
  function applyI18n() {
    document.documentElement.lang = state.lang === "en" ? "en" : "pt-BR";
    document.querySelectorAll("[data-i18n]").forEach((el) => {
      if (!el.dataset.pt) el.dataset.pt = el.textContent;
      const key = el.dataset.i18n;
      el.textContent = state.lang === "en" && window.I18N_EN[key] ? window.I18N_EN[key] : el.dataset.pt;
    });
    $("#lang-toggle").textContent = state.lang === "en" ? "PT" : "EN";
  }

  // ------------------------------------------------------------------ charts
  function placeholder(el, msg) {
    const old = charts.get(el.id);
    if (old) { old.dispose(); charts.delete(el.id); }
    el.innerHTML = `<div class="empty">${msg}</div>`;
  }

  function chart(id, option) {
    const el = document.getElementById(id);
    if (!el || !window.echarts) return;
    let inst = charts.get(id);
    if (!inst) {
      el.innerHTML = "";
      inst = window.echarts.init(el, null, { renderer: "svg" });
      charts.set(id, inst);
    }
    inst.setOption(
      {
        textStyle: { fontFamily: "Archivo, system-ui, sans-serif", color: C.ink },
        color: [C.petrol, C.signal, C.plum, C.moss],
        grid: { left: 8, right: 16, top: 36, bottom: 8, containLabel: true },
        tooltip: { trigger: "axis", backgroundColor: "#fff", borderColor: C.rule, textStyle: { color: C.ink } },
        legend: { top: 0, left: 0, icon: "roundRect", itemWidth: 14, itemHeight: 4, textStyle: { color: C.muted } },
        animationDuration: 500,
        ...option,
      },
      true,
    );
  }

  const axisCommon = { axisLine: { lineStyle: { color: C.rule } }, axisLabel: { color: C.muted }, splitLine: { lineStyle: { color: "#e6eae9" } } };

  function handleMissing(ids, res) {
    if (res.ok && Array.isArray(res.data) ? res.data.length : res.ok) return false;
    const msg = res.status === 503 || (res.ok && !res.data?.length) ? t().empty : t().error;
    ids.forEach((id) => { const el = document.getElementById(id); if (el) placeholder(el, msg); });
    return true;
  }

  // ------------------------------------------------------------------ linhagem
  async function lineage() {
    const res = await api("/api/meta");
    const meta = res.ok ? res.data : { projetos: {} };
    const p = meta.projetos || {};
    const L = t().nodes;
    const c1 = p.combustiveis?.camadas, c2 = p.olist?.camadas, m3 = p.streaming?.metricas;
    const goldTables2 = p.olist ? Object.keys(p.olist.tabelas || {}).filter((k) => !k.startsWith("powerbi/")).length : null;
    const lanes = [
      { key: "p1", nodes: [[L.src, "3 APIs"], [L.bronze, c1?.bronze], [L.silver, c1?.silver], [L.gold, c1?.gold], [L.serve, null, "serve"]] },
      { key: "p2", nodes: [[L.raw, c2?.raw], ["Core", c2?.fct_order_items], ["Marts", goldTables2 != null ? `${goldTables2} ${L.tables}` : null], ["Power BI", p.olist ? "TMDL" : null, "gold"], [L.serve, null, "serve"]] },
      { key: "p3", nodes: [[L.events, m3?.eventos_recebidos], [L.stream, m3?.eventos_silver], ["Gold", m3 ? m3.janelas_fechadas : null], [L.cdc, m3?.clientes_versoes], [L.serve, null, "serve"]] },
    ];
    const W = 116, H = 58, xs = [20, 168, 316, 464, 612], ys = [42, 178, 314];
    let svg = "";
    lanes.forEach((lane, li) => {
      const y = ys[li];
      svg += `<text class="ln-lane" x="20" y="${y - 12}">${t().lanes[lane.key]}</text>`;
      lane.nodes.forEach((_, ni) => {
        if (ni === lane.nodes.length - 1) return;
        const x1 = xs[ni] + W, x2 = xs[ni + 1], yy = y + H / 2;
        const d = `M${x1},${yy} C${x1 + 16},${yy} ${x2 - 16},${yy} ${x2},${yy}`;
        svg += `<path class="ln-edge" d="${d}"/><path class="ln-flow" style="animation-delay:${li * 0.25 + ni * 0.35}s" d="${d}"/>`;
      });
      lane.nodes.forEach(([label, value, kind], ni) => {
        const cls = kind || (ni === 3 ? "gold" : "");
        const shown = value == null ? (kind === "serve" ? "" : "—") : typeof value === "number" ? compact(value) : value;
        svg += `<g class="ln-node ${cls}" transform="translate(${xs[ni]},${y})"><rect width="${W}" height="${H}" rx="6"/>` +
          `<text class="t" x="12" y="22">${label}</text>` +
          (shown ? `<text class="n" x="12" y="44">${shown}</text>` : `<text class="t" x="12" y="42" style="font-weight:400">FastAPI</text>`) + "</g>";
      });
    });
    const el = $("#lineage-svg");
    el.innerHTML = svg;
    requestAnimationFrame(() => el.classList.add("ln-ready"));
    if (meta.gerado_em) {
      const d = new Date(meta.gerado_em).toLocaleString(locale(), { dateStyle: "long", timeStyle: "short" });
      $("#stamp").textContent = t().stamp(d);
    }
  }

  // ------------------------------------------------------------------ projeto 1
  async function p1Charts() {
    const prod = state.produto;
    const [real, uf] = await Promise.all([api(`/api/combustiveis/precos-mensais?produto=${prod}`), api(`/api/combustiveis/ultima-semana?produto=${prod}`)]);
    if (!handleMissing(["p1-real"], real)) {
      const d = real.data;
      chart("p1-real", {
        tooltip: { trigger: "axis", valueFormatter: (v) => brl(v) },
        xAxis: { type: "category", data: d.map((r) => monthLabel(r.ano_mes)), ...axisCommon, splitLine: { show: false } },
        yAxis: { type: "value", scale: true, ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => brl(v, 2) } },
        series: [
          { name: t().nominal, type: "line", data: d.map((r) => r.preco_nominal), symbol: "none", lineStyle: { width: 2.5 } },
          { name: t().real, type: "line", data: d.map((r) => r.preco_real), symbol: "none", lineStyle: { width: 2.5, type: "dashed" } },
        ],
      });
    }
    if (!handleMissing(["p1-uf"], uf)) {
      const d = [...uf.data].sort((a, b) => a.preco_medio - b.preco_medio);
      chart("p1-uf", {
        legend: { show: false },
        tooltip: { trigger: "axis", axisPointer: { type: "line" }, valueFormatter: (v) => brl(v) },
        xAxis: { type: "value", scale: true, ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => num(v, 2) } },
        yAxis: { type: "category", data: d.map((r) => r.uf), ...axisCommon, axisTick: { show: false }, axisLabel: { color: C.muted, interval: 0 }, splitLine: { show: true, lineStyle: { color: "#eef1f0" } } },
        series: [{ type: "scatter", symbolSize: 11, data: d.map((r, i) => ({ value: r.preco_medio, itemStyle: { color: i === 0 ? C.moss : i === d.length - 1 ? C.signal : C.petrol } })) }],
      });
    }
    await p1Ranking();
  }

  async function p1Paridade() {
    const res = await api("/api/combustiveis/paridade-etanol");
    if (handleMissing(["p1-paridade"], res)) return;
    const d = [...res.data].sort((a, b) => b.razao - a.razao);
    chart("p1-paridade", {
      legend: { show: false },
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, valueFormatter: (v) => `${num(v * 100, 1)}%` },
      xAxis: { type: "value", min: 0.5, max: 1, ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => `${Math.round(v * 100)}%` } },
      yAxis: { type: "category", data: d.map((r) => r.uf), ...axisCommon, axisTick: { show: false } },
      series: [{
        type: "bar", barMaxWidth: 14,
        data: d.map((r) => ({ value: r.razao, itemStyle: { color: r.etanol_compensa ? C.moss : C.rule } })),
        markLine: { symbol: "none", label: { formatter: "70%", color: C.signal }, lineStyle: { color: C.signal, type: "solid", width: 2 }, data: [{ xAxis: 0.7 }] },
      }],
    });
  }

  async function p1Ranking() {
    const res = await api(`/api/combustiveis/ranking?produto=${state.produto}&ordem=${state.ordem}&limite=10`);
    const table = $("#p1-ranking");
    if (!res.ok || !res.data?.length) {
      table.innerHTML = `<tr><td><div class="empty">${res.status === 503 || res.ok ? t().empty : t().error}</div></td></tr>`;
      return;
    }
    const th = t().th;
    table.innerHTML = `<thead><tr><th class="num">${th[0]}</th><th>${th[1]}</th><th>${th[2]}</th><th class="num">${th[3]}</th><th class="num">${th[4]}</th></tr></thead><tbody>` +
      res.data.map((r) => `<tr><td class="num">${r.rank_brasil}</td><td>${r.municipio}</td><td>${r.uf}</td><td class="num">${brl(r.preco_medio, 3)}</td><td class="num">${num(r.qtd_postos)}</td></tr>`).join("") + "</tbody>";
  }

  async function p1Quality() {
    const res = await api("/api/combustiveis/qualidade");
    const el = $("#p1-quality");
    if (!res.ok || !res.data?.length) { el.innerHTML = `<div class="empty">${res.status === 503 ? t().empty : t().error}</div>`; return; }
    const q = res.data[0], L = t().q;
    el.innerHTML = [
      [L.aval, num(q.linhas_avaliadas)],
      [L.aprov, `${num(q.taxa_aprovacao_pct, 2)}%`],
      [L.match, `${num(q.taxa_match_ibge_pct, 2)}%`],
      [L.quar, num(q.linhas_quarentena), "warn"],
    ].map(([k, v, cls]) => `<div class="${cls || ""}"><dt>${k}</dt><dd>${v}</dd></div>`).join("");
  }

  // ------------------------------------------------------------------ projeto 2
  async function p2() {
    const [meta, kpis, uf, cat, coh] = await Promise.all([
      api("/api/meta"), api("/api/olist/kpis-mensais"), api("/api/olist/entregas-uf"), api("/api/olist/categorias?limite=12"), api("/api/olist/coortes?meses=6"),
    ]);
    const o = meta.ok ? meta.data.projetos?.olist : null;
    if (o) {
      const tests = o.testes_dbt || {};
      const passing = (tests.test?.pass || 0) + (tests.unit_test?.pass || 0);
      const total = Object.values(tests.test || {}).reduce((a, b) => a + b, 0) + Object.values(tests.unit_test || {}).reduce((a, b) => a + b, 0);
      const L = t().p2;
      $("#p2-strip").innerHTML = [
        [L.gmv, brl(o.destaques.gmv, 0)], [L.ped, num(o.destaques.pedidos)], [L.nota, num(o.destaques.nota_media, 2)],
        [L.testes, total ? `${passing}/${total}` : "—"], [L.scd, num(o.camadas.clientes_com_mudanca_endereco)],
      ].map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join("");
    }
    if (!handleMissing(["p2-kpis"], kpis)) {
      const d = kpis.data;
      chart("p2-kpis", {
        tooltip: { trigger: "axis" },
        xAxis: { type: "category", data: d.map((r) => monthLabel(r.month_start)), ...axisCommon, splitLine: { show: false } },
        yAxis: [
          { type: "value", ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => compact(v) } },
          { type: "value", ...axisCommon, splitLine: { show: false }, axisLabel: { color: C.muted, formatter: (v) => `${v}%` } },
        ],
        series: [
          { name: t().gmv, type: "bar", data: d.map((r) => r.gmv), itemStyle: { color: C.petrol, borderRadius: [2, 2, 0, 0] }, barMaxWidth: 22, tooltip: { valueFormatter: (v) => brl(v, 0) } },
          { name: t().late, type: "line", yAxisIndex: 1, data: d.map((r) => r.late_delivery_pct), symbol: "circle", symbolSize: 5, lineStyle: { width: 2.5 }, itemStyle: { color: C.signal }, tooltip: { valueFormatter: (v) => `${num(v, 1)}%` } },
        ],
      });
    }
    if (!handleMissing(["p2-uf"], uf)) {
      const d = [...uf.data].sort((a, b) => a.late_delivery_pct - b.late_delivery_pct);
      chart("p2-uf", {
        tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
        grid: { left: 8, right: 16, top: 56, bottom: 8, containLabel: true },
        xAxis: [
          { type: "value", position: "bottom", ...axisCommon, axisLabel: { color: C.signal, formatter: (v) => `${v}%` } },
          { type: "value", position: "top", ...axisCommon, splitLine: { show: false }, axisLabel: { color: C.petrol, formatter: (v) => `${v}d` } },
        ],
        yAxis: { type: "category", data: d.map((r) => r.state), ...axisCommon, axisTick: { show: false }, axisLabel: { color: C.muted, interval: 0 } },
        series: [
          { name: t().late, type: "bar", xAxisIndex: 0, data: d.map((r) => r.late_delivery_pct), itemStyle: { color: C.signal }, barMaxWidth: 10, tooltip: { valueFormatter: (v) => `${num(v, 1)}%` } },
          { name: t().lead, type: "scatter", xAxisIndex: 1, data: d.map((r) => r.avg_delivery_days), symbolSize: 8, itemStyle: { color: C.petrol }, tooltip: { valueFormatter: (v) => `${num(v, 1)} d` } },
        ],
      });
    }
    if (!handleMissing(["p2-cat"], cat)) {
      const d = [...cat.data].reverse();
      chart("p2-cat", {
        legend: { show: false },
        tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, valueFormatter: (v) => brl(v, 0) },
        xAxis: { type: "value", ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => compact(v) } },
        yAxis: { type: "category", data: d.map((r) => (state.lang === "en" ? r.category_name_en : r.category_name_pt).replaceAll("_", " ")), ...axisCommon, axisTick: { show: false } },
        series: [{ type: "bar", data: d.map((r) => r.gmv), itemStyle: { color: C.petrol }, barMaxWidth: 14 }],
      });
    }
    if (!handleMissing(["p2-coortes"], coh)) {
      const d = coh.data.filter((r) => r.months_since_first > 0);
      const cohorts = [...new Set(d.map((r) => r.cohort_month))];
      const months = [...new Set(d.map((r) => r.months_since_first))].sort((a, b) => a - b);
      chart("p2-coortes", {
        legend: { show: false },
        tooltip: { trigger: "item", formatter: (p) => `${monthLabel(cohorts[p.value[1]])} · +${months[p.value[0]]}: ${num(p.value[2], 2)}%` },
        grid: { left: 8, right: 70, top: 16, bottom: 30, containLabel: true },
        xAxis: { type: "category", data: months.map((m) => `+${m}`), name: t().months, nameLocation: "middle", nameGap: 26, ...axisCommon, splitLine: { show: false } },
        yAxis: { type: "category", data: cohorts.map(monthLabel), ...axisCommon, splitLine: { show: false } },
        visualMap: { min: 0, max: 1, calculable: false, orient: "vertical", right: 0, top: "middle", itemHeight: 140, inRange: { color: ["#f3f5f4", C.soft, C.petrol] }, textStyle: { color: C.muted }, formatter: (v) => `${num(v, 1)}%` },
        series: [{ type: "heatmap", data: d.map((r) => [months.indexOf(r.months_since_first), cohorts.indexOf(r.cohort_month), r.retention_pct]), itemStyle: { borderColor: "#fff", borderWidth: 2 }, label: { show: true, fontSize: 11, color: C.ink, formatter: (p) => num(p.value[2], 2) } }],
      });
    }
  }

  // ------------------------------------------------------------------ projeto 3
  async function p3() {
    const [m, jan, st, ex] = await Promise.all([api("/api/streaming/metricas"), api("/api/streaming/janelas"), api("/api/streaming/status-pedidos"), api("/api/streaming/clientes/exemplos")]);
    if (m.ok) {
      const L = t().p3, d = m.data;
      $("#p3-strip").innerHTML = [
        [L.rec, num(d.eventos_recebidos)], [L.rem, num(d.duplicatas_removidas_ou_tardios), "warn"], [L.wm, num(d.linhas_descartadas_watermark_janelas), "warn"],
        [L.lotes, num(d.micro_lotes)], [L.vers, num(d.clientes_versoes)],
      ].map(([k, v, cls]) => `<div class="${cls || ""}"><dt>${k}</dt><dd>${v}</dd></div>`).join("");
    }
    if (!handleMissing(["p3-janelas"], jan)) {
      const d = jan.data;
      chart("p3-janelas", {
        tooltip: { trigger: "axis" },
        xAxis: { type: "category", data: d.map((r) => String(r.janela_inicio).slice(11, 16)), ...axisCommon, splitLine: { show: false } },
        yAxis: { type: "value", ...axisCommon, axisLabel: { color: C.muted, formatter: (v) => compact(v) } },
        series: [{ name: t().revenue, type: "line", step: "end", data: d.map((r) => r.receita), symbol: "none", areaStyle: { color: "rgba(15,76,92,.12)" }, lineStyle: { width: 2 }, tooltip: { valueFormatter: (v) => brl(v) } }],
      });
    }
    if (!handleMissing(["p3-status"], st)) {
      const order = ["created", "paid", "shipped", "delivered", "canceled"];
      const d = [...st.data].sort((a, b) => order.indexOf(a.status_atual) - order.indexOf(b.status_atual));
      chart("p3-status", {
        legend: { show: false },
        tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
        xAxis: { type: "category", data: d.map((r) => t().status[r.status_atual] || r.status_atual), ...axisCommon, splitLine: { show: false } },
        yAxis: { type: "value", ...axisCommon },
        series: [{ name: t().orders, type: "bar", barMaxWidth: 46, data: d.map((r) => ({ value: r.pedidos, itemStyle: { color: r.status_atual === "canceled" ? C.signal : C.petrol } })) }],
      });
    }
    const sel = $("#p3-cliente");
    if (ex.ok && ex.data.length && !sel.options.length) {
      sel.innerHTML = ex.data.map((r) => `<option value="${r.customer_id}">${r.customer_id} (${r.versoes})</option>`).join("");
      state.cliente = ex.data[0].customer_id;
    }
    if (state.cliente) await p3Timeline();
  }

  async function p3Timeline() {
    const res = await api(`/api/streaming/clientes/${state.cliente}/historico`);
    const ol = $("#p3-timeline");
    if (!res.ok) { ol.innerHTML = `<li>${t().error}</li>`; return; }
    let prev = null;
    ol.innerHTML = res.data.map((v) => {
      const fields = ["state", "tier"].map((f) => {
        const changed = prev && prev[f] !== v[f];
        return `<span class="${changed ? "changed" : ""}">${f}: ${v[f]}</span>`;
      }).join(" · ");
      const closedByDelete = !v.is_current && v.__END_AT != null && !res.data.some((o) => o.__START_AT === v.__END_AT);
      prev = v;
      return `<li class="${v.is_current ? "current" : ""} ${closedByDelete ? "closed-by-delete" : ""}"><div class="seq">${t().version(v.__START_AT, v.__END_AT)}${closedByDelete ? ` · ${t().deleted}` : ""}</div><div class="attrs">${v.name}</div><div>${fields}</div></li>`;
    }).join("");
  }

  // ------------------------------------------------------------------ console da API
  function apiConsole() {
    const sel = $("#api-endpoint"), out = $("#api-out"), curl = $("#api-curl");
    const show = () => { curl.textContent = `curl -s "${location.origin}${sel.value}"`; };
    sel.addEventListener("change", show);
    show();
    $("#api-run").addEventListener("click", async () => {
      out.textContent = t().running;
      const started = performance.now();
      try {
        const res = await fetch(sel.value);
        const body = await res.json();
        const shown = Array.isArray(body) && body.length > 12 ? [...body.slice(0, 12), `… +${body.length - 12}`] : body;
        out.textContent = `HTTP ${res.status} · ${Math.round(performance.now() - started)} ms\n\n${JSON.stringify(shown, null, 2)}`;
      } catch (err) {
        out.textContent = t().error;
      }
    });
    $("#api-run").click();  // mostra uma resposta real logo de cara
  }

  // ------------------------------------------------------------------ boot
  async function renderAll() {
    applyI18n();
    await Promise.all([lineage(), p1Charts(), p1Paridade(), p1Quality(), p2(), p3()]);
  }

  function bind() {
    $("#lang-toggle").addEventListener("click", () => {
      state.lang = state.lang === "en" ? "pt" : "en";
      try { localStorage.setItem("lang", state.lang); } catch (_) { /* ignora */ }
      renderAll();
    });
    $("#p1-produto").addEventListener("change", (e) => { state.produto = e.target.value; p1Charts(); });
    document.querySelectorAll(".seg button").forEach((b) => b.addEventListener("click", () => {
      document.querySelectorAll(".seg button").forEach((x) => x.classList.toggle("on", x === b));
      state.ordem = b.dataset.ordem;
      p1Ranking();
    }));
    $("#p3-cliente").addEventListener("change", (e) => { state.cliente = e.target.value; p3Timeline(); });
    let timer;
    window.addEventListener("resize", () => { clearTimeout(timer); timer = setTimeout(() => charts.forEach((c) => c.resize()), 150); });
    const links = [];
    if (PROFILE.linkedin) links.push(`<a href="${PROFILE.linkedin}" target="_blank" rel="noopener">LinkedIn</a>`);
    if (PROFILE.email) links.push(`<a href="mailto:${PROFILE.email}">${PROFILE.email}</a>`);
    $("#profile-links").innerHTML = links.join(" ");
  }

  document.addEventListener("DOMContentLoaded", () => {
    bind();
    apiConsole();
    renderAll();
  });
})();
