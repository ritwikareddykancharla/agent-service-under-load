/* Reads the benchmark output (data/results.json and data/runs/*.json) and draws the page.
   No build step and no chart library: plain DOM and SVG. Nothing here contains a measured
   number; every figure comes from the files written by bench/run_bench.py. */
(() => {
  "use strict";
  const SVG = "http://www.w3.org/2000/svg";
  const SYSTEMS = [
    { id: "protected", label: "Service" },
    { id: "baseline", label: "Naive baseline" },
  ];
  const STATE_NAMES = { 0: "closed", 1: "half-open", 2: "open", 3: "degraded" };
  const state = { results: null, scenario: null, pct: "p95", runs: {}, hoverT: null };

  const $ = (id) => document.getElementById(id);
  const el = (tag, attrs = {}, text) => {
    const node = document.createElementNS(SVG, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const h = (tag, attrs = {}, text) => {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (k === "class") node.className = v;
      else node.setAttribute(k, v);
    }
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const fmt = (v, digits = 2, unit = "") => (v === null || v === undefined || Number.isNaN(v) ? "n/a" : `${Number(v).toFixed(digits)}${unit}`);
  const fmtInt = (v) => (v === null || v === undefined ? "n/a" : Math.round(v).toLocaleString("en-US"));
  const fmtPct = (v, digits = 1) => (v === null || v === undefined ? "n/a" : `${(v * 100).toFixed(digits)}%`);

  /* ---------- theme ---------- */
  const themeButton = $("theme");
  const themeParam = new URLSearchParams(location.search).get("theme");
  if (themeParam === "light" || themeParam === "dark") document.documentElement.dataset.theme = themeParam;
  const currentTheme = () =>
    document.documentElement.dataset.theme || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  const syncThemeButton = () => {
    themeButton.textContent = currentTheme() === "dark" ? "Light theme" : "Dark theme";
  };
  themeButton.addEventListener("click", () => {
    document.documentElement.dataset.theme = currentTheme() === "dark" ? "light" : "dark";
    syncThemeButton();
  });
  syncThemeButton();

  /* ---------- data ---------- */
  const getJSON = async (path) => {
    const resp = await fetch(path, { cache: "no-cache" });
    if (!resp.ok) throw new Error(`${path}: HTTP ${resp.status}`);
    return resp.json();
  };
  const summaryOf = (scenario, system) => state.results.runs.find((r) => r.scenario === scenario && r.system === system);
  const loadRun = async (scenario, system) => {
    const key = `${scenario}__${system}`;
    if (!state.runs[key]) state.runs[key] = await getJSON(`data/runs/${key}.json`);
    return state.runs[key];
  };

  /* ---------- timeline ---------- */
  const niceMax = (v) => {
    if (!(v > 0)) return 1;
    const mag = 10 ** Math.floor(Math.log10(v));
    for (const m of [1, 1.5, 2, 3, 4, 5, 6, 8, 10]) if (v <= m * mag) return m * mag;
    return 10 * mag;
  };
  const linePath = (xs, ys, x, y) => {
    let d = "";
    let pen = false;
    for (let i = 0; i < xs.length; i++) {
      if (ys[i] === null || ys[i] === undefined) { pen = false; continue; }
      d += `${pen ? "L" : "M"}${x(xs[i]).toFixed(1)} ${y(ys[i]).toFixed(1)}`;
      pen = true;
    }
    return d;
  };

  function drawTimeline(runs) {
    const host = $("timeline");
    host.querySelectorAll("svg").forEach((n) => n.remove());
    const [prot, base] = runs;
    const duration = prot.duration_s;
    const tMax = duration + 12;
    const narrow = host.clientWidth < 620;
    const W = narrow ? 620 : 1140;
    const M = { l: narrow ? 40 : 52, r: narrow ? 14 : 92, t: 34 };
    const plotW = W - M.l - M.r;
    const x = (t) => M.l + (t / tMax) * plotW;
    const panelH = narrow ? 104 : 118;
    const gap = 46;
    const tl = (run, key) => run.timeline[key].slice(0, tMax + 1);
    const t = prot.timeline.t.slice(0, tMax + 1);
    const pk = `ttft_${state.pct}_s`;
    const panels = [
      { title: "Sessions completed per second", unit: "arrivals shown dotted", series: [["arrivals", tl(prot, "arrivals"), "Arrivals"], ["protected", tl(prot, "completed_ok")], ["baseline", tl(base, "completed_ok")]] },
      { title: `Time to first token, ${state.pct}`, unit: "seconds, by the second the session arrived", series: [["protected", tl(prot, pk)], ["baseline", tl(base, pk)]] },
      { title: "Sessions that completed in full", unit: "percent of that second's arrivals", pct: true, series: [["protected", tl(prot, "success_rate")], ["baseline", tl(base, "success_rate")]] },
      { title: "Streams open at the clients", unit: "concurrent sessions", series: [["protected", tl(prot, "client_open_streams")], ["baseline", tl(base, "client_open_streams")]] },
    ];
    const laneTop = M.t + panels.length * (panelH + gap);
    const laneH = 18;
    const lanes = [
      ["Provider A breaker", tl(prot, "breaker_a")],
      ["Provider B breaker", tl(prot, "breaker_b")],
    ];
    const H = laneTop + lanes.length * (laneH + 22) + 34;
    const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": `Timeline for ${prot.title}` });

    // fault windows span every panel
    const windows = prot.windows || [];
    windows.forEach((w, i) => {
      svg.append(el("rect", { class: "fault-band", x: x(w.start), y: M.t - 6, width: x(w.end) - x(w.start), height: H - M.t - 22 }));
      svg.append(el("line", { class: "fault-edge", x1: x(w.start), x2: x(w.start), y1: M.t - 6, y2: H - 28 }));
      svg.append(el("line", { class: "fault-edge", x1: x(w.end), x2: x(w.end), y1: M.t - 6, y2: H - 28 }));
      const label = el("text", { class: "fault-label", x: x(w.start) + 3, y: (windows.length > 2 && i % 2 ? 24 : 12) }, narrow && windows.length > 2 ? w.label.split(" ").slice(0, 2).join(" ") : w.label);
      svg.append(label);
    });

    const scales = [];
    panels.forEach((p, pi) => {
      const top = M.t + pi * (panelH + gap) + 26;
      const all = p.series.flatMap((s) => s[1]).filter((v) => v !== null && v !== undefined);
      const max = p.pct ? 1 : niceMax(Math.max(...all, 0.001));
      const y = (v) => top + panelH - (Math.min(v, max) / max) * panelH;
      scales.push({ y, max, top });
      svg.append(el("text", { class: "panel-title", x: M.l, y: top - 12 }, p.title));
      const unit = el("text", { class: "panel-unit", x: M.l, y: top - 12 }, p.unit);
      svg.append(unit);
      requestAnimationFrame(() => {
        const prev = unit.previousSibling;
        if (prev && prev.getComputedTextLength) unit.setAttribute("x", M.l + prev.getComputedTextLength() + 10);
      });
      for (const frac of [0, 0.5, 1]) {
        const yy = top + panelH - frac * panelH;
        svg.append(el("line", { class: frac === 0 ? "baseline-axis" : "gridline", x1: M.l, x2: M.l + plotW, y1: yy, y2: yy }));
        const v = max * frac;
        const text = p.pct ? `${Math.round(v * 100)}%` : v >= 100 ? fmtInt(v) : String(+v.toFixed(2));
        svg.append(el("text", { class: "tick", x: M.l - 6, y: yy + 4, "text-anchor": "end" }, text));
      }
      p.series.forEach(([cls, ys]) => {
        svg.append(el("path", { class: `line ${cls}`, d: linePath(t, ys, x, y) }));
      });
      if (!narrow) {
        // direct labels at the right edge, nudged apart when they would collide
        const ends = p.series.filter((s) => s[0] !== "arrivals").map(([cls, ys]) => {
          let i = Math.min(duration - 1, ys.length - 1);
          while (i > 0 && (ys[i] === null || ys[i] === undefined)) i--;
          return { cls, yy: y(ys[i] ?? 0) };
        }).sort((a, b) => a.yy - b.yy);
        if (ends.length === 2 && ends[1].yy - ends[0].yy < 13) { ends[0].yy -= 6; ends[1].yy = ends[0].yy + 13; }
        ends.forEach((e) => svg.append(el("text", { class: "end-label", x: M.l + plotW + 8, y: e.yy + 4 }, e.cls === "protected" ? "Service" : "Baseline")));
      }
    });

    // breaker lanes (the baseline has no breaker)
    lanes.forEach(([name, states], li) => {
      const top = laneTop + li * (laneH + 22) + 16;
      svg.append(el("text", { class: "lane-label", x: M.l, y: top - 5 }, `${name} (service)`));
      let startIdx = 0;
      for (let i = 1; i <= states.length; i++) {
        if (i === states.length || states[i] !== states[startIdx]) {
          const s = states[startIdx];
          const x0 = x(t[startIdx]);
          const x1 = x(i < t.length ? t[i] : tMax);
          svg.append(el("rect", { class: s === null || s === undefined ? "state-none" : `state-${s}`, x: x0, y: top, width: Math.max(0, x1 - x0 - (i < states.length ? 1 : 0)), height: laneH, rx: 2 }));
          if (s !== null && s !== undefined && x1 - x0 > 52) {
            svg.append(el("text", { class: `lane-state${s === 3 ? " dark-ink" : ""}`, x: x0 + 6, y: top + 13 }, STATE_NAMES[s]));
          }
          startIdx = i;
        }
      }
    });

    // x axis
    const axisY = H - 24;
    const step = tMax > 120 ? 20 : 10;
    for (let s = 0; s <= tMax; s += step) {
      svg.append(el("text", { class: "tick", x: x(s), y: axisY + 12, "text-anchor": "middle" }, `${s}s`));
    }
    const cross = el("line", { class: "crosshair", y1: M.t - 6, y2: H - 28, visibility: "hidden" });
    svg.append(cross);
    const dots = [];
    panels.forEach((p, pi) => p.series.forEach(([cls, ys]) => {
      if (cls === "arrivals") return;
      const dot = el("circle", { class: `dot ${cls}`, r: 4.5, visibility: "hidden" });
      svg.append(dot);
      dots.push({ dot, ys, y: scales[pi].y });
    }));
    host.append(svg);

    const tip = $("tip");
    const show = (sec, clientX) => {
      sec = Math.max(0, Math.min(tMax, Math.round(sec)));
      state.hoverT = sec;
      cross.setAttribute("x1", x(sec)); cross.setAttribute("x2", x(sec)); cross.setAttribute("visibility", "visible");
      dots.forEach(({ dot, ys, y }) => {
        const v = ys[sec];
        if (v === null || v === undefined) { dot.setAttribute("visibility", "hidden"); return; }
        dot.setAttribute("cx", x(sec)); dot.setAttribute("cy", y(v)); dot.setAttribute("visibility", "visible");
      });
      tip.replaceChildren();
      const active = windows.filter((w) => sec >= w.start && sec < w.end).map((w) => w.label);
      tip.append(h("h4", {}, `t = ${sec} s${active.length ? `, ${active.join(", ")}` : ""}`));
      const table = h("table");
      const head = h("tr");
      head.append(h("th", {}, ""));
      for (const sys of SYSTEMS) {
        const th = h("th");
        const sw = h("span", { class: "sw" });
        sw.style.borderColor = `var(--${sys.id})`;
        th.append(sw, document.createTextNode(sys.id === "protected" ? "Service" : "Baseline"));
        head.append(th);
      }
      const thead = h("thead"); thead.append(head); table.append(thead);
      const body = h("tbody");
      const row = (name, a, b) => { const tr = h("tr"); tr.append(h("th", {}, name), h("td", {}, a), h("td", {}, b)); body.append(tr); };
      const P = prot.timeline, B = base.timeline;
      row("Arrivals /s", fmtInt(P.arrivals[sec]), fmtInt(B.arrivals[sec]));
      row("Completed /s", fmtInt(P.completed_ok[sec]), fmtInt(B.completed_ok[sec]));
      row("Rejected /s", fmtInt(P.rejected[sec]), fmtInt(B.rejected[sec]));
      row("Truncated /s", fmtInt(P.truncated[sec] + P.corrupted[sec]), fmtInt(B.truncated[sec] + B.corrupted[sec]));
      row(`TTFT ${state.pct}`, fmt(P[pk][sec], 2, " s"), fmt(B[pk][sec], 2, " s"));
      row("Completed in full", fmtPct(P.success_rate[sec], 0), fmtPct(B.success_rate[sec], 0));
      row("Open streams", fmtInt(P.client_open_streams[sec]), fmtInt(B.client_open_streams[sec]));
      row("Queue depth", fmtInt(P.queue_depth[sec]), "no queue");
      row("Provider calls /s", fmtInt(P.provider_calls_per_s[sec]), fmtInt(B.provider_calls_per_s[sec]));
      row("Breaker A / B", `${STATE_NAMES[P.breaker_a[sec]] ?? "n/a"} / ${STATE_NAMES[P.breaker_b[sec]] ?? "n/a"}`, "none");
      table.append(body);
      tip.append(table);
      tip.hidden = false;
      const hostRect = host.getBoundingClientRect();
      const px = clientX !== undefined ? clientX - hostRect.left : (x(sec) / W) * hostRect.width;
      const tw = tip.offsetWidth;
      tip.style.left = `${Math.max(4, Math.min(hostRect.width - tw - 4, px + 16 + tw > hostRect.width ? px - tw - 16 : px + 16))}px`;
      tip.style.top = "44px";
    };
    const hide = () => { tip.hidden = true; cross.setAttribute("visibility", "hidden"); dots.forEach(({ dot }) => dot.setAttribute("visibility", "hidden")); };
    const secAt = (clientX) => {
      const rect = svg.getBoundingClientRect();
      return (((clientX - rect.left) / rect.width) * W - M.l) / plotW * tMax;
    };
    svg.addEventListener("pointermove", (ev) => show(secAt(ev.clientX), ev.clientX));
    svg.addEventListener("pointerdown", (ev) => show(secAt(ev.clientX), ev.clientX));
    svg.addEventListener("pointerleave", hide);
    host.onkeydown = (ev) => {
      if (ev.key === "ArrowRight" || ev.key === "ArrowLeft") {
        ev.preventDefault();
        show((state.hoverT ?? (windows[0] ? windows[0].start : 0)) + (ev.key === "ArrowRight" ? 1 : -1));
      } else if (ev.key === "Escape") hide();
    };
    host.onblur = hide;
  }

  function drawReadouts(runs) {
    const host = $("readouts");
    host.replaceChildren();
    runs.forEach((run, i) => {
      const s = run.summary;
      const box = h("div", { class: "readout" });
      const title = h("h3");
      title.append(h("span", { class: `key key-${SYSTEMS[i].id}` }), document.createTextNode(SYSTEMS[i].label));
      box.append(title);
      const dl = h("dl");
      const item = (name, value, small) => {
        const wrap = h("div");
        const dd = h("dd", {}, value);
        if (small) dd.append(document.createTextNode(" "), h("small", {}, small));
        wrap.append(h("dt", {}, name), dd);
        dl.append(wrap);
      };
      item("Completed in full", fmtPct(s.success_rate_compliant), `of ${fmtInt(run.outcomes_compliant.offered)}`);
      item(`First token within ${state.results.ttft_objective_s} s, completed`, fmtPct(s.goodput_rate));
      item("TTFT p95", fmt(s.ttft_p95_s, 2, " s"));
      item("Truncated or corrupt", fmtInt(s.truncated_streams + s.corrupted_streams));
      item("Refused at admission", fmtInt(s.rejected_at_admission));
      item("Provider calls per session", fmt(s.retry_amplification, 2, "x"));
      const rec = run.recovery;
      item("Recovery after fault", rec ? (rec.recovered_within_run ? `${rec.recovery_time_s} s` : "not recovered") : "n/a", rec && !rec.recovered_within_run ? `in ${rec.observed_after_fault_s} s observed` : undefined);
      box.append(dl);
      host.append(box);
    });
  }

  /* ---------- results table ---------- */
  const COLUMNS = [
    ["Completed in full", (s) => fmtPct(s.success_rate_compliant), (s) => s.success_rate_compliant, "high"],
    ["Completed, first token within objective", (s) => fmtPct(s.goodput_rate), (s) => s.goodput_rate, "high"],
    ["Completed per second", (s) => fmt(s.ok_per_s, 1), (s) => s.ok_per_s, "high"],
    ["TTFT p50 / p95 / p99, s", (s) => `${fmt(s.ttft_p50_s)} / ${fmt(s.ttft_p95_s)} / ${fmt(s.ttft_p99_s)}`, (s) => s.ttft_p95_s, "low"],
    ["Completion p50 / p95 / p99, s", (s) => `${fmt(s.completion_p50_s, 1)} / ${fmt(s.completion_p95_s, 1)} / ${fmt(s.completion_p99_s, 1)}`, (s) => s.completion_p95_s, "low"],
    ["Truncated or corrupt streams", (s) => fmtInt(s.truncated_streams + s.corrupted_streams), (s) => s.truncated_streams + s.corrupted_streams, "low"],
    ["Refused or failed before first token", (s) => fmtInt(s.rejected_at_admission + s.failed_before_first_chunk), (s) => s.rejected_at_admission + s.failed_before_first_chunk, "low"],
    ["Jain's fairness index", (s) => fmt(s.jain_index, 3), (s) => s.jain_index, "high"],
    ["Worst tenant TTFT p95, s", (s) => fmt(s.tenant_ttft_p95_worst_s), (s) => s.tenant_ttft_p95_worst_s, "low"],
    ["Provider calls per session", (s) => fmt(s.retry_amplification, 2), (s) => s.retry_amplification, "low"],
    ["Recovery time, s", (s, r) => (r.recovery ? (r.recovery.recovered_within_run ? String(r.recovery.recovery_time_s) : `none in ${r.recovery.observed_after_fault_s}`) : "n/a"), (s, r) => (r.recovery ? (r.recovery.recovered_within_run ? r.recovery.recovery_time_s : Infinity) : null), "low"],
    ["Peak memory, MB", (s) => fmt(s.peak_rss_mb, 0), (s) => s.peak_rss_mb, "low"],
    ["Peak open streams", (s) => fmtInt(s.peak_client_open_streams), () => null, null],
  ];

  function drawTable() {
    const table = $("results-table");
    table.replaceChildren();
    const thead = h("thead");
    const hr = h("tr");
    hr.append(h("th", { scope: "col" }, "Fault"), h("th", { scope: "col" }, "System"));
    COLUMNS.forEach(([name]) => hr.append(h("th", { scope: "col" }, name)));
    thead.append(hr);
    table.append(thead);
    const tbody = h("tbody");
    const scenarios = [...new Set(state.results.runs.map((r) => r.scenario))];
    scenarios.forEach((scenario) => {
      const pair = SYSTEMS.map((sys) => summaryOf(scenario, sys.id)).filter(Boolean);
      pair.forEach((run, i) => {
        const tr = h("tr", { class: `${i === pair.length - 1 ? "pair-end" : ""} ${scenario === state.scenario ? "selected" : ""}`.trim() });
        if (i === 0) {
          const th = h("th", { scope: "rowgroup", rowspan: String(pair.length) });
          const button = h("button", { type: "button", title: "Show this run in the timeline" }, run.title);
          button.addEventListener("click", () => { select(scenario); $("run").scrollIntoView({ behavior: "smooth" }); });
          th.append(button);
          tr.append(th);
        }
        const sys = h("td", { class: "sys" });
        sys.append(h("span", { class: `key key-${run.system}` }), document.createTextNode(run.system === "protected" ? "Service" : "Baseline"));
        tr.append(sys);
        COLUMNS.forEach(([, text, value, better]) => {
          const shown = text(run.summary, run);
          const td = h("td", { class: shown === "n/a" ? "na" : "" }, shown);
          if (better && pair.length === 2) {
            const mine = value(run.summary, run);
            const otherRun = pair[1 - i];
            const other = value(otherRun.summary, otherRun);
            if (mine !== null && other !== null && mine !== undefined && other !== undefined && mine !== other) {
              if ((better === "high" && mine > other) || (better === "low" && mine < other)) td.classList.add("better");
            }
          }
          tr.append(td);
        });
        tbody.append(tr);
      });
    });
    table.append(tbody);
    $("results-note").textContent =
      `Bold marks the better value of each pair. "Completed, first token within objective" counts sessions that completed in full and received their first token within ${state.results.ttft_objective_s} s of the request, as a share of all sessions offered; the same objective is applied to both systems. ` +
      "Latency percentiles cover only sessions that received a first token (TTFT) or completed (completion), so read them next to the completion rate. " +
      "Provider calls per session is the retry amplification factor: calls made to providers divided by sessions that reached a provider. " +
      "Recovery time is the first second after the fault ends from which, for five consecutive seconds, at least 99% of arrivals complete and TTFT p95 is within 1.5 times its pre-fault value. " +
      "All rows: scripted model (deterministic simulation).";
  }

  /* ---------- fairness dot plots ---------- */
  function dotplot(hostId, runs, key, opts) {
    const host = $(hostId);
    host.replaceChildren();
    const tenants = runs[0].per_tenant;
    const W = 540, rowH = 19, M = { l: 78, r: 16, t: 8, b: 26 };
    const H = M.t + tenants.length * rowH + M.b;
    const values = runs.flatMap((r) => r.per_tenant.map((t) => t[key])).filter((v) => v !== null && v !== undefined);
    const max = niceMax(Math.max(...values, opts.minMax || 0));
    const x = (v) => M.l + (Math.min(v, max) / max) * (W - M.l - M.r);
    const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": opts.aria });
    for (const frac of [0, 0.25, 0.5, 0.75, 1]) {
      const v = max * frac;
      svg.append(el("line", { class: frac === 0 ? "baseline-axis" : "gridline", x1: x(v), x2: x(v), y1: M.t, y2: H - M.b }));
      svg.append(el("text", { class: "tick", x: x(v), y: H - M.b + 14, "text-anchor": "middle" }, opts.tick(v)));
    }
    if (opts.ref !== undefined) svg.append(el("line", { class: "ref-line", x1: x(opts.ref), x2: x(opts.ref), y1: M.t, y2: H - M.b }));
    const tip = h("div", { class: "tooltip" });
    tip.hidden = true;
    tenants.forEach((tenant, i) => {
      const cy = M.t + i * rowH + rowH / 2;
      const a = tenant[key];
      const b = runs[1].per_tenant[i][key];
      svg.append(el("text", { class: `row-label${tenant.noisy ? " noisy" : ""}`, x: M.l - 8, y: cy + 4, "text-anchor": "end" }, tenant.tenant + (tenant.noisy ? " (20x)" : "")));
      if (a !== null && b !== null) svg.append(el("line", { class: "connector", x1: x(a), x2: x(b), y1: cy, y2: cy }));
      if (b !== null) svg.append(el("circle", { class: "dot baseline", cx: x(b), cy, r: 4.5 }));
      if (a !== null) svg.append(el("circle", { class: "dot protected", cx: x(a), cy, r: 4.5 }));
      const hit = el("rect", { x: 0, y: cy - rowH / 2, width: W, height: rowH, fill: "transparent", tabindex: "0", "aria-label": `${tenant.tenant}: service ${opts.value(a)}, baseline ${opts.value(b)}` });
      const show = () => {
        tip.replaceChildren();
        tip.append(h("h4", {}, `${tenant.tenant}${tenant.noisy ? ", sending 20x its share" : ""}`));
        const table = h("table");
        const add = (name, v) => { const tr = h("tr"); tr.append(h("th", {}, name), h("td", {}, v)); table.append(tr); };
        add("Service", opts.value(a));
        add("Baseline", opts.value(b));
        add("Offered sessions", fmtInt(tenant.offered));
        add("Provisioned rate", `${tenant.rate_limit_rps}/s`);
        tip.append(table);
        tip.hidden = false;
        tip.style.top = `${(cy / H) * host.clientHeight + 14}px`;
        tip.style.left = `${Math.min(host.clientWidth - 250, (M.l / W) * host.clientWidth)}px`;
      };
      hit.addEventListener("pointerenter", show);
      hit.addEventListener("focus", show);
      hit.addEventListener("pointerleave", () => { tip.hidden = true; });
      hit.addEventListener("blur", () => { tip.hidden = true; });
      svg.append(hit);
    });
    host.append(svg, tip);
  }

  function drawFairness(runs) {
    const [p, b] = runs;
    $("fair-sub").textContent =
      `Per tenant, for "${p.title}". Jain's index: service ${fmt(p.summary.jain_index, 3)}, baseline ${fmt(b.summary.jain_index, 3)}. ` +
      "Tenants are listed from largest to smallest share of traffic.";
    dotplot("fair-served", runs, "served_ratio", { minMax: 1, ref: 1, tick: (v) => `${Math.round(v * 100)}%`, value: (v) => fmtPct(v), aria: "Share of entitled sessions completed, per tenant" });
    dotplot("fair-ttft", runs, "ttft_p95_s", { minMax: 1, tick: (v) => `${+v.toFixed(1)}s`, value: (v) => fmt(v, 2, " s"), aria: "Time to first token p95 per tenant" });
  }

  /* ---------- bedrock ---------- */
  async function drawBedrock() {
    const host = $("bedrock-body");
    let data;
    try { data = await getJSON("data/bedrock_check.json"); } catch { host.append(h("p", {}, "Bedrock results: not yet run. Run bench/run_bedrock.sh with AWS credentials to produce them.")); return; }
    const when = new Date(data.run_unix * 1000).toISOString().slice(0, 10);
    const intro = h("p");
    intro.append(document.createTextNode(`Real model calls (Amazon Bedrock Converse stream), run ${when} in ${data.region}; ${data.total_requests} requests, not a load test. Time to first token is measured at the HTTP client, through the whole service path. `));
    host.append(intro);
    const table = h("table");
    const thead = h("thead");
    const hr = h("tr");
    ["Case", "Served by", "Requests", "Completed", "TTFT min", "TTFT p50", "TTFT max"].forEach((n) => hr.append(h("th", {}, n)));
    thead.append(hr);
    const body = h("tbody");
    const names = {
      configured: "As configured",
      fallback_as_primary: "Fallback model as primary",
      forced_mid_stream_failover: "Stream cut after 4 chunks (injected)",
    };
    data.cases.forEach((c) => {
      c.served_by.forEach((g, i) => {
        const tr = h("tr");
        const first = h("td");
        if (i === 0) {
          first.append(document.createTextNode(names[c.case] || c.case), h("br"), h("code", {}, `${c.primary_model_id} > ${c.fallback_model_id}`));
        }
        const modelCell = h("td");
        modelCell.append(h("code", {}, g.models));
        tr.append(first, modelCell, h("td", {}, String(g.requests)), h("td", {}, String(g.completed)), h("td", {}, fmt(g.ttft_min_s, 2, " s")), h("td", {}, fmt(g.ttft_p50_s, 2, " s")), h("td", {}, fmt(g.ttft_max_s, 2, " s")));
        body.append(tr);
      });
    });
    table.append(thead, body);
    const scroll = h("div", { class: "table-scroll", tabindex: "0", role: "region", "aria-label": "Bedrock check table" });
    scroll.style.border = "0";
    scroll.append(table);
    host.append(scroll);
    const notes = data.cases.map((c) => {
      const attempts = Object.entries(c.provider_attempts_by_result).map(([k, v]) => `${k} ${v}`).join(", ");
      return `${names[c.case] || c.case}: ${c.completed} of ${c.requests} completed, ${c.failovers} failovers; provider attempts by result: ${attempts || "none"}.`;
    });
    host.append(h("p", { class: "footnote" }, `${data.total_requests} requests in total. "Served by" is the model that actually produced the stream; "x then y" means the stream started on x and was resumed on y. ${notes.join(" ")}`));
  }

  /* ---------- wiring ---------- */
  async function select(scenario) {
    state.scenario = scenario;
    $("scenario").value = scenario;
    const runs = await Promise.all(SYSTEMS.map((s) => loadRun(scenario, s.id)));
    state.current = runs;
    $("scenario-note").textContent = runs[0].description;
    drawTimeline(runs);
    drawReadouts(runs);
    drawFairness(runs);
    drawTable();
  }

  async function init() {
    try {
      state.results = await getJSON("data/results.json");
    } catch (err) {
      $("provenance").textContent = `Could not load data/results.json (${err.message}). Run bench/run_bench.py to produce it.`;
      return;
    }
    const r = state.results;
    const m = r.machine;
    $("provenance").textContent =
      `All load figures on this page come from the ${r.model}: both providers are simulated, no real model was called. ` +
      "Latency, throughput, memory and recovery times measure this service's own code under that simulation.";
    $("method").textContent =
      `Recorded ${new Date(r.generated_unix * 1000).toISOString().slice(0, 10)} on one machine (${m.cpu}, ${m.logical_cpus} logical CPUs, ${m.memory_gb} GB, Python ${m.python}): ` +
      `one server process and ${r.load_generator_shards} load-generator processes on localhost. Workload: ${fmtInt(r.workload.base_sessions)} seeded sessions over ${r.workload.args.duration} s across ${r.workload.args.tenants} tenants (seed ${r.workload.args.seed}).`;
    const select_ = $("scenario");
    const seen = new Set();
    r.runs.forEach((run) => {
      if (seen.has(run.scenario)) return;
      seen.add(run.scenario);
      select_.append(h("option", { value: run.scenario }, run.title));
    });
    select_.addEventListener("change", () => select(select_.value));
    document.querySelectorAll("#pct button").forEach((button) => {
      button.addEventListener("click", () => {
        state.pct = button.dataset.p;
        document.querySelectorAll("#pct button").forEach((b) => b.setAttribute("aria-checked", String(b === button)));
        if (state.current) drawTimeline(state.current);
      });
    });
    let resizeTimer;
    window.addEventListener("resize", () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => state.current && drawTimeline(state.current), 150); });
    const initial = new URLSearchParams(location.search).get("scenario");
    await select(seen.has(initial) ? initial : (seen.has("combined_timeline") ? "combined_timeline" : [...seen][0]));
    drawBedrock();
  }
  init();
})();
