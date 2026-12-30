// SPDX-License-Identifier: Apache-2.0
// The scenario console's page. Plain JavaScript, no build step; every element is made
// with h(), never from HTML text, so nothing a scenario says can become markup.
"use strict";

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") el.className = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "value") el.value = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}

async function api(method, path, body) {
  // The header, which another site's page cannot send without the server's leave, says it is this
  // page.
  const res = await fetch(path, {
    method,
    headers: { "Content-Type": "application/json", "X-Console": "1" },
    body: body === undefined ? undefined : JSON.stringify(body),
    credentials: "same-origin",
  });
  const data = await res.json().catch(() => ({ error: res.statusText }));
  if (!res.ok) throw new Error(data.error || res.statusText);
  return data;
}

function toast(text, bad) {
  const t = document.getElementById("toast");
  t.textContent = text;
  t.className = "toast" + (bad ? " bad" : "");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.add("hidden"), bad ? 8000 : 3000);
}

function when(seconds) {
  return seconds ? new Date(seconds * 1000).toLocaleString() : "";
}

function length(seconds) {
  if (seconds === null || seconds === undefined) return "";
  seconds = Math.round(seconds);
  const hh = Math.floor(seconds / 3600), mm = Math.floor((seconds % 3600) / 60), ss = seconds % 60;
  return (hh ? hh + " h " : "") + (hh || mm ? mm + " min " : "") + ss + " s";
}

function rate(n) {
  if (n === null || n === undefined) return "";
  if (n >= 1e6) return (n / 1e6).toFixed(n % 1e6 ? 1 : 0) + " M/s";
  if (n >= 1e3) return (n / 1e3).toFixed(n % 1e3 ? 1 : 0) + " k/s";
  return n + "/s";
}

// ---------------------------------------------------------------------------------------------
// TOML literals: the model keeps every value as the file writes it
// ---------------------------------------------------------------------------------------------

function cpusText(lit) {
  // "[8, 9, 10, 7]" as "8-10,7"
  let list;
  try { list = JSON.parse(lit); } catch { return lit; }
  if (!Array.isArray(list)) return lit;
  const out = [];
  for (let i = 0; i < list.length; ) {
    let j = i;
    while (j + 1 < list.length && list[j + 1] === list[j] + 1) j++;
    out.push(j > i + 1 ? `${list[i]}-${list[j]}` : list.slice(i, j + 1).join(","));
    i = j + 1;
  }
  return out.join(",");
}

function cpusLiteral(text) {
  const out = [];
  for (const part of text.split(",").map((s) => s.trim()).filter(Boolean)) {
    const m = part.match(/^(\d+)-(\d+)$/);
    if (m) for (let c = +m[1]; c <= +m[2]; c++) out.push(c);
    else if (/^\d+$/.test(part)) out.push(+part);
    else throw new Error(`${part}: not a CPU or a range`);
  }
  return "[" + out.join(", ") + "]";
}

// The value an input shows for a literal of a row.
function shown(row, lit) {
  if (lit === undefined || lit === null) return "";
  switch (row.kind) {
    case "choice": case "text": case "unsigned64":
      try { return JSON.parse(lit); } catch { return lit; }
    case "cpus": return cpusText(lit);
    default: return lit;
  }
}

// The literal an input's text writes, or an Error saying why it cannot.
function written(row, text) {
  text = String(text).trim();
  switch (row.kind) {
    case "bool":
      if (text !== "true" && text !== "false") throw new Error("true or false");
      return text;
    case "integer": {
      if (!/^-?\d+$/.test(text)) throw new Error("a whole number");
      const n = Number(text);
      if (row.min !== undefined && (n < row.min || n > row.max)) throw new Error(row.takes);
      if (row.constraint === "power_of_two" && (n <= 0 || (n & (n - 1)) !== 0)) throw new Error(row.takes);
      return text;
    }
    case "real": {
      const n = Number(text);
      if (text === "" || Number.isNaN(n)) throw new Error("a number");
      if (row.min !== undefined && row.min !== null && (n < row.min || n > row.max)) throw new Error(row.takes);
      return /[.eE]/.test(text) ? text : text + ".0";
    }
    case "choice":
      if (row.choices && !row.choices.includes(text)) throw new Error(row.takes);
      return JSON.stringify(text);
    case "cpus": return cpusLiteral(text);
    default: return JSON.stringify(text);
  }
}

// ---------------------------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------------------------

const app = { settings: null, rows: new Map(), state: null, timer: null };

async function settings() {
  if (!app.settings) {
    app.settings = await api("GET", "/api/settings");
    for (const r of app.settings.settings) app.rows.set(r.path, r);
  }
  return app.settings;
}

async function refreshState() {
  try {
    app.state = await api("GET", "/api/state");
    const pill = document.getElementById("state");
    pill.textContent = app.state.busy ? "running: " + app.state.busy : "idle";
    pill.className = "pill" + (app.state.busy ? " live" : "");
    pill.onclick = app.state.busy ? () => (location.hash = "#/run/" + app.state.busy) : null;
    document.getElementById("grafana").href = app.state.grafana;
  } catch (e) {
    document.getElementById("state").textContent = "no answer";
  }
}

function page(...children) {
  clearInterval(app.timer);
  const main = document.getElementById("main");
  main.replaceChildren(...children);
}

function nav(which) {
  for (const a of document.querySelectorAll("[data-nav]")) {
    a.classList.toggle("on", a.dataset.nav === which);
  }
}

// ---------------------------------------------------------------------------------------------
// The scenarios
// ---------------------------------------------------------------------------------------------

function badges(s) {
  return h("span", { class: "badges" },
    s.journal ? h("span", { class: "badge warn" }, "journal") : null,
    s.replicated ? h("span", { class: "badge warn" }, "replicated") : null,
    s.tape ? h("span", { class: "badge" }, "tape") : null,
    s.runner && s.runner !== "oeme_bench" ? h("span", { class: "badge two" }, "two hosts") : null);
}

async function showScenarios() {
  nav("scenarios");
  const list = await api("GET", "/api/scenarios");
  const rows = list.map((s) => h("tr", { class: "click", onclick: () => (location.hash = "#/scenario/" + s.id) },
    h("td", {}, h("b", {}, s.name), s.id.startsWith("mine:") ? h("span", { class: "badge mine" }, "variant") : null),
    h("td", { class: "mono" }, s.file || ""),
    h("td", {}, s.runner || ""),
    h("td", { class: "num" }, s.duration ? length(s.duration) : ""),
    h("td", { class: "num" }, rate(s.rate)),
    h("td", {}, badges(s)),
    h("td", { class: "about" }, s.error ? h("span", { class: "bad" }, s.error) : s.about)));
  page(h("h1", {}, "Scenarios"),
    h("p", { class: "muted" }, "The library in bench/scenarios and the console's own variants. Open one to read and change its settings, check it and run it."),
    h("table", { class: "list" },
      h("thead", {}, h("tr", {}, ["Name", "File", "Runner", "Length", "Rate", "", "What it shows"].map((t) => h("th", {}, t)))),
      h("tbody", {}, rows)));
}

function clone(x) { return JSON.parse(JSON.stringify(x)); }

async function showScenario(sid) {
  nav("scenarios");
  const [table, sc] = await Promise.all([settings(), api("GET", "/api/scenarios/" + encodeURIComponent(sid))]);
  const base = sc.model;
  const model = clone(base);
  const runner = () => { try { return JSON.parse(model.sections.scenario?.runner ?? '"oeme_bench"'); } catch { return "oeme_bench"; } };
  let showAll = false, filter = "";
  const options = { cycles: 10, mode: "kill" };

  const result = h("div", { class: "result" });
  const body = h("div");

  function lit(path) {
    const [section, key] = [path.slice(0, path.indexOf(".")), path.slice(path.indexOf(".") + 1)];
    return model.sections[section]?.[key];
  }
  function baseLit(path) {
    const [section, key] = [path.slice(0, path.indexOf(".")), path.slice(path.indexOf(".") + 1)];
    return base.sections[section]?.[key];
  }
  function put(path, literal) {
    const i = path.indexOf("."), section = path.slice(0, i), key = path.slice(i + 1);
    if (literal === undefined) {
      if (model.sections[section]) {
        delete model.sections[section][key];
        if (!Object.keys(model.sections[section]).length) delete model.sections[section];
      }
    } else {
      (model.sections[section] ||= {})[key] = literal;
    }
  }

  function input(row, current, onchange) {
    const value = shown(row, current ?? row.default);
    let el;
    if (row.kind === "bool" || row.kind === "choice") {
      const choices = row.kind === "bool" ? ["true", "false"] : row.choices;
      el = h("select", {}, choices.map((c) => h("option", { value: c, selected: c === value }, c)));
    } else {
      el = h("input", { type: "text", value: value, spellcheck: "false", class: row.kind === "text" ? "wide" : "" });
    }
    if (current === undefined) el.classList.add("default");
    el.addEventListener("change", () => {
      try {
        onchange(written(row, el.value));
        el.classList.remove("invalid");
        el.title = "";
      } catch (e) {
        el.classList.add("invalid");
        el.title = e.message;
        toast(row.path + ": " + e.message, true);
      }
    });
    return el;
  }

  function settingRow(row) {
    const current = lit(row.path), before = baseLit(row.path);
    const changed = current !== before;
    return h("tr", { class: changed ? "changed" : current !== undefined ? "set" : "" },
      h("td", { class: "mono key", title: row.path }, row.path.slice(row.path.indexOf(".") + 1)),
      h("td", {}, input(row, current, (l) => { put(row.path, l); render(); })),
      h("td", { class: "small" },
        current !== undefined ? h("button", { class: "mini", title: "Back to the default: the file leaves it out", onclick: () => { put(row.path, undefined); render(); } }, "default") : null,
        changed ? h("button", { class: "mini", title: "Back to the file's value", onclick: () => { put(row.path, before); render(); } }, "undo") : null),
      h("td", { class: "small muted" }, changed ? "file: " + (before === undefined ? "(default)" : shown(row, before)) : current === undefined ? "default" : ""),
      h("td", { class: "small" }, h("div", {}, row.description), h("div", { class: "muted" }, row.class + "; " + row.takes)));
  }

  function sections() {
    const bySection = new Map();
    for (const row of table.settings) {
      const section = row.path.slice(0, row.path.indexOf("."));
      if (!bySection.has(section)) bySection.set(section, []);
      bySection.get(section).push(row);
    }
    // A key the file has that the table does not: shown as text, so that nothing is lost.
    for (const [section, keys] of Object.entries(model.sections)) {
      for (const key of Object.keys(keys)) {
        const path = section + "." + key;
        if (!app.rows.has(path)) {
          if (!bySection.has(section)) bySection.set(section, []);
          bySection.get(section).push({ path, kind: "raw", takes: "a TOML value", class: "?", description: "Not in the benchmark's table." });
        }
      }
    }
    const out = [];
    const f = filter.toLowerCase();
    for (const [section, rows] of bySection) {
      const visible = rows.filter((r) => {
        const inModel = lit(r.path) !== undefined || baseLit(r.path) !== undefined;
        const matches = !f || r.path.toLowerCase().includes(f) || (r.description || "").toLowerCase().includes(f);
        return matches && (showAll || f || inModel);
      });
      if (!visible.length) continue;
      out.push(h("tbody", {}, h("tr", { class: "section" }, h("td", { colspan: 5 }, `[${section}]`)),
        visible.map((r) => r.kind === "raw" ? rawRow(r) : settingRow(r))));
    }
    return h("table", { class: "settings" }, out);
  }

  function rawRow(row) {
    const el = h("input", { type: "text", value: lit(row.path) ?? "", class: "wide mono" });
    el.addEventListener("change", () => put(row.path, el.value.trim() === "" ? undefined : el.value.trim()));
    return h("tr", { class: "set" }, h("td", { class: "mono key" }, row.path), h("td", { colspan: 4 }, el));
  }

  function arrayTable(name, rows, columns) {
    const list = model[name];
    const header = h("tr", {}, columns.map((c) => h("th", { title: c.description }, c.path.split(".")[1])), h("th"));
    const body = list.map((entry, i) => h("tr", {},
      columns.map((c) => {
        const key = c.path.split(".")[1];
        if (name === "criteria" && key === "measure") {
          const el = h("input", { type: "text", value: shown(c, entry[key]), list: "measures", class: "mono" });
          el.addEventListener("change", () => { entry[key] = JSON.stringify(el.value.trim()); });
          return h("td", {}, el);
        }
        const el = input(c, entry[key], (l) => { entry[key] = l; });
        const clear = h("button", { class: "mini", title: "Leave it out", onclick: () => { delete entry[key]; render(); } }, "×");
        return h("td", {}, el, entry[key] !== undefined && name === "criteria" && key !== "measure" ? clear : null);
      }),
      h("td", {}, h("button", { class: "mini", onclick: () => { list.splice(i, 1); render(); } }, "remove"))));
    return h("div", { class: "array" },
      h("h3", {}, name === "criteria" ? "Criteria" : "Timeline"),
      h("table", { class: "rows" }, h("thead", {}, header), h("tbody", {}, body)),
      h("button", { onclick: () => { list.push(name === "criteria" ? { measure: '""' } : { at_s: "0.0", action: '"snapshot"' }); render(); } }, "+ add"));
  }

  async function check() {
    result.replaceChildren(h("p", { class: "muted" }, "checking…"));
    try {
      const r = await api("POST", `/api/scenarios/${encodeURIComponent(sid)}/check`, { model });
      result.replaceChildren(
        r.ok ? h("p", { class: "good" }, "The benchmark reads it without an error.") : h("div", {}, h("p", { class: "bad" }, "The benchmark refuses it:"), h("ul", {}, r.errors.map((e) => h("li", { class: "mono" }, e)))),
        estimateView(r.estimate));
    } catch (e) {
      result.replaceChildren(h("p", { class: "bad" }, e.message));
    }
  }

  async function run() {
    const what = differences().length ? "with " + differences().length + " change(s)" : "as the file says";
    if (!confirm(`Run ${sc.model.sections.scenario?.name ?? sid} ${what}?`)) return;
    try {
      const r = await api("POST", `/api/scenarios/${encodeURIComponent(sid)}/run`, { model, options });
      location.hash = "#/run/" + r.id;
      refreshState();
    } catch (e) {
      toast(e.message, true);
    }
  }

  async function saveAs() {
    const name = prompt("The variant's name (letters, digits, '.', '_', '-'):", sid.split(":")[1] + "-variant");
    if (!name) return;
    try {
      const r = await api("POST", `/api/scenarios/${encodeURIComponent(sid)}/save`, { model, name });
      toast("Saved as " + r.id);
      location.hash = "#/scenario/" + r.id;
    } catch (e) {
      toast(e.message, true);
    }
  }

  async function remove() {
    if (!confirm(`Delete the variant ${sid}?`)) return;
    try {
      await api("DELETE", "/api/scenarios/" + encodeURIComponent(sid));
      location.hash = "#/";
    } catch (e) {
      toast(e.message, true);
    }
  }

  function differences() {
    const out = [];
    const all = new Set([...Object.keys(base.sections), ...Object.keys(model.sections)]);
    for (const section of all) {
      const keys = new Set([...Object.keys(base.sections[section] || {}), ...Object.keys(model.sections[section] || {})]);
      for (const key of keys) {
        const a = base.sections[section]?.[key], b = model.sections[section]?.[key];
        if (a !== b) out.push(`${section}.${key}: ${a ?? "(default)"} → ${b ?? "(default)"}`);
      }
    }
    for (const name of ["criteria", "timeline"]) {
      if (JSON.stringify(base[name]) !== JSON.stringify(model[name])) out.push(`[[${name}]] changed`);
    }
    return out;
  }

  function render() {
    const diffs = differences();
    const failover = runner() === "oeme_failover";
    const search = h("input", { type: "search", placeholder: "filter settings…", value: filter });
    search.addEventListener("input", () => { filter = search.value; render(); search.focus(); });
    body.replaceChildren(
      h("div", { class: "toolbar" },
        h("button", { onclick: check }, "Check"),
        h("button", { onclick: saveAs }, "Save as variant…"),
        sid.startsWith("mine:") ? h("button", { onclick: remove }, "Delete variant") : null,
        h("button", { onclick: () => { Object.assign(model, clone(base)); render(); }, disabled: !diffs.length }, "Undo all"),
        h("span", { class: "spacer" }),
        h("button", { class: "primary", onclick: run, disabled: !!app.state?.busy, title: app.state?.busy ? "a run is running" : "" }, "Run")),
      diffs.length ? h("div", { class: "diffs" }, h("b", {}, "This run's overrides: "), diffs.map((d) => h("span", { class: "mono chip" }, d))) : null,
      result,
      failover ? h("div", { class: "options" }, h("h3", {}, "The failover bed"),
        h("label", {}, "mode ", (() => { const s = h("select", {}, ["kill", "cut", "cut2", "isolate"].map((m) => h("option", { value: m, selected: m === options.mode }, m))); s.addEventListener("change", () => (options.mode = s.value)); return s; })()),
        h("label", {}, " cycles ", (() => { const i = h("input", { type: "number", min: 1, max: 1000, value: options.cycles }); i.addEventListener("change", () => (options.cycles = +i.value)); return i; })())) : null,
      h("div", { class: "toolbar" }, search,
        h("label", { class: "small" }, (() => { const c = h("input", { type: "checkbox", checked: showAll }); c.addEventListener("change", () => { showAll = c.checked; render(); }); return c; })(), " every setting, the defaults too")),
      sections(),
      arrayTable("criteria", model.criteria, table.criteria),
      arrayTable("timeline", model.timeline, table.timeline));
  }

  const measures = h("datalist", { id: "measures" }, table.measures.map((m) => h("option", { value: m.name }, `${m.name} (${m.unit}) ${m.what}`)));
  page(
    h("p", {}, h("a", { href: "#/" }, "← Scenarios")),
    h("h1", {}, base.sections.scenario?.name ? JSON.parse(base.sections.scenario.name) : sid),
    h("p", {}, base.sections.scenario?.about ? JSON.parse(base.sections.scenario.about) : ""),
    h("p", { class: "muted mono" }, sc.file),
    sc.header ? h("details", {}, h("summary", {}, "The file's notes"), h("pre", { class: "header" }, sc.header)) : null,
    measures, body);
  render();
}

function estimateView(e) {
  if (!e) return null;
  const parts = [`${length(e.duration_s)} at ${rate(e.rate)}`];
  if (e.journaled) parts.push(`journaled: about ${e.written_gb} GB written${e.hosts > 1 ? " on each of 2 hosts" : ""}`);
  else parts.push("nothing written to the drive");
  return h("p", { class: e.refused ? "bad" : "muted" }, parts.join("; ") + (e.refused ? ". Refused: " + e.refused : "."));
}

// ---------------------------------------------------------------------------------------------
// The runs
// ---------------------------------------------------------------------------------------------

function verdict(r) {
  if (r.state === "running") return h("span", { class: "badge live" }, "running");
  if (r.passed === true) return h("span", { class: "badge good" }, "PASS");
  if (r.passed === false) return h("span", { class: "badge bad" }, "FAIL");
  return h("span", { class: "badge" }, r.state);
}

async function showRuns() {
  nav("runs");
  const list = await api("GET", "/api/runs");
  page(h("h1", {}, "Runs"),
    list.length ? h("table", { class: "list" },
      h("thead", {}, h("tr", {}, ["Run", "Scenario", "Started", "Length", "", "Overrides"].map((t) => h("th", {}, t)))),
      h("tbody", {}, list.map((r) => h("tr", { class: "click", onclick: () => (location.hash = "#/run/" + r.id) },
        h("td", { class: "mono" }, r.id), h("td", {}, r.name || r.scenario), h("td", {}, when(r.started)),
        h("td", { class: "num" }, length((r.ended || Date.now() / 1000) - r.started)), h("td", {}, verdict(r)),
        h("td", { class: "small mono" }, (r.overrides || []).join("; ")))))) : h("p", { class: "muted" }, "No run yet."));
}

async function showRun(rid) {
  nav("runs");
  const head = h("div"), output = h("pre", { class: "output" }), verdicts = h("div");
  let follow = true;
  output.addEventListener("scroll", () => { follow = output.scrollTop + output.clientHeight >= output.scrollHeight - 20; });

  async function load() {
    let r;
    try { r = await api("GET", "/api/runs/" + encodeURIComponent(rid)); } catch (e) { head.replaceChildren(h("p", { class: "bad" }, e.message)); return; }
    head.replaceChildren(
      h("h1", {}, r.name || r.scenario, " ", verdict(r)),
      h("p", { class: "mono muted" }, r.id, " · ", r.runner, r.unit ? " · unit " + r.unit : ""),
      h("div", { class: "toolbar" },
        h("a", { class: "button primary", href: r.grafana, target: "_blank", rel: "noopener" }, "Grafana ↗"),
        r.state === "running" ? h("button", { class: "danger", onclick: async () => {
          if (!confirm("Stop " + rid + "?")) return;
          try { await api("POST", `/api/runs/${encodeURIComponent(rid)}/stop`); toast("Stopping"); } catch (e) { toast(e.message, true); }
        } }, "Stop") : null,
        h("a", { class: "button", href: "#/scenario/" + r.scenario }, "Open the scenario")),
      h("table", { class: "facts" }, h("tbody", {},
        h("tr", {}, h("th", {}, "Started"), h("td", {}, when(r.started))),
        h("tr", {}, h("th", {}, "Length"), h("td", {}, length((r.ended || Date.now() / 1000) - r.started))),
        r.exit ? h("tr", {}, h("th", {}, "Ended"), h("td", { class: "mono" }, r.exit)) : null,
        h("tr", {}, h("th", {}, "Overrides"), h("td", { class: "mono small" }, (r.overrides || []).join("\n") || "none")),
        h("tr", {}, h("th", {}, "Drives"), h("td", {}, estimateView(r.estimate))),
        r.kind ? h("tr", {}, h("th", {}, "Pinning"), h("td", {}, r.kind)) : null)));
    verdicts.replaceChildren(r.verdicts?.length ? h("div", {}, h("h3", {}, "Criteria"),
      h("table", { class: "rows" }, h("tbody", {}, r.verdicts.map((v) => h("tr", {},
        h("td", {}, v.pass ? h("span", { class: "badge good" }, "pass") : h("span", { class: "badge bad" }, "fail")),
        h("td", { class: "mono" }, v.text || `${v.measure} = ${v.value ?? "none"}` + (v.at_least !== undefined && v.at_least !== null ? ` ≥ ${v.at_least}` : "") + (v.at_most !== undefined && v.at_most !== null ? ` ≤ ${v.at_most}` : ""))))))) : "");
    output.textContent = r.output || "(nothing printed yet)";
    if (follow) output.scrollTop = output.scrollHeight;
    if (r.state !== "running") clearInterval(app.timer);
  }

  page(h("p", {}, h("a", { href: "#/runs" }, "← Runs")), head, verdicts, h("h3", {}, "Output"), output);
  await load();
  app.timer = setInterval(() => { load(); refreshState(); }, 2000);
}

// ---------------------------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------------------------

async function route() {
  const [, what, ...rest] = location.hash.split("/");
  const arg = decodeURIComponent(rest.join("/"));
  try {
    if (what === "scenario") await showScenario(arg);
    else if (what === "runs") await showRuns();
    else if (what === "run") await showRun(arg);
    else await showScenarios();
  } catch (e) {
    page(h("p", { class: "bad" }, e.message));
  }
}

function boot() {
  window.addEventListener("hashchange", route);
  refreshState();
  setInterval(refreshState, 10000);
  route();
}

boot();
