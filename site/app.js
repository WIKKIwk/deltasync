"use strict";
const engines = [
  ["delta", "DeltaSync", "#059669"],
  ["electric", "ElectricSQL", "#596ac9"],
  ["supabase", "Supabase Realtime", "#bd6c2f"]
];
const element = id => document.getElementById(id);
const metric = element("metric"), change = element("change");
const buttons = [...document.querySelectorAll("[data-n]")];
const params = new URLSearchParams(location.search);
let clients = buttons.some(b => b.dataset.n === params.get("n")) ? params.get("n") : "2000";
for (const control of [metric, change]) {
  if ([...control.options].some(o => o.value === params.get(control.id))) {
    control.value = params.get(control.id);
  }
}
const unit = key => {
  if (key.endsWith("_mem") || key === "mib") return "MiB";
  if (key.endsWith("_cpu")) return "%";
  return ({sql:"calls",bytes:"B",server_seconds:"s"})[key] || "ms";
};
const describe = key => {
  if (key.endsWith("_mem")) return "Largest of 32 container readings per run, including file cache.";
  if (key.endsWith("_cpu")) return "Mean CPU during the workload. 100% equals one logical core.";
  return ({
    bytes:"Mean uncompressed JSON for one complete change per reader, excluding control messages.",
    mib:"Total update JSON sent across 30 transactions to all readers.",
    sql:"Top-level statements in the database, including background work. WAL processing is only partly visible.",
    write:"Time for the SQL update to return to the writer.",
    join:"Time to open all subscriptions with up to 48 simultaneous handshakes. Warm-up follows this step.",
    server_seconds:"Total server CPU time across all cores for the 30 transactions.",
    last:"95th percentile of each transaction’s slowest reader. For five batches or moves, this is the maximum."
  })[key] || "SQL submission to receipt of every required row per reader, including any wait between messages.";
};
function show(data) {
  const key = metric.value;
  const scope = key in data[clients].delta.run ? "run" : change.value;
  const label = scope === "run" ? "Whole run" : change.selectedOptions[0].text;
  change.disabled = scope === "run";
  change.closest("label").hidden = change.disabled;
  for (const b of buttons) b.setAttribute("aria-pressed", b.dataset.n === clients);
  const url = new URL(location.href);
  url.search = new URLSearchParams({n:clients,metric:key,change:change.value});
  history.replaceState(null, "", url);
  element("share").href = url;
  element("heading").textContent = metric.selectedOptions[0].text + " · " + label;
  element("context").textContent = describe(key);
  const series = engines.map(([id,title,color]) => {
    const points = data[clients][id][scope][key];
    return {title, color, points, middle:[...points].sort((a,b)=>a-b)[1]};
  });
  const max = Math.max(...series.flatMap(s => s.points));
  const fmt = n => n.toLocaleString("en-US", {maximumFractionDigits:key === "sql" ? 0 : 3});
  const suffix = unit(key);
  const bars = element("bars"), values = element("values");
  bars.replaceChildren();
  values.replaceChildren();
  for (const {title, color, points, middle} of series) {
    const row = document.createElement("div");
    row.className = "label";
    row.textContent = title;
    const strong = document.createElement("strong");
    strong.textContent = fmt(middle) + " " + suffix;
    row.append(strong);
    const track = document.createElement("div");
    track.className = "track";
    track.style.setProperty("--tone",color);
    const bar = document.createElement("b");
    bar.style.width = (middle/max*100) + "%";
    track.append(bar);
    const tr = values.insertRow();
    const head = document.createElement("th");
    head.scope = "row";
    head.textContent = title;
    tr.append(head);
    points.forEach((p, i) => {
      const dot = document.createElement("i");
      dot.style.left = (p/max*100) + "%";
      dot.title = "Trial " + (i+1) + " · " + fmt(p) + " " + suffix;
      track.append(dot);
      tr.insertCell().textContent = fmt(p);
    });
    bars.append(row, track);
  }
}
fetch("data.json").then(r => {
  if (!r.ok) throw new Error(r.status);
  return r.json();
}).then(data => {
  for (const b of buttons) b.onclick = () => { clients = b.dataset.n; show(data); };
  metric.onchange = change.onchange = () => show(data);
  show(data);
}).catch(() => {element("heading").textContent = "Results unavailable. See the linked report.";});
