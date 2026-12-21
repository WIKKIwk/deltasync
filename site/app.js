"use strict";
const engines = {delta: "DeltaSync", electric: "ElectricSQL", supabase: "Supabase Realtime"};
const element = id => document.getElementById(id);
const controls = [...document.querySelectorAll("#filters select")];
const metric = element("metric"), change = element("change");
const params = new URLSearchParams(location.search);
for (const control of controls) {
  const requested = params.get(control.id);
  if ([...control.options].some(o => o.value === requested)) control.value = requested;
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
  const clients = element("n").value;
  const key = metric.value;
  const scope = key in data[clients].delta.run ? "run" : change.value;
  change.disabled = scope === "run";
  change.closest("label").hidden = change.disabled;
  const label = scope === "run" ? "Whole run" : change.selectedOptions[0].text;
  element("heading").textContent = [metric.selectedOptions[0].text + " (" + unit(key) + ")",
    label, Number(clients).toLocaleString("en-US") + " subscribers"].join(" · ");
  element("context").textContent = describe(key);
  const values = element("values");
  values.replaceChildren();
  const fmt = new Intl.NumberFormat("en-US", {maximumFractionDigits:3});
  for (const [id, title] of Object.entries(engines)) {
    const samples = data[clients][id][scope][key];
    const median = [...samples].sort((a,b)=>a-b)[1];
    const row = values.insertRow();
    const heading = document.createElement("th");
    heading.scope = "row";
    heading.textContent = title;
    row.append(heading);
    for (const value of [...samples, median]) row.insertCell().textContent = fmt.format(value);
  }
  const url = new URL(location.href);
  url.search = new URLSearchParams(controls.map(control => [control.id, control.value]));
  url.hash = "observations";
  element("share").href = url;
  return url;
}

fetch("data.json").then(response => {
  if (!response.ok) throw new Error(response.status);
  return response.json();
}).then(data => {
  show(data);
  for (const id of ["filters", "estimates", "share"]) element(id).hidden = false;
  for (const control of controls) {
    control.onchange = () => history.replaceState(null, "", show(data));
  }
  // Preserve links to the original comparison, which used query parameters alone.
  if (location.hash === "#observations" || (!location.hash && params.has("metric"))) {
    element("observations").scrollIntoView();
  }
}).catch(() => {
  element("estimates").hidden = false;
  element("heading").textContent = "Trial estimates unavailable. Download the CSV below.";
});
