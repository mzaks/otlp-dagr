import { chart, line, unit, type Line } from "./chart";
import { Feed } from "./feed";
import { flame, type Frame } from "./flame";
import { readLogs, readMetrics, readSpans, series, traces, waterfall, type Log, type Sample, type Series, type Span, type Trace } from "./model";
import { $, clock, h, micros, num, size, svg, tip } from "./ui";

const MB = 1 << 20;
const url = new URL(location.href);
const spans = new Map<string, Feed<Span>>(), logs = new Map<string, Feed<Log>>(), metrics = new Map<string, Feed<Sample>>();
let files: { File: string; Items: number; Batches: number; Size: number }[] = [];
let all = new Map<string, Trace>();
let open = url.searchParams.get("trace") ?? "";
let slowest = true, more = false;
/** The metrics to show first: ?charts=a,b,c */
const first = (url.searchParams.get("charts") ?? "").split(",").filter(Boolean);
const FEW = 6, ROWS = 100;

const services: string[] = [];
const COLORS = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)"];
/** The streams within one chart, which must not look like services. */
const STREAMS = ["var(--s3)", "var(--s4)", "var(--s5)", "var(--s6)"];
/** A service keeps its colour while the page is open; a fifth has none of its own. */
function color(service: string): string {
  if (!services.includes(service)) services.push(service);
  return COLORS[services.indexOf(service)] ?? "var(--dim)";
}

async function json<T>(path: string): Promise<T> {
  const r = await fetch(path);
  if (!r.ok) throw new Error((await r.text()).trim());
  return await r.json() as T;
}

// ---- metrics

function latest(s: Series): number | null {
  const l = line(s, "", "").points;
  for (let i = l.length - 1; i >= 0; i--) if (l[i]!.y !== null) return l[i]!.y;
  return null;
}
let resize: ResizeObserver | null = null;
function drawMetrics(): void {
  const by = new Map<string, Series[]>();
  const every = series([...metrics.values()].flatMap((f) => [...f.tail]));
  for (const s of every) by.set(s.metric, [...(by.get(s.metric) ?? []), s]);
  const find = $<HTMLInputElement>("mfilter").value.trim().toLowerCase();
  const moved = (ss: Series[]): boolean => ss.some((s) => line(s, "", "").points.some((p) => p.y));
  const rank = (n: string): number => first.includes(n) ? first.indexOf(n) : first.length;
  let names = [...by.keys()].filter((n) => n.toLowerCase().includes(find)).sort((a, b) => rank(a) - rank(b) || (a < b ? -1 : 1));
  const usable = names.filter((n) => moved(by.get(n)!));
  names = more || find ? usable : usable.slice(0, first.length || FEW);
  const cards = names.map((name) => {
    const ss = by.get(name)!;
    const own = new Set(ss.map((s) => s.service)).size === ss.length; // one stream a service: its colour
    const shown = ss.slice(0, STREAMS.length);
    const lines: Line[] = shown.map((s, i) => line(s, own ? s.service : [s.label, new Set(ss.map((x) => x.service)).size > 1 && s.service].filter(Boolean).join(", "), own ? color(s.service) : STREAMS[i]!));
    const el = svg("svg", {});
    const card = h("div", {}, h("p", {}, h("h3", { style: "color:var(--ink)" }, name), h("span", {}, unit(ss[0]!))), el,
      own ? null : h("ul", { class: "legend" }, ...lines.map((l) => h("li", {}, h("i", { style: `--c:${l.color}` }), l.name)),
        ss.length > shown.length && h("li", {}, `${ss.length - shown.length} more in the table`)));
    return { card, draw: (): void => chart(el, lines, `${name}, ${unit(ss[0]!)}: ${shown.map((s, i) => `${lines[i]!.name} ${num(latest(s) ?? 0)}`).join(", ")}`) };
  });
  tip(null);
  $("charts").replaceChildren(...cards.map((c) => c.card));
  if (cards.length === 0) $("charts").append(h("p", { class: "note" }, find ? "No metric of that name has a value." : "No metrics yet. They come from the shared-memory regions in the backend's directory, or by HTTP."));
  resize?.disconnect();
  resize = new ResizeObserver(() => cards.forEach((c) => c.draw()));
  resize.observe($("charts"));
  $("more").hidden = find !== "" || usable.length <= (first.length || FEW);
  $("more").textContent = more ? "Show fewer" : `Show all ${usable.length}`;
  $("more").setAttribute("aria-expanded", String(more));
  $("streams").querySelector("tbody")!.replaceChildren(...every.filter((s) => s.metric.toLowerCase().includes(find)).map((s) => {
    const v = latest(s);
    return h("tr", {}, h("td", {}, s.service), h("td", {}, s.metric), h("td", {}, s.label), h("td", { class: "n" }, v === null ? "none" : num(v)), h("td", { class: "sub" }, unit(s)));
  }));
}

// ---- traces

const took = (t: { start: bigint; end: bigint }): number => Number(t.end - t.start) / 1e3;
const ms = (ns: bigint): number => Number(ns / 1000000n);

function drawTraces(): void {
  const find = $<HTMLInputElement>("tfilter").value.trim().toLowerCase();
  const list = [...all.values()].filter((t) => find === "" || t.id.startsWith(find) || t.spans.some((s) =>
    s.name.toLowerCase().includes(find) || s.attrs.some(([k, v]) => `${k}=${v}`.toLowerCase().includes(find))));
  list.sort(slowest ? (a, b) => took(b) - took(a) : (a, b) => a.start < b.start ? 1 : -1);
  let n = 0;
  for (const t of all.values()) n += t.spans.length;
  $("tcount").textContent = `${list.length.toLocaleString("en")} traces${find ? " match" : ""}, among the newest ${n.toLocaleString("en")} spans${list.length > ROWS ? `; the first ${ROWS} are listed` : ""}`;
  $("traces").querySelector("tbody")!.replaceChildren(...list.slice(0, ROWS).map((t) =>
    h("tr", { class: t.id === open ? "on" : "" },
      h("td", { class: "t" }, clock(ms(t.start), true)),
      h("td", {}, h("button", { class: "link" + (t.errors ? " err" : ""), onclick: () => void show(t.id) }, t.name || "(no name)"), h("div", { class: "sub" }, t.services.join(", "))),
      h("td", { class: "n" }, String(t.spans.length)), h("td", { class: "n" }, micros(took(t))))));
}

interface SpanJSON { Service: string; Trace: string; Span: string; Parent: string; Name: string; Start: string; Micros: number; Attrs?: Record<string, unknown> }
/** The spans of a trace older than what the page holds, from the backend, which looks everywhere. */
async function older(id: string): Promise<Span[]> {
  return (await json<SpanJSON[]>(`/trace?id=${encodeURIComponent(id)}`)).map((s) => {
    const [sec = "", frac = ""] = s.Start.replace("Z", "").split(".");
    const start = BigInt(Date.parse(sec + "Z")) * 1000000n + BigInt(frac.padEnd(9, "0"));
    return { service: s.Service, trace: s.Trace, id: s.Span, parent: s.Parent, name: s.Name, start, end: start + BigInt(Math.round(s.Micros * 1e3)),
      error: false, attrs: Object.entries(s.Attrs ?? {}).map(([k, v]): [string, string] => [k, String(v)]) };
  });
}

async function show(id: string): Promise<void> {
  open = id;
  const u = new URL(location.href);
  u.searchParams.set("trace", id);
  history.replaceState(null, "", u);
  drawTraces();
  const box = $("trace"), here = all.get(id);
  if (here) drawTrace(box, here); // at once; the backend, which looks everywhere, may take a second
  try {
    const found = await older(id).catch((e) => { if (all.has(id)) return []; throw e; });
    if (open !== id) return;
    // the page's own copy knows which spans failed; the backend's may have more of them
    const t = traces([here?.spans ?? [], found]).get(id);
    if (here && t?.spans.length === here.spans.length) return;
    if (!t) { box.replaceChildren(h("p", { class: "note" }, `Trace ${id} is no longer stored.`)); return; }
    drawTrace(box, t);
  } catch (e) { box.replaceChildren(h("p", { class: "note" }, `Trace ${id}: ${e instanceof Error ? e.message : e}`)); }
}

function drawTrace(box: HTMLElement, t: Trace): void {
  const total = Math.max(Number(t.end - t.start), 1);
  const rows = waterfall(t.spans).flatMap(({ span: s, depth }) => {
    const more = h("dl", { hidden: true },
      ...([["service", s.service], ["starts after", micros(Number(s.start - t.start) / 1e3)], ["span", s.id], ...s.attrs] as [string, string][])
        .flatMap(([k, v]) => [h("dt", {}, k), h("dd", {}, v)]));
    // work that began well after the trace did: say how long it waited, beside its bar
    const from = 100 * Number(s.start - t.start) / total;
    const wait = from < 10 ? null : h("em", { style: from > 50 ? `right:calc(${100 - from}% + 6px)` : `left:calc(${from + 100 * Number(s.end - s.start) / total}% + 8px)` }, `+${micros(Number(s.start - t.start) / 1e3)}`);
    const row = h("button", { class: "row", "aria-expanded": "false", onclick: () => {
      more.hidden = !more.hidden;
      row.setAttribute("aria-expanded", String(!more.hidden));
    } },
      h("span", { class: s.error ? "err" : "", style: `padding-left:${Math.min(depth, 12) * 12}px` }, s.name || "(no name)"),
      h("span", { class: "lane" }, h("i", { style: `--c:${color(s.service)};left:min(${from}%,100% - 2px);width:${100 * Number(s.end - s.start) / total}%` }), wait),
      h("span", { class: "n" }, micros(took(s))));
    return [row, more];
  });
  const near = [...logs.values()].flatMap((f) => [...f.tail]).filter((l) => l.trace === t.id);
  box.replaceChildren(h("h3", {}, `${t.name}, ${micros(total / 1e3)}`),
    h("p", { class: "note" }, `${clock(ms(t.start), true)}, trace `, h("span", { class: "mono" }, t.id)),
    h("ul", { class: "legend" }, ...t.services.map((s) => h("li", {}, h("i", { style: `--c:${color(s)}` }), s))), ...rows,
    ...near.map((l) => h("p", { class: "note" + level(l)[1] }, `${clock(ms(l.time), true)} ${l.event} ${l.body}`)));
}

// ---- logs

function level(l: Log): [string, string] {
  return l.severity >= 17 ? ["Error", " err"] : l.severity >= 13 ? ["Warning", " warn"] : l.severity >= 9 ? ["Info", ""] : ["Debug", ""];
}
function drawLogs(): void {
  const find = $<HTMLInputElement>("lfilter").value.trim().toLowerCase();
  const list = [...logs.values()].flatMap((f) => [...f.tail]).filter((l) =>
    `${l.service} ${l.event} ${l.body} ${l.trace} ${l.attrs.map((a) => a.join("=")).join(" ")}`.toLowerCase().includes(find))
    .sort((a, b) => a.time < b.time ? 1 : -1);
  $("logs").querySelector("tbody")!.replaceChildren(...list.slice(0, 5 * ROWS).map((l) => {
    const [name, cls] = level(l);
    return h("tr", {}, h("td", { class: "t" }, clock(ms(l.time), true)), h("td", { class: "t" + cls }, name), h("td", {}, l.service), h("td", {}, l.event),
      h("td", {}, l.body, l.attrs.length > 0 && h("div", { class: "sub" }, l.attrs.map((a) => a.join("=")).join("  "))),
      h("td", {}, l.trace && h("button", { class: "link mono", onclick: () => { void show(l.trace); $("trace").focus(); } }, l.trace.slice(0, 8))));
  }));
  if (list.length === 0) $("logs").querySelector("tbody")!.append(h("tr", {}, h("td", { colspan: 6, class: "sub" }, find ? "Nothing matches." : "No logs yet.")));
}

// ---- profiles

interface Profile { Service: string; Time: string; Seconds: number; Samples: number; Millis: Record<string, number> }
let shownFlame = "";
function options(sel: HTMLSelectElement, values: [string, string][]): void {
  const v = sel.value;
  if (values.length === sel.options.length && values.every(([x, t], i) => sel.options[i]!.value === x && sel.options[i]!.text === t)) return;
  sel.replaceChildren(...values.map(([x, t]) => h("option", { value: x }, t)));
  if (values.some(([x]) => x === v)) sel.value = v;
}
async function drawFlame(): Promise<void> {
  const mins = $<HTMLSelectElement>("fmins").value;
  const ps = await json<Profile[]>(`/profiles?mins=${mins}`);
  const svc = $<HTMLSelectElement>("fservice"), stage = $<HTMLSelectElement>("fstage");
  options(svc, [...new Set(ps.map((p) => p.Service))].sort().map((s) => [s, s]));
  const mine = ps.filter((p) => p.Service === svc.value);
  const by = new Map<string, number>();
  for (const p of mine) for (const [k, v] of Object.entries(p.Millis)) by.set(k, (by.get(k) ?? 0) + v);
  options(stage, [["", "all"], ...[...by.keys()].filter(Boolean).sort().map((k): [string, string] => [k, k])]);
  const total = [...by.values()].reduce((a, b) => a + b, 0);
  const key = JSON.stringify([mins, svc.value, stage.value, mine.length, mine[0]?.Time]);
  if (key === shownFlame) return;
  if (mine.length === 0 || total === 0) {
    $("fnote").textContent = "No profiles in this time. A service sends them when its profiler is on.";
    $("flame").replaceChildren(); $("flame").style.height = "0"; shownFlame = key;
    return;
  }
  const root = await json<Frame>(`/flame?${new URLSearchParams({ service: svc.value, mins, stage: stage.value })}`);
  const secs = mine.reduce((a, p) => a + p.Seconds, 0);
  $("fnote").textContent = `${micros(root.Value / 1e3)} of CPU${stage.value ? ` in ${stage.value}` : ""} over ${mine.length} ${mine.length === 1 ? "profile" : "profiles"} of ${micros(secs * 1e6)} in all. ` +
    "Click a frame to zoom, one above it to go back. Profiles taken on macOS put nearly all time in system calls, so do not trust their stages.";
  if (root.Value > 0) flame($("flame"), root); else { $("flame").replaceChildren(); $("flame").style.height = "0"; }
  shownFlame = key;
}

// ---- the loop

function drawFiles(): void {
  $("files").querySelector("tbody")!.replaceChildren(...files.map((f) => h("tr", {}, h("td", {}, f.File), h("td", { class: "n" }, f.Items.toLocaleString("en")),
    h("td", { class: "n" }, f.Batches.toLocaleString("en")), h("td", { class: "n" }, size(f.Size)), h("td", { class: "n" }, f.Items ? num(f.Size / f.Items) : ""))));
}
async function listFiles(): Promise<void> {
  files = await json("/stats");
  for (const { File: f } of files) {
    if (f.endsWith(".traces.dagr") && !spans.has(f)) spans.set(f, new Feed(f, readSpans));
    else if (f.endsWith(".logs.dagr") && !logs.has(f)) logs.set(f, new Feed(f, readLogs));
    else if ((f === "metrics.dagr" || f.endsWith(".metrics.dagr")) && !metrics.has(f)) metrics.set(f, new Feed(f, readMetrics));
  }
  drawFiles();
}
const limit = (): number => Math.min(32 * MB, Number($<HTMLSelectElement>("window").value) * MB);
async function pull<T>(feeds: Map<string, Feed<T>>): Promise<boolean> {
  return (await Promise.all([...feeds.values()].map((f) => f.pull(limit())))).some(Boolean);
}

let listed = 0, busy = false;
async function refresh(force = false): Promise<void> {
  if (busy) return;
  busy = true;
  try {
    const now = Date.now();
    if (now - listed > 30_000) { await listFiles(); listed = now; }
    const [s, l, m] = await Promise.all([pull(spans), pull(logs), pull(metrics)]);
    if (s || force) all = traces([...spans.values()].map((f) => f.tail));
    for (const name of [...new Set([...[...all.values()].flatMap((t) => t.services), ...[...metrics.values()].flatMap((f) => [...f.tail].map((x) => x.service))])].sort()) color(name);
    $("services").replaceChildren(...services.map((x) => h("li", {}, h("i", { style: `--c:${color(x)}` }), x)));
    if (m || force) drawMetrics();
    if (s || force) drawTraces();
    if (l || force) drawLogs();
    await drawFlame();
    $("error").hidden = true;
    $("state").textContent = `${files.length} files, read at ${clock(now)}`;
  } catch (e) {
    $("error").hidden = false;
    $("error").textContent = `Could not refresh: ${e instanceof Error ? e.message : e}. What is shown may be old.`;
  } finally { busy = false; }
}

$("window").addEventListener("change", () => {
  for (const f of [...spans.values(), ...logs.values(), ...metrics.values()]) f.forget();
  void refresh(true);
});
$("mfilter").addEventListener("input", drawMetrics);
$("more").addEventListener("click", () => { more = !more; drawMetrics(); });
$("tfilter").addEventListener("input", drawTraces);
$("lfilter").addEventListener("input", drawLogs);
for (const id of ["newest", "slowest"]) $(id).addEventListener("click", () => {
  slowest = id === "slowest";
  $("newest").setAttribute("aria-pressed", String(!slowest));
  $("slowest").setAttribute("aria-pressed", String(slowest));
  drawTraces();
});
for (const id of ["fservice", "fstage", "fmins"]) $(id).addEventListener("change", () => {
  if (id === "fservice") $<HTMLSelectElement>("fstage").value = "";
  drawFlame().catch((e) => { $("fnote").textContent = String(e); });
});
void refresh(true).then(async () => {
  const slow = [...all.values()].sort((a, b) => took(b) - took(a))[0];
  if (open || slow) await show(open || slow!.id);
});
setInterval(() => { if ($<HTMLInputElement>("live").checked && !document.hidden) void refresh(); }, 2000);
