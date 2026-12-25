// The page's reading of the spools against the backend's, on a running dagrobs:
//   tsx test/model_test.ts http://127.0.0.1:4320
import { Feed } from "../src/feed";
import { readLogs, readMetrics, readSpans, series, traces, waterfall, type Span } from "../src/model";

declare const process: { argv: string[] };
const base = process.argv[2]!;
const get = async (p: string): Promise<any> => (await fetch(base + p)).json();
let checks = 0;
function eq(a: unknown, b: unknown, what: string): void {
  checks++;
  if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(`${what}: page ${JSON.stringify(a)?.slice(0, 300)} != backend ${JSON.stringify(b)?.slice(0, 300)}`);
}
const ALL = 32 << 20;
const files: { File: string; Items: number; Batches: number; Size: number }[] = await get("/stats");
const kind = (f: string): string => f === "metrics.dagr" ? "metrics" : f.split(".").at(-2)!;

const live: Span[][] = [];
for (const f of files) {
  const read = { traces: readSpans, logs: readLogs, metrics: readMetrics }[kind(f.File)] as ((b: Uint8Array) => { size: number; items: unknown[] }[]) | undefined;
  if (!read) continue;
  const t0 = performance.now();
  const whole = new Feed(f.File, read, base);
  await whole.pull(ALL);
  const ms = performance.now() - t0;
  const items = [...whole.tail];
  // (the kept traces still grow while this runs)
  if (f.Size <= ALL && f.File !== "kept.traces.dagr") { eq(items.length, f.Items, `${f.File} items`); eq(whole.tail.batches.length, f.Batches, `${f.File} batches`); }
  if (kind(f.File) === "traces" && f.File !== "kept.traces.dagr") live.push(items as Span[]);
  if (f.Items) console.log(`${f.File}: ${items.length} items, ${(f.Size / 1e6).toFixed(1)} MB in ${ms.toFixed(0)} ms`);
  eq(await whole.pull(ALL), false, "nothing new");
  // any window is a suffix of the whole, wherever it cuts
  const str = (x: unknown[]): string => JSON.stringify(x, (_, v) => typeof v === "bigint" ? String(v) : v);
  for (const last of [0, 1, 40, 999, 30011, 70001, 200003]) {
    const part = new Feed(f.File, read, base);
    await part.pull(last);
    const got = [...part.tail];
    eq(str(got), str(items.slice(items.length - got.length)), `${f.File} last=${last}`);
  }
}

// spans, field by field, against /spans; the page's newest are the backend's
const shape = (s: Span): unknown => [s.service, s.trace, s.id, s.parent, s.name, Number(s.end - s.start) / 1e3];
const byID = new Map(live.flat().map((s) => [s.trace + s.id, s]));
for (const w of await get("/spans?last=5000")) {
  const s = byID.get(w.Trace + w.Span);
  eq(s && shape(s), [w.Service, w.Trace, w.Span, w.Parent, w.Name, w.Micros], "span");
  const a = Object.fromEntries(s!.attrs);
  for (const [k, v] of Object.entries(w.Attrs ?? {})) eq(a[k], String(v), `attribute ${k}`);
}
// a trace, and the slow ones
const all = traces(live);
for (const id of [...all.keys()].filter((_, i) => i % Math.ceil(all.size / 40) === 0)) {
  const t = all.get(id)!, w: any[] = await get(`/trace?id=${id}`);
  eq(t.spans.map((s) => s.id).sort(), w.map((s) => s.Span).sort(), `trace ${id}`);
  eq(waterfall(t.spans).length, t.spans.length, "the waterfall holds every span");
}
const slow: any[] = await get("/slow?ms=5");
for (const w of slow) {
  const t = all.get(w.Trace)!;
  if (t.spans.length !== w.Spans) continue; // begun before the backend's window of spans
  eq([Number(t.end - t.start) / 1e6, t.errors], [w.Millis, w.Errors], `slow ${w.Trace}`);
}
const logs: any[] = await get("/logs?last=1000");
const mine = [];
for (const f of files) if (kind(f.File) === "logs") { const x = new Feed(f.File, readLogs, base); await x.pull(ALL); mine.push(...x.tail); }
eq(mine.map((l) => [l.service, l.event, l.body, l.severity]).sort(), logs.map((l) => [l.Service, l.Event, l.Body ?? "", l.Severity]).sort(), "logs");

// a waterfall survives a broken producer: a cycle, an own parent, a missing parent
const mk = (id: string, parent: string, start = 0n): Span => ({ service: "s", trace: "t", id, parent, name: id, start, end: start + 1n, error: false, attrs: [] });
eq(waterfall([mk("a", "b"), mk("b", "a"), mk("c", "c"), mk("d", "zz"), mk("e", "d")]).map((x) => [x.span.id, x.depth]),
  [["c", 0], ["d", 0], ["e", 1], ["a", 0], ["b", 1]], "broken parents");
let streams = 0;
for (const f of files) if (kind(f.File) === "metrics") { const m = new Feed(f.File, readMetrics, base); await m.pull(ALL); streams += series(m.tail).length; }
if (streams === 0) throw new Error("no metrics");
console.log(`${streams} streams; ${checks} checks passed`);
