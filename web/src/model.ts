// What the page knows, from the spools' own bytes. No DOM here: test/model_test.ts runs it in node.
import { SpanLogDecodeAt, SpanLogHeaderInfo, SpanLogScanReverse, type KeyValue, type AnyValueValue } from "../gen/SpanLogSink";
import { MetricLogDecodeAt, MetricLogHeaderInfo, MetricLogScanReverse } from "../gen/MetricLogSink";
import { LogRecordLogDecodeAt, LogRecordLogHeaderInfo, LogRecordLogScanReverse } from "../gen/LogRecordLogSink";

export type Attrs = [string, string][];
export interface Span {
  service: string; trace: string; id: string; parent: string; name: string;
  start: bigint; end: bigint; error: boolean; attrs: Attrs;
}
export interface Log { service: string; time: bigint; severity: number; event: string; body: string; trace: string; attrs: Attrs }
/** One value of one stream: `n` is a counter's or gauge's value or a histogram's count, `sum` its sum. */
export interface Point { t: number; n: number; sum: number }
export type Kind = "rate" | "value" | "mean";
export interface Series { service: string; metric: string; unit: string; label: string; kind: Kind; points: Point[] }

/** `bytes` is a spool's header and then a piece of its tail, whose first record may be cut: the
 *  records are found from the end, and the walk stops at the cut. Oldest first. */
interface Index { start: number; end: number; typeId: number }
function records<R extends { type: string }>(bytes: Uint8Array, scan: (b: Uint8Array) => Index[],
  decode: (b: Uint8Array, typeId: number, start: number) => R): { record: R; size: number }[] {
  return scan(bytes).reverse().map((r) => ({ record: decode(bytes, r.typeId, r.start), size: r.end - r.start }));
}
function mustBe(header: { header: { signal_name: string } | null }, name: string): void {
  if (header.header?.signal_name !== name) throw new Error(`not a spool of ${name}`);
}

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));
export function hex(b: Uint8Array | null): string {
  let s = "";
  if (b) for (const x of b) s += HEX[x];
  return s;
}
function text(v: AnyValueValue | null): string {
  if (v === null) return "";
  switch (v.type) {
    case "array_value": return `[${v.value.map(text).join(", ")}]`;
    case "kvlist_value": return `{${v.value.map((k) => k === null ? "" : `${k.key}: ${text(k.value)}`).join(", ")}}`;
    case "bytes_value": return hex(v.value);
    default: return String(v.value);
  }
}
const attrs = (kv: KeyValue[] | null): Attrs => (kv ?? []).map((k) => [k.key ?? "", text(k.value)]);
const service = (r: { attributes: KeyValue[] | null } | null): string =>
  text(r?.attributes?.find((k) => k.key === "service.name")?.value ?? null) || "unknown";

export interface Batch<T> { size: number; items: T[] }

export function readSpans(bytes: Uint8Array): Batch<Span>[] {
  mustBe(SpanLogHeaderInfo(bytes), "OtlpTraces");
  return records(bytes, SpanLogScanReverse, SpanLogDecodeAt).map(({ record, size }) => {
    const items: Span[] = [];
    if (record.type === "batch") for (const rs of record.value.resource_spans) {
      const svc = service(rs.resource);
      for (const ss of rs.scope_spans ?? []) for (const s of ss.spans ?? []) items.push({
        service: svc, trace: hex(s.trace_id), id: hex(s.span_id), parent: hex(s.parent_span_id), name: s.name ?? "",
        start: s.start_time_unix_nano ?? 0n, end: s.end_time_unix_nano ?? 0n, error: s.status?.code === 2, attrs: attrs(s.attributes),
      });
    }
    return { size, items };
  });
}

export function readLogs(bytes: Uint8Array): Batch<Log>[] {
  mustBe(LogRecordLogHeaderInfo(bytes), "OtlpLogs");
  return records(bytes, LogRecordLogScanReverse, LogRecordLogDecodeAt).map(({ record, size }) => {
    const items: Log[] = [];
    if (record.type === "batch") for (const rl of record.value.resource_logs) {
      const svc = service(rl.resource);
      for (const sl of rl.scope_logs ?? []) for (const l of sl.log_records ?? []) items.push({
        service: svc, time: l.time_unix_nano ?? 0n, severity: l.severity_number ?? 0, event: l.event_name ?? "",
        body: text(l.body), trace: hex(l.trace_id), attrs: attrs(l.attributes),
      });
    }
    return { size, items };
  });
}

export interface Sample { service: string; metric: string; unit: string; label: string; kind: Kind; point: Point }

export function readMetrics(bytes: Uint8Array): Batch<Sample>[] {
  mustBe(MetricLogHeaderInfo(bytes), "OtlpMetrics");
  return records(bytes, MetricLogScanReverse, MetricLogDecodeAt).map(({ record, size }) => {
    const items: Sample[] = [];
    if (record.type === "batch") for (const rm of record.value.resource_metrics) {
      const svc = service(rm.resource);
      for (const sm of rm.scope_metrics ?? []) for (const m of sm.metrics ?? []) {
        const add = (kv: KeyValue[] | null, at: bigint | null, kind: Kind, n: number, sum: number): void => {
          items.push({ service: svc, metric: m.name ?? "", unit: m.unit ?? "", kind,
            label: attrs(kv).map(([k, v]) => `${k}=${v}`).join(" "), point: { t: Number((at ?? 0n) / 1000000n), n, sum } });
        };
        const d = m.data;
        if (d?.type === "histogram") {
          for (const p of d.value.data_points ?? []) add(p.attributes, p.time_unix_nano, "mean", Number(p.count ?? 0n), p.sum ?? 0);
        } else if (d?.type === "sum" || d?.type === "gauge") {
          const kind = d.type === "sum" && d.value.is_monotonic === true ? "rate" : "value";
          for (const p of d.value.data_points ?? []) add(p.attributes, p.time_unix_nano, kind, Number(p.value?.value ?? 0), 0);
        }
      }
    }
    return { size, items };
  });
}

/** The newest `limit` bytes of batches from one spool; `add` drops the oldest beyond it. */
export class Tail<T> {
  batches: Batch<T>[] = [];
  private size = 0;
  add(more: Batch<T>[], limit: number): void {
    for (const b of more) { this.batches.push(b); this.size += b.size; }
    let k = 0;
    while (k < this.batches.length - 1 && this.size > limit) this.size -= this.batches[k++]!.size;
    this.batches.splice(0, k);
  }
  clear(): void { this.batches = []; this.size = 0; }
  *[Symbol.iterator](): Iterator<T> { for (const b of this.batches) yield* b.items; }
}

export interface Trace { id: string; spans: Span[]; start: bigint; end: bigint; errors: number; services: string[]; name: string }

/** Every span once, whatever spools it is in (a kept trace is in two), grouped. */
export function traces(spools: Iterable<Iterable<Span>>): Map<string, Trace> {
  const out = new Map<string, Trace>();
  const seen = new Map<string, Set<string>>();
  for (const spool of spools) for (const s of spool) {
    let t = out.get(s.trace);
    if (t === undefined) {
      out.set(s.trace, t = { id: s.trace, spans: [], start: s.start, end: s.end, errors: 0, services: [], name: s.name });
      seen.set(s.trace, new Set());
    }
    const ids = seen.get(s.trace)!;
    if (ids.has(s.id)) continue;
    ids.add(s.id);
    t.spans.push(s);
    if (s.start < t.start) t.start = s.start;
    if (s.end > t.end) t.end = s.end;
    if (s.error) t.errors++;
    if (!t.services.includes(s.service)) t.services.push(s.service);
    if (s.parent === "") t.name = s.name;
  }
  return out;
}

/** A trace's spans in the order of a waterfall, each under its parent, with its depth. A span whose
 *  parent is not here stands at the top; a cycle, which only a broken producer writes, is cut. */
export function waterfall(spans: Span[]): { span: Span; depth: number }[] {
  const byTime = (a: Span, b: Span): number =>
    a.start < b.start ? -1 : a.start > b.start ? 1 : a.end > b.end ? -1 : a.end < b.end ? 1 : 0;
  const ids = new Set(spans.map((s) => s.id));
  const under = new Map<string, Span[]>();
  for (const s of spans) {
    const p = ids.has(s.parent) && s.parent !== s.id ? s.parent : "";
    const list = under.get(p);
    if (list) list.push(s); else under.set(p, [s]);
  }
  const out: { span: Span; depth: number }[] = [];
  const done = new Set<string>();
  const walk = (top: Span[]): void => {
    const stack = top.sort(byTime).reverse().map((span) => ({ span, depth: 0 }));
    for (let x = stack.pop(); x !== undefined; x = stack.pop()) {
      if (done.has(x.span.id)) continue;
      done.add(x.span.id);
      out.push(x);
      for (const c of (under.get(x.span.id) ?? []).sort(byTime).reverse()) stack.push({ span: c, depth: x.depth + 1 });
    }
  };
  walk(under.get("") ?? []);
  for (const s of spans) if (!done.has(s.id)) walk([s]);
  return out;
}

/** The samples as one line per stream, oldest first. */
export function series(samples: Iterable<Sample>): Series[] {
  const out = new Map<string, Series>();
  for (const s of samples) {
    const k = JSON.stringify([s.metric, s.service, s.label]);
    let x = out.get(k);
    if (x === undefined) out.set(k, x = { service: s.service, metric: s.metric, unit: s.unit, label: s.label, kind: s.kind, points: [] });
    x.points.push(s.point);
  }
  return [...out.entries()].sort(([a], [b]) => a < b ? -1 : 1).map(([, s]) => s);
}

/** What a chart draws of a stream: a counter as change a second, a histogram as the mean of what came
 *  since the point before, a gauge as it is. null leaves a gap: nothing was measured, or the
 *  service began again and its counters with it. */
export function drawn(s: Series): { t: number; y: number | null }[] {
  if (s.kind === "value") return s.points.map((p) => ({ t: p.t, y: p.n }));
  return s.points.slice(1).map((p, i) => {
    const q = s.points[i]!;
    const n = p.n - q.n, secs = (p.t - q.t) / 1000;
    if (n < 0 || secs <= 0) return { t: p.t, y: null };
    return { t: p.t, y: s.kind === "rate" ? n / secs : n === 0 ? null : (p.sum - q.sum) / n };
  });
}
