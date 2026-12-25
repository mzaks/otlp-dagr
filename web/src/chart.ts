// One metric over time, a line for each stream.
import { drawn, type Series } from "./model";
import { clock, h, num, svg, tip } from "./ui";

export interface Line { name: string; color: string; points: { t: number; y: number | null }[] }
const H = 130, TOP = 8, BOTTOM = 18, LEFT = 42;

/** The unit a chart is read in: a counter is drawn as change a second. */
export function unit(s: Series): string {
  const u = s.unit.replace(/^\{(.*)\}$/, "$1s").replace(/^By$/, "bytes").replace(/^us$/, "µs").replace(/^1$/, "");
  return s.kind === "rate" ? `${u} a second`.trim() : s.kind === "mean" ? `${u}, mean`.replace(/^, /, "") : u;
}
export const line = (s: Series, name: string, color: string): Line => ({ name, color, points: drawn(s) });

function ticks(max: number): number[] {
  const step = 10 ** Math.floor(Math.log10(max / 2));
  const s = [1, 2, 5, 10].map((k) => k * step).find((k) => max / k <= 3.01)!;
  return Array.from({ length: Math.ceil(max / s - 1e-9) + 1 }, (_, i) => i * s);
}

export function chart(el: SVGElement, lines: Line[], label: string): void {
  const W = el.clientWidth;
  el.replaceChildren();
  el.setAttribute("role", "img");
  el.setAttribute("aria-label", label);
  const ts = [...new Set(lines.flatMap((l) => l.points.map((p) => p.t)))].sort((a, b) => a - b);
  const max = Math.max(...lines.flatMap((l) => l.points.map((p) => p.y ?? 0)));
  if (W === 0 || ts.length === 0) return;
  const t0 = ts[0]!, t1 = Math.max(ts.at(-1)!, t0 + 1);
  const yt = ticks(max > 0 ? max : 1), top = yt.at(-1)!;
  const x = (t: number): number => LEFT + (t - t0) / (t1 - t0) * (W - LEFT - 6);
  const y = (v: number): number => H - BOTTOM - Math.max(0, v) / top * (H - BOTTOM - TOP);
  for (const v of yt) {
    el.append(svg("line", { x1: LEFT, x2: W, y1: y(v), y2: y(v), stroke: v === 0 ? "var(--axis)" : "var(--grid)" }),
      svg("text", { x: LEFT - 6, y: y(v) + 4, "text-anchor": "end" }, num(v)));
  }
  el.append(svg("text", { x: LEFT, y: H - 3 }, clock(t0)), svg("text", { x: W - 6, y: H - 3, "text-anchor": "end" }, clock(t1)));
  for (const l of lines) {
    let d = "", pen = "M";
    l.points.forEach((p, i) => {
      if (p.y === null) { pen = "M"; return; }
      d += `${pen}${x(p.t).toFixed(1)} ${y(p.y).toFixed(1)}`;
      if (pen === "M" && (l.points[i + 1]?.y ?? null) === null) // alone between gaps
        el.append(svg("circle", { cx: x(p.t), cy: y(p.y), r: 4, fill: l.color, stroke: "var(--card)", "stroke-width": 2 }));
      pen = "L";
    });
    el.append(svg("path", { d, fill: "none", stroke: l.color, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
  }
  const hair = svg("line", { y1: TOP, y2: H - BOTTOM, stroke: "var(--dim)", visibility: "hidden" });
  el.append(hair);
  el.onpointermove = (e) => {
    const px = e.clientX - el.getBoundingClientRect().left;
    const t = ts.reduce((a, b) => Math.abs(x(b) - px) < Math.abs(x(a) - px) ? b : a);
    hair.setAttribute("x1", String(x(t))); hair.setAttribute("x2", String(x(t)));
    hair.setAttribute("visibility", "visible");
    tip(e, h("span", { class: "sub" }, clock(t)), ...lines.map((l) => {
      const v = l.points.find((p) => p.t === t)?.y ?? null;
      return v === null ? null : h("div", {}, h("i", { style: `--c:${l.color}` }), h("b", {}, num(v)), l.name);
    }));
  };
  el.onpointerleave = () => { hair.setAttribute("visibility", "hidden"); tip(null); };
}
