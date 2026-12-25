// Small helpers. Everything a producer wrote reaches the page as text, never as markup.
type Child = Node | string | null | false;
export function h<K extends keyof HTMLElementTagNameMap>(tag: K, props: Record<string, unknown> = {}, ...kids: Child[]): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k.startsWith("on")) e.addEventListener(k.slice(2), v as EventListener);
    else if (k === "style") e.style.cssText = String(v);
    else if (v !== false && v !== null) e.setAttribute(k, String(v));
  }
  e.append(...kids.filter((c): c is Node | string => c !== null && c !== false));
  return e;
}
export function svg(tag: string, props: Record<string, string | number>, text = ""): SVGElement {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(props)) e.setAttribute(k, String(v));
  if (text) e.textContent = text;
  return e;
}
export const $ = <E extends HTMLElement = HTMLElement>(id: string): E => document.getElementById(id) as E;

export function num(x: number): string {
  const a = Math.abs(x);
  if (a >= 1e4) return Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 }).format(x);
  return x.toLocaleString("en", { maximumFractionDigits: a >= 100 ? 0 : a >= 1 ? 1 : 3 });
}
export function micros(us: number): string {
  return us < 1000 ? `${num(us)} µs` : us < 1e6 ? `${num(us / 1e3)} ms` : `${num(us / 1e6)} s`;
}
export const size = (b: number): string => b < 1e3 ? `${b} B` : b < 1e6 ? `${num(b / 1e3)} kB` : `${num(b / 1e6)} MB`;
export const clock = (ms: number, part = false): string =>
  new Date(ms).toLocaleTimeString("en-GB", part ? { hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3 } : {});

export function tip(e: { clientX: number; clientY: number } | null, ...rows: Child[]): void {
  const t = $("tip");
  t.hidden = e === null;
  if (e === null) return;
  t.replaceChildren(...rows.filter((c): c is Node | string => !!c));
  const r = t.getBoundingClientRect();
  t.style.left = `${Math.max(4, Math.min(e.clientX + 14, innerWidth - r.width - 8))}px`;
  t.style.top = `${e.clientY + 18 + r.height > innerHeight ? Math.max(4, e.clientY - r.height - 10) : e.clientY + 18}px`;
}
