// A flame graph from the root down: a frame's width is its CPU time with everything it called.
import { h, num, tip } from "./ui";

export interface Frame { Name: string; Value: number; Children?: Frame[] }
const ROW = 20, ROWS = 40;

export function kind(name: string): string {
  if (/^(syscall|internal\/runtime\/syscall|internal\/poll|golang\.org\/x\/sys)\b/.test(name)) return "sys";
  return /^(runtime|internal\/runtime)\b/.test(name) ? "rt" : "app";
}

export function flame(el: HTMLElement, root: Frame): void {
  const draw = (path: Frame[]): void => {
    const focus = path.at(-1)!, W = el.clientWidth, out: HTMLElement[] = [];
    let deepest = 0, cut = false;
    const put = (f: Frame, depth: number, left: number, width: number, up: Frame[], outer = false): void => {
      deepest = Math.max(deepest, depth);
      const at = [...up, f], pct = `${num(100 * f.Value / root.Value)}% of the CPU time shown`;
      const show = (e: { clientX: number; clientY: number }): void =>
        tip(e, h("b", {}, f.Name || "everything"), h("div", { class: "sub" }, `${num(f.Value / 1e6)} ms, ${pct}`));
      const b = h("button", {
        class: kind(f.Name) + (outer ? " out" : ""), style: `left:${left}px;width:${width}px;top:${depth * ROW}px`,
        "aria-label": `${f.Name || "everything"}, ${num(f.Value / 1e6)} ms`,
        onclick: () => { tip(null); draw(at); (el.children[at.length - 1] as HTMLElement).focus(); },
        onpointermove: show, onpointerleave: () => tip(null), onblur: () => tip(null),
      }, width > 30 ? f.Name.replace(/^.*\//, "") || "everything" : "");
      out.push(b);
      if (outer) return;
      let x = left;
      for (const c of f.Children ?? []) {
        const w = width * c.Value / f.Value;
        if (w >= 1) { if (depth + 1 < ROWS + path.length) put(c, depth + 1, x, w, at); else cut = true; }
        x += w;
      }
    };
    path.slice(0, -1).forEach((f, i) => put(f, i, 0, W, path.slice(0, i), true));
    put(focus, path.length - 1, 0, W, path.slice(0, -1));
    el.style.height = `${(deepest + 1) * ROW}px`;
    el.dataset["cut"] = String(cut);
    el.replaceChildren(...out);
  };
  let w = 0;
  let path = [root];
  watch?.disconnect();
  watch = new ResizeObserver(() => { if (el.clientWidth !== w) { w = el.clientWidth; path = [root]; draw(path); } });
  watch.observe(el);
}
let watch: ResizeObserver | null = null;
