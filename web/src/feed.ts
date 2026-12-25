// Fetches the newest bytes of a spool, and after that only what was appended.
import { Tail, type Batch } from "./model";

export class Feed<T> {
  readonly tail = new Tail<T>();
  error = "";
  private gen = "";
  private end = 0;
  constructor(readonly file: string, private read: (b: Uint8Array) => Batch<T>[], private base = "") {}

  /** Whether anything is new. A ring that dropped its oldest batches is another file: start over. */
  async pull(window: number): Promise<boolean> {
    const q = new URLSearchParams({ file: this.file, last: String(window) });
    if (this.gen) { q.set("gen", this.gen); q.set("from", String(this.end)); }
    const r = await fetch(`${this.base}/spool?${q}`);
    if (!r.ok) throw new Error(`${this.file}: ${(await r.text()).trim()}`);
    const gen = r.headers.get("X-Spool-Gen") ?? "", from = Number(r.headers.get("X-Spool-From")), end = Number(r.headers.get("X-Spool-End"));
    const bytes = new Uint8Array(await r.arrayBuffer());
    const goesOn = gen === this.gen && from === this.end;
    if (goesOn && end === from) return false;
    const batches = this.read(bytes);
    if (!goesOn) this.tail.clear();
    this.tail.add(batches, window);
    this.gen = gen;
    this.end = end;
    return true;
  }
  forget(): void { this.gen = ""; this.end = 0; }
}
