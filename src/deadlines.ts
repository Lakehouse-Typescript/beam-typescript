// Indexed heap: resetting a timer replaces its deadline without retaining stale entries.
export class Deadlines<T> {
  readonly #heap: { key: T; time: number; order: number }[] = [];
  readonly #positions = new Map<T, number>();
  #order = 0;

  get next(): number {
    return this.#heap[0]?.time ?? Infinity;
  }
  get size(): number {
    return this.#heap.length;
  }

  set(key: T, time: number): void {
    const position = this.#positions.get(key);
    if (position !== undefined && this.#heap[position]!.time === time) return;
    this.delete(key);
    const index = this.#heap.length;
    this.#heap.push({ key, time, order: this.#order++ });
    this.#positions.set(key, index);
    this.#up(index);
  }

  pop(): T {
    const key = this.#heap[0]!.key;
    this.delete(key);
    return key;
  }

  delete(key: T): void {
    const index = this.#positions.get(key);
    if (index === undefined) return;
    this.#positions.delete(key);
    const last = this.#heap.pop()!;
    if (index === this.size) return;
    this.#heap[index] = last;
    this.#positions.set(last.key, index);
    if (!this.#up(index)) this.#down(index);
  }

  #before(i: number, j: number): boolean {
    const a = this.#heap[i]!,
      b = this.#heap[j]!;
    return a.time < b.time || (a.time === b.time && a.order < b.order);
  }

  #swap(i: number, j: number): void {
    const a = this.#heap[i]!,
      b = this.#heap[j]!;
    this.#heap[i] = b;
    this.#heap[j] = a;
    this.#positions.set(a.key, j);
    this.#positions.set(b.key, i);
  }

  #up(index: number): boolean {
    const original = index;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (!this.#before(index, parent)) break;
      this.#swap(index, parent);
      index = parent;
    }
    return original !== index;
  }

  #down(index: number): void {
    while (index * 2 + 1 < this.size) {
      let child = index * 2 + 1;
      if (child + 1 < this.size && this.#before(child + 1, child)) child++;
      if (!this.#before(child, index)) return;
      this.#swap(index, child);
      index = child;
    }
  }
}
