/** Stable value equality for keyed transforms, independent of row property order. */
export function structuralKey(value: unknown): string {
  const ancestors = new Set<object>();
  function encode(item: unknown): string {
    if (item === null) return 'null';
    switch (typeof item) {
      case 'undefined':
        return 'u';
      case 'boolean':
        return item ? 'true' : 'false';
      case 'string':
        return JSON.stringify(item);
      case 'number':
        return String(item);
      case 'bigint':
        return item + 'n';
      case 'object': {
        if (item instanceof Date) return 'd' + item.toISOString();
        if (item instanceof Uint8Array) return 'b' + Buffer.from(item).toString('base64');
        if (ancestors.has(item)) throw new TypeError('Cyclic grouping key');
        ancestors.add(item);
        let encoded: string;
        if (Array.isArray(item)) {
          encoded = '[' + Array.from(item, encode).join(',') + ']';
        } else {
          const prototype = Object.getPrototypeOf(item);
          if (
            (prototype !== null && prototype !== Object.prototype) ||
            Object.getOwnPropertySymbols(item).length
          )
            throw new TypeError('Grouping keys require plain objects with string fields');
          encoded =
            '{' +
            Object.keys(item)
              .sort()
              .map((k) => JSON.stringify(k) + ':' + encode((item as Record<string, unknown>)[k]))
              .join(',') +
            '}';
        }
        ancestors.delete(item);
        return encoded;
      }
      default:
        throw new TypeError('Unsupported grouping key of type ' + typeof item);
    }
  }
  return encode(value);
}

export function checkPair(value: unknown): asserts value is readonly [unknown, unknown] {
  if (!Array.isArray(value) || value.length !== 2) throw new TypeError('Expected a [key, value] pair');
}
