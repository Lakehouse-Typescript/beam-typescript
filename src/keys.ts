function scalar(value: unknown): string | undefined {
  if (value === null) return 'null';
  switch (typeof value) {
    case 'undefined':
      return 'u';
    case 'boolean':
      return value ? 'true' : 'false';
    case 'string':
      return JSON.stringify(value);
    case 'number':
      return String(value);
    case 'bigint':
      return value + 'n';
    case 'object':
      return undefined;
    default:
      throw new TypeError('Unsupported grouping key of type ' + typeof value);
  }
}

function encode(item: unknown, ancestors?: Set<object>): string {
  const token = scalar(item);
  if (token !== undefined) return token;
  if (item instanceof Date) return 'd' + item.toISOString();
  if (item instanceof Uint8Array)
    return 'b' + Buffer.from(item.buffer, item.byteOffset, item.byteLength).toString('base64');
  const parent = item as Record<string, unknown>;
  if (ancestors?.has(parent)) throw new TypeError('Cyclic grouping key');

  // Most tuple keys contain only scalars. Track ancestry only when traversing a child object.
  let nested = false;
  function child(value: unknown): string {
    const part = scalar(value);
    if (part !== undefined) return part;
    if (!nested) {
      ancestors ??= new Set();
      ancestors.add(parent);
      nested = true;
    }
    return encode(value, ancestors);
  }

  let result: string;
  if (Array.isArray(item)) {
    result = '[';
    for (const value of item) {
      if (result.length > 1) result += ',';
      result += child(value);
    }
    result += ']';
  } else {
    const prototype = Object.getPrototypeOf(parent);
    if (
      (prototype !== null && prototype !== Object.prototype) ||
      Object.getOwnPropertySymbols(parent).length
    )
      throw new TypeError('Grouping keys require plain objects with string fields');
    result =
      '{' +
      Object.keys(parent)
        .sort()
        .map((k) => JSON.stringify(k) + ':' + child(parent[k]))
        .join(',') +
      '}';
  }
  if (nested) ancestors!.delete(parent);
  return result;
}

/** Stable value equality for keyed transforms, independent of row property order. */
export function structuralKey(value: unknown): string {
  return encode(value);
}

export function checkPair(value: unknown): asserts value is readonly [unknown, unknown] {
  if (!Array.isArray(value) || value.length !== 2) throw new TypeError('Expected a [key, value] pair');
}
