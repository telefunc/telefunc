export { setOwnProperty }

/** Unlike `object[key] = value`, a `__proto__` key becomes a property, not the prototype. `object` is a plain one. */
function setOwnProperty(object: Record<string, unknown>, key: string, value: unknown): void {
  // Several times faster than defining it
  if (key !== '__proto__') object[key] = value
  else Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}
