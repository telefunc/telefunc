export { setOwnProperty }

/** Unlike `object[key] = value`, a `__proto__` key becomes a property, not the prototype. */
function setOwnProperty(object: object, key: string, value: unknown): void {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}
