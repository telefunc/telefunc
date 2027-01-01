export { assertUsage }

function assertUsage(condition: boolean, message: string): asserts condition {
  if (!condition) throw new Error(`[@telefunc/yjs][Wrong Usage] ${message}`)
}
