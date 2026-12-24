export { assert, assertUsage, assertWarning }

const projectName = '@telefunc/room'
const errorPrefix = `[${projectName}]`

function assert(condition: unknown, debugInfo?: unknown): asserts condition {
  if (condition) return
  let debugStr = ''
  if (debugInfo) {
    if (typeof debugInfo === 'string') debugStr = debugInfo
    else debugStr = '`' + JSON.stringify(debugInfo) + '`'
  }
  throw new Error(
    [`${errorPrefix}[Bug]`, 'You stumbled upon a bug in the source code of', `${projectName}.`, debugStr]
      .filter(Boolean)
      .join(' '),
  )
}

function assertUsage(condition: unknown, errorMessage: string): asserts condition {
  if (condition) return
  throw new Error(`${errorPrefix}[Wrong Usage] ${errorMessage}`)
}

function assertWarning(condition: unknown, message: string): void {
  if (condition) return
  console.warn(`${errorPrefix}[Warning] ${message}`)
}
