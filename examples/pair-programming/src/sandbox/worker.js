// Runs in a worker inside the sandboxed frame of `runCode.ts`: no network, no storage, no page to touch.
'use strict'

onmessage = async ({ data: { code, tests, limits, equalSource, inspectSource }, ports: [port] }) => {
  const isEqual = load(equalSource)
  const { inspect } = load(inspectSource)
  // Bound before the program runs, which then can't get hold of the port and flood the page.
  const send = port.postMessage.bind(port)

  let logCount = 0
  const log = (...values) => {
    const text = values.map(printed).join(' ').slice(0, limits.lineLength)
    if (logCount++ < limits.outputLines) send({ type: 'log', text })
  }
  const console = { log, info: log, warn: log, error: log, debug: log }

  /** As `console.log()` prints it: a string without its quotes. */
  function printed(value) {
    if (typeof value === 'string') return value
    return spelled(value)
  }
  function spelled(value) {
    return inspect(value, { truncate: limits.lineLength })
  }
  async function resultOf([call, expected]) {
    try {
      const value = await call()
      return { type: 'result', passed: isEqual(value, expected), text: spelled(value) }
    } catch (error) {
      return { type: 'result', passed: false, text: String(error) }
    }
  }

  try {
    const pairs = tests.map(({ call, expected }) => `[async () => (${call}), ${expected}]`)
    // slopzero-ignore implied-eval: it runs what the two people wrote
    const start = new Function('console', 'exports', `${code}\nreturn [${pairs}]`)
    for (const pair of start(console, {})) send(await resultOf(pair))
    send({ type: 'end' })
  } catch (error) {
    send({ type: 'crash', text: String(error) })
  }
}

/** What a library's CommonJS file exports. */
function load(source) {
  const module = { exports: {} }
  // slopzero-ignore implied-eval: the frame has no network to import it from
  new Function('module', 'exports', source)(module, module.exports)
  return module.exports
}
