// How the test process collects the garbage of `pnpm preview:cloudflare`'s server and reads its heap: workerd has no
// `gc()`, and its `process.memoryUsage()` reads 0, but its inspector, which @cloudflare/vite-plugin serves, has both.
export { collectGarbage, heapUsage }

import { getServerUrl } from '@brillout/test-e2e'

/** Collects all of the server's garbage, as a heap snapshot does before it reads the heap. */
async function collectGarbage(): Promise<void> {
  await inspect('HeapProfiler.takeHeapSnapshot', { reportProgress: false })
}

async function heapUsage(): Promise<{ heapUsed: number; arrayBuffers: number }> {
  const { usedSize, backingStorageSize } = (await inspect('Runtime.getHeapUsage')) as {
    usedSize: number
    backingStorageSize: number
  }
  return { heapUsed: usedSize, arrayBuffers: backingStorageSize }
}

/** Sends `method` to the Worker's isolate and returns its result, on a connection of its own: the inspector takes one
 *  at a time. */
async function inspect(method: string, params?: object): Promise<unknown> {
  const [worker] = (await (await fetch(`http://127.0.0.1:${await inspectorPort()}/json`)).json()) as {
    webSocketDebuggerUrl: string
  }[]
  // The inspector refuses a connection whose Origin isn't local.
  const socket = new WebSocket(worker!.webSocketDebuggerUrl, { headers: { origin: 'http://localhost' } } as never)
  const closed = new Promise((resolve) => socket.addEventListener('close', resolve))
  try {
    await new Promise((resolve, reject) => {
      socket.onopen = resolve
      socket.onerror = reject
    })
    return await new Promise((resolve, reject) => {
      socket.onmessage = ({ data }) => {
        // A heap snapshot's chunks come first, then its answer, which carries no result.
        const message: { id?: number; result?: unknown; error?: { message: string } } = JSON.parse(String(data))
        if (message.id !== 1) return
        if (message.error) reject(new Error(`${method}: ${message.error.message}`))
        else resolve(message.result)
      }
      socket.onclose = () => reject(new Error(`${method}: the inspector closed the connection`))
      socket.send(JSON.stringify({ id: 1, method, params }))
    })
  } finally {
    socket.close()
    // The next connection is refused while this one is still open.
    await closed
  }
}

/** The inspector's port, a free one (vite.config.ts), which @cloudflare/vite-plugin's `/__debug` page names. */
async function inspectorPort(): Promise<string> {
  const debugPage = await (await fetch(`${getServerUrl()}/__debug`)).text()
  const port = /ws=localhost%3A(\d+)/.exec(debugPage)?.[1]
  if (!port) throw new Error(`No inspector port in ${getServerUrl()}/__debug`)
  return port
}
