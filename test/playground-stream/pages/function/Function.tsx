export { FunctionDemo }

import React, { useEffect, useState } from 'react'
import { withContext } from 'telefunc/client'
import {
  onGetGreeter,
  onGetAdder,
  onGetEchoWithState,
  onMap,
  onReduce,
  onUpload,
  onGetTypedAdder,
  onGetRows,
  onCallBack,
  onSearch,
  onCallBackUnawaited,
} from './Function.telefunc'

type FunctionState = {
  greeterResult: string | null
  adderResults: number[]
  echoResults: { echo: string; callCount: number }[]
  mapResult: number[] | null
  reduceResult: number | null
  uploadProgress: number[]
  uploadResult: { name: string; size: number } | null
  shieldReturnOk: number | null
  shieldReturnError: string | null
  shieldRowOk: number | null
  shieldRowError: string | null
  shieldCallbackOk: number | null
  shieldCallbackError: string | null
  /** ms: how long the second keystroke's call took. */
  searchResult: { result: string; ms: number } | null
  idleTimeoutResult: number[] | null
  unawaitedResult: string | null
}

function FunctionDemo() {
  const [state, setState] = useState<FunctionState>({
    greeterResult: null,
    adderResults: [],
    echoResults: [],
    mapResult: null,
    reduceResult: null,
    uploadProgress: [],
    uploadResult: null,
    shieldReturnOk: null,
    shieldReturnError: null,
    shieldRowOk: null,
    shieldRowError: null,
    shieldCallbackOk: null,
    shieldCallbackError: null,
    searchResult: null,
    idleTimeoutResult: null,
    unawaitedResult: null,
  })
  const [log, setLog] = useState<string[]>([])

  function addLog(msg: string) {
    setLog((prev) => [...prev, msg])
  }

  // Two keystrokes in one go: the second aborts the first's call before its request leaves.
  async function runSearch() {
    const highlight = async (query: string) => `<b>${query}</b>`
    const firstKeystroke = new AbortController()
    withContext(onSearch, { signal: firstKeystroke.signal })('a', highlight).catch(() => {})
    firstKeystroke.abort()
    const start = performance.now()
    const result = await onSearch('ab', highlight)
    setState((s) => ({ ...s, searchResult: { result, ms: performance.now() - start } }))
  }

  async function runGreeter() {
    addLog('calling onGetGreeter()...')
    const greet = await onGetGreeter()
    const result = await greet('World')
    addLog(`greet("World") → ${result}`)
    setState((s) => ({ ...s, greeterResult: result }))
  }

  async function runAdder() {
    addLog('calling onGetAdder(10)...')
    const add = await onGetAdder(10)
    const r1 = await add(5) // 15
    addLog(`add(5) → ${r1}`)
    const r2 = await add(3) // 18
    addLog(`add(3) → ${r2}`)
    const r3 = await add(2) // 20
    addLog(`add(2) → ${r3}`)
    setState((s) => ({ ...s, adderResults: [r1, r2, r3] }))
  }

  async function runEcho() {
    addLog('calling onGetEchoWithState()...')
    const echo = await onGetEchoWithState()
    const r1 = await echo('hello')
    addLog(`echo("hello") → ${JSON.stringify(r1)}`)
    const r2 = await echo('world')
    addLog(`echo("world") → ${JSON.stringify(r2)}`)
    setState((s) => ({ ...s, echoResults: [r1, r2] }))
  }

  async function runIdleTimeout() {
    const map = withContext(onMap, { channel: { idleTimeout: 0, connectionKey: 'idle-timeout' } })
    const idleTimeoutResult = await map([1, 2], async (n) => n * 2)
    setState((s) => ({ ...s, idleTimeoutResult }))
  }

  async function runUnawaited() {
    const unawaitedResult = await onCallBackUnawaited(async (fail) => {
      if (fail) throw new Error('callback-failure')
      return 'answered'
    })
    setState((s) => ({ ...s, unawaitedResult }))
  }

  async function runMap() {
    addLog('calling onMap([1,2,3,4,5], n => n * n)...')
    const result = await onMap([1, 2, 3, 4, 5], async (n) => n * n)
    addLog(`map result → ${JSON.stringify(result)}`)
    setState((s) => ({ ...s, mapResult: result }))
  }

  async function runReduce() {
    addLog('calling onReduce([1,2,3,4,5], (acc,n) => acc+n, 0)...')
    const result = await onReduce([1, 2, 3, 4, 5], async (acc, n) => acc + n, 0)
    addLog(`reduce result → ${result}`)
    setState((s) => ({ ...s, reduceResult: result }))
  }

  async function runShieldReturn() {
    addLog('shield: calling onGetTypedAdder()...')
    const add = await onGetTypedAdder()
    // Valid call
    const ok = await add(3, 4)
    addLog(`add(3, 4) → ${ok}`)
    setState((s) => ({ ...s, shieldReturnOk: ok }))
    // Invalid call — pass strings instead of numbers
    try {
      // @ts-expect-error The server should refuse strings.
      await add('not', 'numbers')
      setState((s) => ({ ...s, shieldReturnError: 'NO_ERROR' }))
    } catch (err: any) {
      addLog(`add("not", "numbers") → error: ${err.message}`)
      setState((s) => ({ ...s, shieldReturnError: err.message }))
    }
    const [row] = await onGetRows()
    if (!row) throw new Error('Expected a row')
    const shieldRowOk = await row.remove(1)
    setState((s) => ({ ...s, shieldRowOk }))
    try {
      // @ts-expect-error The server should refuse a string here too.
      await row.remove('x')
      setState((s) => ({ ...s, shieldRowError: 'NO_ERROR' }))
    } catch (err: any) {
      addLog(`rows[0].remove("x") → error: ${err.message}`)
      setState((s) => ({ ...s, shieldRowError: err.message }))
    }
  }

  async function runCallbackShield() {
    addLog('shield: calling onCallBack({ cb: () => 42 })...')
    const ok = await onCallBack({ cb: async () => 42 })
    addLog(`onCallBack({ cb: () => 42 }) → ${ok}`)
    setState((s) => ({ ...s, shieldCallbackOk: ok }))
    try {
      // @ts-expect-error The callback should return a number.
      const bad = await onCallBack({ cb: async () => 'not-a-number' })
      setState((s) => ({ ...s, shieldCallbackError: `NO_ERROR:${bad}` }))
    } catch (err: any) {
      addLog(`onCallBack({ cb: () => 'not-a-number' }) → error: ${err.message}`)
      setState((s) => ({ ...s, shieldCallbackError: err.message }))
    }
  }

  async function runUpload() {
    const content = 'x'.repeat(1024 * 100) // 100KB
    const file = new File([content], 'test-upload.txt', { type: 'text/plain' })
    const progress: number[] = []
    addLog(`uploading ${file.name} (${file.size} bytes)...`)
    const result = await onUpload(file, async (percent) => {
      progress.push(percent)
      setState((s) => ({ ...s, uploadProgress: [...progress] }))
    })
    addLog(`upload done: ${result.name} (${result.size} bytes), ${progress.length} progress updates`)
    setState((s) => ({ ...s, uploadResult: result }))
  }

  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])

  return (
    <div id={hydrated ? 'hydrated' : undefined} className="p-8 max-w-2xl space-y-8">
      <h1 className="text-xl font-semibold">Function passing demo</h1>

      {/* Greeter */}
      <section className="space-y-2">
        <h2 className="font-medium">Simple function</h2>
        <button id="greeter-run" onClick={runGreeter} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="greeter-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.greeterResult)}
        </pre>
      </section>

      {/* Adder */}
      <section className="space-y-2">
        <h2 className="font-medium">Stateful function (server-side closure)</h2>
        <button id="adder-run" onClick={runAdder} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="adder-results" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.adderResults)}
        </pre>
      </section>

      {/* Echo with call count */}
      <section className="space-y-2">
        <h2 className="font-medium">Function with server-side call counter</h2>
        <button id="echo-run" onClick={runEcho} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="echo-results" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.echoResults)}
        </pre>
      </section>

      {/* Map */}
      <section className="space-y-2">
        <h2 className="font-medium">Pass function as argument — map</h2>
        <p className="text-xs text-zinc-500">
          Client passes <code>n =&gt; n * n</code>; server applies it to [1,2,3,4,5]
        </p>
        <button id="map-run" onClick={runMap} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="map-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.mapResult)}
        </pre>
      </section>

      {/* Per-call idleTimeout */}
      <section className="space-y-2">
        <h2 className="font-medium">Per-call idleTimeout reaches a callback's channel</h2>
        <p className="text-xs text-zinc-500">
          <code>withContext(onMap, {'{ channel: { idleTimeout: 0 } }'})</code>: its connection closes once the
          callback's channel does
        </p>
        <button id="idle-timeout-run" onClick={runIdleTimeout} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="idle-timeout-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.idleTimeoutResult)}
        </pre>
      </section>

      {/* Unawaited callback */}
      <section className="space-y-2">
        <h2 className="font-medium">The server calls a failing callback without awaiting it</h2>
        <button id="unawaited-run" onClick={runUnawaited} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="unawaited-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.unawaitedResult)}
        </pre>
      </section>

      {/* Reduce */}
      <section className="space-y-2">
        <h2 className="font-medium">Pass function as argument — reduce</h2>
        <p className="text-xs text-zinc-500">
          Client passes <code>(acc, n) =&gt; acc + n</code>; server reduces [1,2,3,4,5]
        </p>
        <button id="reduce-run" onClick={runReduce} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="reduce-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.reduceResult)}
        </pre>
      </section>

      {/* Shield: returned function args */}
      <section className="space-y-2">
        <h2 className="font-medium">Shield: returned function args</h2>
        <p className="text-xs text-zinc-500">
          Server returns <code>(a: number, b: number) =&gt; number</code>; client calls with wrong types
        </p>
        <button id="shield-return-run" onClick={runShieldReturn} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="shield-return-ok" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldReturnOk)}
        </pre>
        <pre id="shield-return-error" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldReturnError)}
        </pre>
        <pre id="shield-row-ok" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldRowOk)}
        </pre>
        <pre id="shield-row-error" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldRowError)}
        </pre>
      </section>

      {/* Shield: callback return value */}
      <section className="space-y-2">
        <h2 className="font-medium">Shield: client-callback return value</h2>
        <p className="text-xs text-zinc-500">
          Server expects <code>cb(): Promise&lt;number&gt;</code>; client returns a string on the bad call
        </p>
        <button id="shield-callback-run" onClick={runCallbackShield} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="shield-callback-ok" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldCallbackOk)}
        </pre>
        <pre id="shield-callback-error" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.shieldCallbackError)}
        </pre>
      </section>

      {/* Search box */}
      <section className="space-y-2">
        <h2 className="font-medium">Search box: each keystroke aborts the last one's call</h2>
        <p className="text-xs text-zinc-500">
          Each call passes a callback; the first call is aborted before its request leaves
        </p>
        <button id="search-run" onClick={runSearch} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="search-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.searchResult)}
        </pre>
      </section>

      {/* Upload with progress */}
      <section className="space-y-2">
        <h2 className="font-medium">File upload with progress callback</h2>
        <p className="text-xs text-zinc-500">
          Client passes <code>onProgress</code> callback; server calls it while streaming the file
        </p>
        <button id="upload-run" onClick={runUpload} className="px-3 py-1 border rounded text-sm">
          Run
        </button>
        <pre id="upload-progress" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.uploadProgress)}
        </pre>
        <pre id="upload-result" className="text-sm bg-zinc-50 p-2 rounded">
          {JSON.stringify(state.uploadResult)}
        </pre>
      </section>

      {/* Log */}
      <section className="space-y-1">
        <h2 className="font-medium">Log</h2>
        <div id="fn-log" className="text-xs font-mono space-y-0.5">
          {log.map((entry, i) => (
            <div key={i} className="text-zinc-600">
              {entry}
            </div>
          ))}
        </div>
      </section>
    </div>
  )
}
