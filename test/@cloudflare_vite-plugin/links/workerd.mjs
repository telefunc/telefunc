export { withWorker, waitFor, waitForIdle, checkSequence, checkReceipts, checkDelivery, measure }

import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { createRequire } from 'node:module'
import { setTimeout as sleep } from 'node:timers/promises'
import { performance } from 'node:perf_hooks'

const require = createRequire(import.meta.url)
const requireWrangler = createRequire(require.resolve('wrangler'))
const { Miniflare, convertV4MiniflareOptions } = requireWrangler('miniflare')
const { build } = requireWrangler('esbuild')

async function withWorker(scale, run) {
  const { outputFiles } = await build({
    entryPoints: [fileURLToPath(new URL('./worker.mjs', import.meta.url))],
    bundle: true,
    format: 'esm',
    platform: 'node',
    conditions: ['worker'],
    external: ['cloudflare:*', 'virtual:*', 'vite', 'ts-morph', 'vite-node'],
    define: { LINKS_SCALE: JSON.stringify(scale), 'globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV': 'true' },
    write: false,
  })
  const runtime = new Miniflare(
    convertV4MiniflareOptions({
      modules: [{ type: 'ESModule', path: 'worker.mjs', contents: outputFiles[0].text }],
      compatibilityDate: '2026-03-29',
      compatibilityFlags: ['nodejs_compat'],
      durableObjects: { TelefuncDurableObject: { className: 'TelefuncDurableObject', useSQLite: true } },
      // To stdout: these runs log the losses they provoke, and test-e2e fails a command that writes to stderr.
      handleStructuredLogs: ({ message }) => console.log(message),
    }),
  )
  const request = async (route, params = {}) => {
    const url = 'http://links.test/' + route + '?' + new URLSearchParams(params)
    const response = await runtime.dispatchFetch(url, { signal: AbortSignal.timeout(30_000) })
    const body = await response.text()
    assert(response.ok, body)
    return JSON.parse(body)
  }
  try {
    await run(request)
  } finally {
    await runtime.dispose()
  }
}

async function waitFor(get, matches, attempts = 60) {
  let result
  for (let i = 0; i < attempts; i++) {
    result = await get()
    if (matches(result)) return result
    await sleep(25)
  }
  throw new Error('The receiver did not advance: ' + JSON.stringify(result))
}

/** Waits till no receiver reads a frame on two polls in a row: what the links still hold then was shed. */
async function waitForIdle(request) {
  let quiet = 0
  await waitFor(
    async () => (quiet = (await request('reading')) === 0 ? quiet + 1 : 0),
    (polls) => polls === 2,
    400,
  )
}

function checkSequence(values, count) {
  assert.equal(values.length, count)
  values.forEach((value, index) => assert.equal(value, index + 1))
}

function checkReceipts(answers, count) {
  assert(answers.every(Number.isInteger), JSON.stringify(answers))
  checkSequence(
    answers.sort((a, b) => a - b),
    count,
  )
}

async function checkDelivery(request, target, count) {
  const seqs = await waitFor(
    () => request('receiver-stats', target),
    (frames) => frames.length >= count,
  )
  checkSequence(seqs, count)
}

async function measure() {
  const workloads = [
    ['p4', { count: 10_000, size: 4096, hz: 0 }],
    ['p64', { count: 1000, size: 65_536, hz: 0 }],
    ['room', { count: 1000, size: 4096, hz: 1000 }],
  ]
  const receivers = [
    { id: 'receiver-wnam', bucket: 'wnam' },
    { id: 'receiver-weur', bucket: 'weur' },
  ]
  for (const [mode, workload] of workloads) {
    await withWorker(1, async (request) => {
      if (mode === 'room') await request('room')
      for (const receiver of receivers) await request('receiver', { mode, ...receiver })
      const initial = await request('counters')
      const rowsBefore = await request('rows', { mode })
      const start = performance.now()
      const published = await request('publish', { mode, ...workload })
      const wall = performance.now() - start
      for (const { id } of receivers) await checkDelivery(request, { id, mode }, workload.count)
      const after = await request('counters')
      const rows = (await request('rows', { mode })) - rowsBefore
      const counts = Object.fromEntries(Object.keys(initial).map((key) => [key, after[key] - initial[key]]))
      console.log(JSON.stringify({ mode, ...workload, ...published, wall, rows, ...counts }))
      assert.equal(counts.unary, 0)
      assert.equal(counts.opens, 3)
      assert.equal(counts.forwards, 0)
      assert.equal(rows, 1)
      const closed = await waitFor(
        () => request('counters'),
        (got) => got.disposed >= after.disposed + 3,
      )
      const second = await request('publish', { mode, count: 1, size: workload.size, hz: 0 })
      assert.equal(second.last, workload.count + 1)
      const reopened = await request('counters')
      assert.equal(reopened.opens - after.opens, 3)
      await waitFor(
        () => request('counters'),
        (got) => got.disposed >= closed.disposed + 3,
      )
      if (mode === 'room') assert.equal(await request('control'), 1)
      await request('abort', { id: 'authority', mode })
      if (mode === 'room') {
        assert.equal(await request('control', { read: '' }), 1)
        assert.equal(await request('control'), 2)
      }
      const restarted = await request('publish', { mode, count: 1, size: workload.size, hz: 0 })
      assert.equal(restarted.last, 65_537)
    })
  }
}
