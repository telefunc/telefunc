import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { performance } from 'node:perf_hooks'

const require = createRequire(import.meta.url)
const requireWrangler = createRequire(require.resolve('wrangler'))
const { Miniflare, convertV4MiniflareOptions } = requireWrangler('miniflare')
const { build } = requireWrangler('esbuild')
const MiB = 1024 * 1024
const root = fileURLToPath(new URL('../../../', import.meta.url))

async function withWorker(source, scale, run) {
  const telefunc = resolve(source, 'packages/telefunc')
  const room = resolve(source, 'packages/room/src')
  const { outputFiles } = await build({
    entryPoints: [fileURLToPath(new URL('./worker.mjs', import.meta.url))],
    bundle: true,
    ignoreAnnotations: true,
    format: 'esm',
    platform: 'node',
    conditions: ['worker'],
    external: ['cloudflare:*', 'virtual:*', 'vite', 'ts-morph', 'vite-node'],
    define: { BENCH_SCALE: JSON.stringify(scale), 'globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV': 'true' },
    alias: {
      'telefunc/cloudflare': resolve(telefunc, 'serve/cloudflare.ts'),
      'telefunc/client': resolve(telefunc, 'node/client.ts'),
      'telefunc/__internal': resolve(telefunc, 'node/server/__internal.ts'),
      telefunc: resolve(telefunc, 'node/server/index.ts'),
      'telefunc-source': telefunc,
      'room-source': room,
    },
    write: false,
  })
  const runtime = new Miniflare(
    convertV4MiniflareOptions({
      modules: [{ type: 'ESModule', path: 'worker.mjs', contents: outputFiles[0].text }],
      compatibilityDate: '2026-03-29',
      compatibilityFlags: ['nodejs_compat'],
      durableObjects: { TelefuncDurableObject: { className: 'TelefuncDurableObject', useSQLite: true } },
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

async function waitFor(get, matches) {
  let result
  for (let attempts = 0; attempts < 60; attempts++) {
    result = await get()
    if (matches(result)) return result
    await sleep(25)
  }
  throw new Error('The receiver did not advance: ' + JSON.stringify(result))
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

async function measure(source, label) {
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
    await withWorker(source, 1, async (request) => {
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
      console.log(JSON.stringify({ label, mode, ...workload, ...published, wall, rows, ...counts }))
      if (label === 'baseline') return
      assert.equal(counts.unary, 0)
      assert.equal(counts.opens, 3)
      assert.equal(counts.forwards, 0)
      assert.equal(rows, 1)
      await waitFor(
        () => request('counters'),
        (got) => got.disposed >= after.disposed + 3,
      )
      const second = await request('publish', { mode, count: 1, size: workload.size, hz: 0 })
      assert.equal(second.last, workload.count + 1)
      const reopened = await request('counters')
      assert.equal(reopened.opens - after.opens, 3)
      await waitFor(
        () => request('counters'),
        (got) => got.disposed >= reopened.disposed + 3,
      )
      await request('abort', { id: 'authority', mode })
      const restarted = await request('publish', { mode, count: 1, size: workload.size, hz: 0 })
      assert.equal(restarted.last, 65_537)
    })
  }
}

async function exerciseLinks() {
  await withWorker(root, 1, async (request) => {
    const peer = 'peer-slots'
    assert.deepEqual(await request('exercise', { mode: 'slots', peer }), [0, 0, null, 0, 0])
    assert.deepEqual(await request('probes', { id: peer }), [1, 2, 4, 5])
    assert.deepEqual(await request('exercise', { mode: 'large-siblings', peer: 'slow-large' }), [0, 0, 0, 0, 0, 0, 0])
    assert.deepEqual(await request('probes', { id: 'slow-large' }), [1, 2])
    assert.deepEqual(await request('probes', { id: 'fast-sib' }), [1, 2, 3])
    assert.deepEqual(await request('probes', { id: 'fast-lossy' }), [1, 2])
    assert.equal(await request('exercise', { mode: 'large-budget', peer: 'slow-large-budget' }), 2)
    assert.deepEqual(await request('probes', { id: 'slow-large-budget' }), [1])
    const before = await request('counters')
    assert.equal(await request('exercise', { mode: 'budget', peer: 'peer-budget' }), 32)
    assert.deepEqual(await request('probes', { id: 'peer-sibling' }), [1, 2])
    const after = await request('counters')
    assert.equal(after.opens - before.opens, 2)
    const cursor = await request('exercise', { mode: 'budget-slots', peer: 'peer-backlog' })
    assert.deepEqual(cursor, { answers: [0, null, 0], shed: 32 })
    assert.deepEqual(await request('probes', { id: 'peer-cursor' }), [1, 3])
    const ordinary = await request('exercise', { mode: 'ordinary-budget' })
    assert(ordinary.queuedImmediately <= 32 * MiB, JSON.stringify(ordinary))
    assert(ordinary.queuedAfterGrace <= 16 * MiB, JSON.stringify(ordinary))
    assert.equal(ordinary.shed, 4)
    assert.deepEqual(await request('probes', { id: 'fast-ordinary' }), [1, 2])
    console.log(JSON.stringify({ mode: 'ordinary-budget', ...ordinary, healthy: 2 }))
    for (const suffix of [0, 1, 2, 3, 'mixed']) await request('room', { id: 'budget-' + suffix })
    for (const [mode, first, shed] of [
      ['room-call-budget', [1, 1, 1, 1], 3],
      ['room-mixed-call-budget', [1, 0], 1],
    ]) {
      const result = await request('exercise', { mode })
      assert.deepEqual(result, { queued: 20 * MiB + 256, first, kept: 1, shed })
      console.log(JSON.stringify({ mode, ...result }))
    }
    const killed = 'peer-abort'
    const pending = assert.rejects(request('exercise', { mode: 'killed', peer: killed }), /Durable Object/)
    await waitFor(
      () => request('probes', { id: killed }),
      (seqs) => seqs.length === 1,
    )
    await request('abort', { id: killed })
    await pending
    assert.equal(await request('exercise', { mode: 'after', peer: killed }), 0)
    assert.deepEqual(await request('probes', { id: killed }), [1, 2])
    console.log('Link replacement, sibling isolation, and abort recovery passed')
  })
}

async function exerciseRoom() {
  await withWorker(root, 1, async (request) => {
    const mode = 'room'
    await request('room')
    await request('receiver', { mode, id: 'room-receiver', bucket: 'weur' })
    assert.deepEqual(await request('lease-expiry', { mode }), [1, 0])
    assert.deepEqual(await request('released-route'), [0, 1])
    assert.equal(await request('release-retries'), 1)
    const alarm = await request('join-for-alarm', { id: 'handoff' })
    assert(alarm > 10_000, `Unexpected post-handoff alarm in ${alarm} ms`)
    await request('pause-room')
    const burst = await request('publish', { mode, count: 12, size: 1024 * 1024, hz: 0 })
    assert.equal(burst.last, 12)
    const delivered = await waitFor(
      () => request('receiver-stats', { mode, id: 'room-receiver' }),
      (seqs) => seqs.at(-1) === 12,
    )
    assert.deepEqual(delivered, [1, 12])
    const before = await request('rows', { mode })
    await request('publish', { mode, count: 1000, size: 4096, hz: 1000 })
    const rows = (await request('rows', { mode })) - before
    assert.equal(rows, 0)
    await sleep(1250)
    const closed = await request('counters')
    await request('exercise', { mode: 'renew' })
    const renewed = await request('counters')
    assert.equal(renewed.opens, closed.opens)
    assert.equal(renewed.unary, closed.unary + 1)
    console.log(JSON.stringify({ roomCoalesced: delivered, steadyRows: rows, postHandoffAlarm: alarm }))
  })
}

async function exerciseStalledRoomUplink() {
  await withWorker(root, 1, async (request) => {
    const mode = 'room-uplink'
    const id = 'uplink-receiver'
    await request('room')
    await request('receiver', { mode, id, bucket: 'weur' })
    await request('pause-uplink')
    const { first, newest, rejected, dropped } = await request('regression', { mode })
    assert.equal(rejected, 0)
    assert.equal(dropped, 34)
    assert.equal(first.value?.seq, 1)
    assert.equal(newest.value?.seq, 2)
    const delivered = await waitFor(
      () => request('receiver-stats', { mode, id }),
      (frames) => frames.length === 2,
    )
    assert.deepEqual(delivered, [
      [1, 1],
      [2, 36],
    ])
    console.log(JSON.stringify({ mode, rejected, dropped, delivered }))
  })
}

async function exerciseSharedRoomRelay() {
  await withWorker(root, { weur: 2 }, async (request) => {
    const mode = 'room-shared-relay'
    const id = 'relay-receiver'
    await request('room', { id: 'relay-a' })
    await request('room', { id: 'relay-b' })
    await request('receiver', { mode, id, bucket: 'weur' })
    await request('pause-room')
    const commit = (id, value, bytes) => request('regression', { mode, id, value, bytes })
    assert.equal((await commit('relay-a', 1, MiB)).seq, 1)
    await waitFor(
      () => request('slow-started'),
      (count) => count === 1,
    )
    assert.equal((await commit('relay-a', 2, MiB / 2)).seq, 2)
    assert.equal((await commit('relay-b', 3, MiB / 2)).seq, 1)
    const delivered = await waitFor(
      () => request('receiver-stats', { mode, id }),
      (frames) => frames.includes(3),
    )
    assert.deepEqual(delivered, [1, 2, 3])
    assert.equal((await request('counters')).forwards, 3)
    console.log(JSON.stringify({ mode, delivered }))
  })
}

async function exerciseRelay() {
  await withWorker(root, { weur: 2, wnam: 1 }, async (request) => {
    const mode = 'p4'
    await request('receiver', { mode, id: 'relay-weur', bucket: 'weur' })
    await request('receiver', { mode, id: 'direct-wnam', bucket: 'wnam' })
    await request('publish', { mode, count: 1000, size: 4096, hz: 0 })
    const { opens, forwards } = await request('counters')
    assert.equal(opens, 4)
    assert.equal(forwards, 1000)
    checkSequence(await request('receiver-stats', { mode, id: 'relay-weur' }), 1000)
    checkSequence(await request('receiver-stats', { mode, id: 'direct-wnam' }), 1000)
    console.log('The weur relay and direct wnam links delivered 1,000 frames in order')
  })
}

async function exerciseFanout() {
  for (const [scale, bucket, modes] of [
    [1, 'wnam', ['direct-lossy', 'direct-reliable']],
    [{ weur: 2 }, 'weur', ['room-reliable', 'relay-reliable']],
    [{ weur: 2, wnam: 2 }, 'wnam', ['relay-cross-region']],
  ]) {
    await withWorker(root, scale, async (request) => {
      const relayed = scale !== 1
      for (const mode of modes) {
        const room = mode === 'room-reliable'
        const slow = mode + '-slow'
        const fast = mode + '-fast'
        const count = room ? 38 : relayed ? 70 : 12
        if (room) await request('room')
        const lossy = mode === 'direct-lossy'
        const stall = lossy ? 800 : 1250
        await request('receiver', { id: slow, mode, bucket: relayed ? bucket : 'weur', stall })
        const healthy = relayed && !room ? [fast, fast + '-second'] : [fast]
        for (const id of healthy) await request('receiver', { id, mode, bucket })
        const received = (id) => request('receiver-stats', { id, mode })
        const publishers = mode === 'relay-cross-region' ? ['publisher', 'publisher-second'] : ['publisher']
        const broadcast = Promise.all(publishers.map((id) => request('regression', { id, mode }))).then((answers) =>
          answers.flat(),
        )
        void broadcast.catch(() => {})
        await waitFor(() => request('stalled', { id: slow }), Boolean)
        for (const id of healthy) await checkDelivery(request, { id, mode }, count)
        if (room || lossy) checkSequence(await broadcast, count)
        if (mode !== 'relay-cross-region') {
          assert(await request('stalled', { id: slow }), `${mode}: slow member finished before the healthy burst`)
        }
        const answers = await broadcast
        const losses = answers.filter((answer) => typeof answer === 'object')
        const expectedSlow = room ? 1 : count - losses.length
        const slowReceived = await waitFor(
          () => received(slow),
          (seqs) => (lossy ? seqs.at(-1) === count : seqs.length >= expectedSlow),
        )
        for (const id of healthy) checkSequence(await received(id), count)
        let shedAfter
        if (relayed) {
          assert.equal(slowReceived[0], 1)
          assert(slowReceived.length < count, `${mode}: relay did not shed its slow member`)
          if (!room) {
            assert.equal(losses.length, count - slowReceived.length)
            for (const { error, cause } of losses) {
              assert.match(error, /lost to 1\/3 Durable Objects/)
              assert.match(cause, /queue budget/)
            }
            shedAfter = Math.min(...losses.map(({ elapsed }) => elapsed))
            assert(shedAfter >= 500 && shedAfter < stall, `${mode}: leaf shed after ${shedAfter} ms`)
          }
        } else if (mode === 'direct-lossy') {
          assert.deepEqual(slowReceived, [1, 12])
        } else {
          checkSequence(answers, count)
          checkSequence(slowReceived, count)
        }
        console.log(JSON.stringify({ mode, healthy: healthy.map(() => count), slowReceived, shedAfter }))
      }
    })
  }
}

async function exerciseStalledHops() {
  await withWorker(root, { weur: 2, wnam: 2 }, async (request) => {
    const mode = 'stalled-relay'
    await request('receiver', { id: 'weur-member', mode, bucket: 'weur' })
    await request('receiver', { id: 'wnam-member', mode, bucket: 'wnam' })
    const broadcast = request('regression', { mode })
    void broadcast.catch(() => {})
    const { relay } = await waitFor(
      () => request('held-calls'),
      ({ relay }) => relay === 35,
    )
    assert(await request('stalled', { id: 'telefunc:broadcast:weur:0' }))
    const losses = (await broadcast).filter((answer) => typeof answer === 'object')
    assert(losses.length > 0)
    for (const { error, cause } of losses) {
      assert.match(error, /lost to 1\/2 Durable Objects/)
      assert.match(cause, /telefunc:broadcast:weur:0.*queue budget/)
    }
    const shedAfter = Math.min(...losses.map(({ elapsed }) => elapsed))
    assert(shedAfter >= 1000 && shedAfter < 2500, `${mode}: shed after ${shedAfter} ms`)
    await checkDelivery(request, { id: 'wnam-member', mode }, 70)
    console.log(JSON.stringify({ mode, healthy: 70, callsAtFirstStall: relay, lost: losses.length, shedAfter }))
  })
  await withWorker(root, 1, async (request) => {
    const mode = 'stalled-authority'
    const sibling = { mode: 'session-5', id: 'healthy-sibling' }
    await request('receiver', { ...sibling, bucket: 'weur' })
    const stalled = request('regression', { mode })
    void stalled.catch(() => {})
    await waitFor(
      () => request('held-calls'),
      ({ authority }) => authority === 74,
    )
    checkReceipts(await request('regression', { mode: sibling.mode }), 5)
    checkSequence(await request('receiver-stats', sibling), 5)
    const answers = await stalled
    const { authority } = await request('held-calls')
    assert.equal(authority, 74)
    assert.equal(answers.length, 110)
    assert.equal(answers.filter((answer) => typeof answer === 'number').length, 74)
    const losses = answers.filter((answer) => typeof answer === 'object')
    for (const { error, elapsed } of losses) {
      assert.match(error, /telefunc:broadcast:authority:stalled-authority(?:-second)?.*queue budget/)
      assert(elapsed >= 1500 && elapsed < 2500, `${mode}: shed after ${elapsed} ms`)
    }
    const shedAfter = Math.min(...losses.map(({ elapsed }) => elapsed))
    console.log(
      JSON.stringify({ mode, healthyDuringStall: 5, callsDuringStall: authority, lost: losses.length, shedAfter }),
    )
  })
}

async function exerciseBursts() {
  for (const [scale, bursts] of [
    [
      1,
      [
        ['lossy-25', 25],
        ['session-38', 38, 2, 80, 'wnam'],
        ['session-10', 10],
        ['worker-38', 38],
        ['worker-10', 10, 2],
        ['session-12', 12, 3],
        ['session-5', 5, 10],
        ['worker-lossy-5', 5, 10],
        ['room-worker', 5, 10],
        ['direct-stream', 65, 1, 10],
        ['large-order', 3],
        ['large-order-publish', 3],
      ],
    ],
    [
      { weur: 2 },
      [
        ['lossy-25', 25],
        ['relay-1-20', 2],
        ['relay-10-10', 2],
        ['relay-10-9', 2],
        ['session-38', 38, 2],
        ['relay-stream', 60, 1, 10],
        ['worker-stream', 60, 1, 10],
      ],
    ],
    [{ weur: 2, wnam: 2 }, [['session-38', 38, 1, 5, 'wnam']]],
  ]) {
    await withWorker(root, scale, async (request) => {
      for (const [mode, count, subscribers = 1, pace = 0, bucket = 'weur'] of bursts) {
        if (mode === 'room-worker') await request('room')
        const ids = Array.from({ length: subscribers }, (_, i) => mode + '-receiver-' + i)
        for (const id of ids) await request('receiver', { mode, id, bucket, pace })
        checkReceipts(await request('regression', { mode }), count)
        for (const id of ids) await checkDelivery(request, { id, mode }, count)
        console.log(JSON.stringify({ mode, scale, bucket, pace, delivered: ids.map(() => count) }))
      }
    })
  }
}

async function exercisePayloads() {
  await withWorker(root, 1, async (request) => {
    await request('room')
    for (const [mode, expected] of [
      [
        'room-copy',
        [
          [1, 0x11],
          [2, 0xaa],
        ],
      ],
      [
        'large-text',
        [
          [1, 1, true],
          [2, 8.5 * MiB, true],
        ],
      ],
      [
        'large-binary',
        [
          [1, 16, true],
          [2, 17 * MiB, true],
        ],
      ],
    ]) {
      const id = mode + '-receiver'
      await request('receiver', { mode, id, bucket: 'weur', stall: 100 })
      assert.deepEqual(await request('regression', { mode }), [1, 2])
      const delivered = await waitFor(
        () => request('receiver-stats', { mode, id }),
        (frames) => frames.length >= 2,
      )
      assert.deepEqual(delivered, expected)
      console.log(JSON.stringify({ mode, delivered }))
    }
  })
}

async function exercisePressureIsolation() {
  const mode = 'fanout'
  await withWorker(root, { weur: 2, wnam: 2 }, async (request) => {
    const regions = ['weur', 'wnam']
    for (const bucket of regions) await request('receiver', { mode, id: bucket, bucket, pace: 20 })
    checkSequence(
      (await request('regression', { mode })).sort((a, b) => a - b),
      2,
    )
    for (const id of regions) checkSequence(await request('receiver-stats', { mode, id }), 2)
    console.log(JSON.stringify({ mode, regions, delivered: [2, 2] }))
  })

  await withWorker(root, 1, async (request) => {
    const lossy = 'worker-shared-large-lossy'
    const ids = Array.from({ length: 10 }, (_, i) => 'leaf-' + i)
    for (const id of ids) await request('receiver', { mode: lossy, id, bucket: 'weur', pace: 20 })
    checkSequence(
      (await request('regression', { mode: lossy })).sort((a, b) => a - b),
      2,
    )
    for (const id of ids) await checkDelivery(request, { id, mode: lossy }, 2)
    console.log(JSON.stringify({ mode: lossy, delivered: ids.map(() => 2) }))
  })
}

async function exerciseHardPressure() {
  await withWorker(root, { weur: 2 }, async (request) => {
    await pressure(request, 'relay-pressure', [12], [11, 11], 1)
    await sharedPressure(request, 'relay-shared-pressure', Array(32).fill(MiB / 2), Array(20).fill(MiB / 2), 450)
  })
  await withWorker(root, 1, async (request) => {
    await request('room')
    await pressure(request, 'room-pressure-siblings', [12], [11, 11], 1)
    await pressure(request, 'room-pressure-heavy', [8.5, 8], [15.9], 1)
    await pressure(request, 'room-pressure-many', [9], [8, 8, 8, 8], 2)
    await pressure(request, 'room-cursor-pressure', [], [11, 11, 11], 1, 1)
    await pressure(request, 'room-pressure-cursors', [], [15, 15, 15], 1, 5)
    await mixedPressure(request, 2, 0.25, 15.7, 15.9)
    await mixedPressure(request, 4, 0.5, 7.6, 7.9)
    await sharedPressure(request, 'room-shared-pressure', [MiB, 15 * MiB], [16, 9 * MiB], 350)
  })
}

async function sharedPressure(request, mode, sharedSizes, slowSizes, stall) {
  const room = mode.startsWith('room')
  const slowKeys = [mode + '-slow-0', mode + '-slow-1']
  const healthy = Array.from({ length: 10 }, (_, i) => ({ id: mode + '-' + i, mode }))
  const slow = slowKeys.map((id) => ({ id, mode: room ? mode : id }))
  for (const target of healthy) await request('receiver', { ...target, bucket: 'weur', track: mode, pace: 80 })
  for (const target of slow) await request('receiver', { ...target, bucket: 'weur', track: target.id, stall })
  const frames = [
    ...sharedSizes.map((bytes) => [mode, bytes, false]),
    ...slowKeys.flatMap((key) => slowSizes.map((bytes) => [key, bytes, false])),
  ]
  const answers = await request('regression', { mode, frames: JSON.stringify(frames) })
  const received = (target) => request('receiver-stats', target)
  const healthySeqs = await waitFor(
    () => Promise.all(healthy.map(received)),
    (values) => values.every((seqs) => seqs.length >= sharedSizes.length),
  )
  for (const seqs of healthySeqs) checkSequence(seqs, sharedSizes.length)
  const deliveries = await waitFor(
    () => Promise.all(slow.map(received)),
    (values) => values.every((seqs) => seqs.length > 0) && values.some((seqs) => seqs.length === slowSizes.length),
  )
  for (const seqs of deliveries) checkSequence(seqs, seqs.length)
  const delivered = deliveries.map((seqs) => seqs.length).sort((a, b) => a - b)
  assert(delivered[0] < slowSizes.length, JSON.stringify(deliveries))
  assert.equal(answers.length, frames.length)
  if (room) {
    assert.deepEqual(delivered, [1, 2])
    assert(answers.every(Number.isInteger), JSON.stringify(answers))
  } else {
    checkReceipts(answers.slice(0, sharedSizes.length), sharedSizes.length)
    const losses = answers.filter((answer) => typeof answer === 'object')
    assert.equal(losses.length, slowSizes.length - delivered[0])
    for (const { error, cause } of losses) {
      assert.match(error, /lost to 1\/1 Durable Objects/)
      assert.match(cause, /queue budget/)
    }
  }
  console.log(JSON.stringify({ mode, healthy: healthySeqs.map((seqs) => seqs.length), slow: delivered }))
}

async function mixedPressure(request, peers, docMiB, camMiB, slowMiB) {
  const mode = 'room-mixed-pressure-' + peers
  const id = mode + '-alice'
  const doc = id + '-doc'
  const cam = id + '-cam'
  await request('receiver', { id, mode, track: doc, bucket: 'weur', pace: 80 })
  await request('receiver', { id, mode: mode + '-cam', track: cam, bucket: 'weur', pace: 80 })
  const frames = [
    [doc, MiB, false],
    [doc, docMiB * MiB, false],
    [cam, Math.floor(camMiB * MiB), true],
  ]
  const slow = Array.from({ length: peers }, (_, i) => ({ id: mode + '-slow-' + i, mode }))
  for (const receiver of slow) {
    await request('receiver', { ...receiver, track: receiver.id, bucket: 'weur', stall: 350 })
    frames.push([receiver.id, 16, false], [receiver.id, Math.floor(slowMiB * MiB), false])
  }
  const opensBefore = await request('counters', { id })
  const answers = await request('regression', { mode, frames: JSON.stringify(frames) })
  assert.equal(answers.length, frames.length)
  assert(answers.every(Number.isInteger), JSON.stringify(answers))
  const received = (target) => request('receiver-stats', target)
  await checkDelivery(request, { id, mode }, 2)
  await checkDelivery(request, { id, mode: mode + '-cam' }, 1)
  const deliveries = await waitFor(
    () => Promise.all(slow.map(received)),
    (values) => values.reduce((sum, seqs) => sum + seqs.length, 0) >= 2 * peers - 1,
  )
  assert.deepEqual(deliveries.map((seqs) => seqs.length).sort(), [1, ...Array(peers - 1).fill(2)])
  for (const seqs of deliveries) checkSequence(seqs, seqs.length)
  const aliceOpens = (await request('counters', { id })) - opensBefore
  assert.equal(aliceOpens, 1)
  console.log(JSON.stringify({ mode, aliceOpens, aliceDoc: [1, 2], aliceCam: [1], slow: deliveries }))
}

async function pressure(request, mode, reliable, slow, dropped, cursors = 0) {
  const frames = []
  const receivers = []
  const room = mode.startsWith('room')
  const add = async (name, sizes, { stall, pace, lossy, first = 16 }) => {
    const id = mode + '-' + name
    const stats = { id, mode: room ? mode : id }
    await request('receiver', { ...stats, bucket: 'weur', stall: stall ?? 0, pace: pace ?? 0 })
    frames.push([id, first, false], ...sizes.map((size) => [id, Math.floor(size * MiB), lossy]))
    receivers.push({ stats, count: sizes.length + 1, stall })
  }
  if (reliable.length > 0) await add('reliable', reliable, { pace: 80, lossy: false })
  for (let i = 0; i < cursors; i++) await add('cursor-' + i, [1 / 1024], { pace: 80, lossy: true, first: MiB })
  for (let i = 0; i < slow.length; i++) await add('slow-' + i, [slow[i]], { stall: 350, lossy: cursors === 0 })
  const answers = await request('regression', { mode, frames: JSON.stringify(frames) })
  assert.equal(answers.length, frames.length)
  assert(answers.every(Number.isInteger), JSON.stringify(answers))
  const received = ({ stats }) => request('receiver-stats', stats)
  const deliveries = await waitFor(
    () => Promise.all(receivers.map(received)),
    (values) => values.reduce((sum, seqs) => sum + seqs.length, 0) >= frames.length - dropped,
  )
  let lost = 0
  for (const [i, { count, stall }] of receivers.entries()) {
    const seqs = deliveries[i]
    checkSequence(seqs, stall ? seqs.length : count)
    assert(seqs.length >= 1 && seqs.length <= count, JSON.stringify(seqs))
    lost += count - seqs.length
  }
  assert.equal(lost, dropped, JSON.stringify(deliveries))
  console.log(JSON.stringify({ mode, delivered: deliveries.map((seqs) => seqs.length), lost }))
}

const [flag, baseline] = process.argv.slice(2)
if (flag === '--stalled-room-uplink') {
  await exerciseStalledRoomUplink()
  process.exit(0)
}
if (flag === '--shared-room-relay') {
  await exerciseSharedRoomRelay()
  process.exit(0)
}
if (flag === '--baseline' && baseline !== undefined) await measure(resolve(baseline), 'baseline')
await measure(root, 'head')
await exerciseLinks()
await exerciseRoom()
await exerciseSharedRoomRelay()
await exerciseStalledRoomUplink()
await exerciseRelay()
await exerciseFanout()
await exerciseStalledHops()
await exerciseBursts()
await exercisePayloads()
await exercisePressureIsolation()
await exerciseHardPressure()
