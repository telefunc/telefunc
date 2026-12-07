import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { withWorker, waitFor, checkSequence, checkReceipts, checkDelivery, measure } from './workerd.mjs'

const MiB = 1024 * 1024
// The first frame a receiver holds: larger than a link's small frames, so the large frames after it wait for its answer.
const HELD_BYTES = 128 * 1024
// How a link answers a lossy frame that went, and one that a newer frame of its slot replaced.
const sent = { kind: 'sent', answer: 0 }
const replaced = { kind: 'replaced', answer: 0 }

async function exerciseLinks() {
  await withWorker(1, async (request) => {
    const peer = 'peer-slots'
    assert.deepEqual(await request('exercise', { mode: 'slots', peer }), [0, 0, replaced, sent, sent])
    assert.deepEqual(await request('probes', { id: peer }), [1, 2, 4, 5])
    const siblings = await request('exercise', { mode: 'large-siblings', peer: 'slow-large' })
    assert.deepEqual(siblings, [...Array(6).fill(0), sent])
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
    assert.deepEqual(cursor, { answers: [0, replaced, sent], shed: 32 })
    assert.deepEqual(await request('probes', { id: 'peer-cursor' }), [1, 3])
    const ordinary = await request('exercise', { mode: 'ordinary-budget' })
    assert.deepEqual(ordinary, { immediate: 3, shed: 4 })
    assert.deepEqual(await request('probes', { id: 'fast-ordinary' }), [1, 2])
    console.log(JSON.stringify({ mode: 'ordinary-budget', ...ordinary, healthy: 2 }))
    for (const suffix of [0, 1, 2, 3, 'mixed']) await request('room', { id: 'budget-' + suffix })
    for (const [mode, first, shed] of [
      ['room-call-budget', [1, 1, 1, 1], 3],
      ['room-mixed-call-budget', [1, 0], 1],
    ]) {
      const result = await request('exercise', { mode })
      assert.deepEqual(result, { first, kept: 1, shed })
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
  await withWorker(1, async (request) => {
    const mode = 'room'
    await request('room')
    await request('receiver', { mode, id: 'room-receiver', bucket: 'weur' })
    assert.deepEqual(await request('lease-expiry', { mode }), ['renewed', 'lapsed'])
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
  await withWorker(1, async (request) => {
    const mode = 'room-uplink'
    const { answers, hooks } = await request('regression', { mode })
    // The publishes the last one replaced answer with its receipt, and their after-hooks don't run.
    assert.deepEqual(answers.slice(1, -1), Array(34).fill(answers.at(-1)))
    const accepted = [answers[0], answers.at(-1)]
    const receipts = hooks.map(({ seq, timestamp }) => ({ key: mode, seq, timestamp }))
    assert.deepEqual(accepted, receipts)
    const frames = hooks.map(({ seq, track, value }) => [seq, track, value])
    assert.deepEqual(frames, [
      [1, 'video', 1],
      [2, 'video', 36],
    ])
    console.log(JSON.stringify({ mode, replaced: answers.length - accepted.length, accepted, hooks }))
  })
}

// A cursor published at 60 Hz with no cap of the app's own, to a receiver that serves 12 lossy deliveries a second and
// one that keeps up: the slow one gets the newest within a bounded lag, and the other every position, as it does a burst.
async function exerciseLossyFlood() {
  for (const mode of ['room-flood', 'broadcast-flood']) {
    await withWorker(1, async (request) => {
      const slow = { mode, id: 'flood-slow' }
      const healthy = { mode, id: 'flood-healthy' }
      await request('flood-receiver', { ...slow, serve: 80 })
      await request('flood-receiver', { ...healthy, serve: 0 })
      const positions = async (target, count) => {
        const all = await waitFor(
          () => request('receiver-stats', target),
          (frames) => frames.some(([i]) => i === count - 1),
          400,
        )
        return all.filter(([i]) => i >= 0)
      }
      const count = 300
      const flood = await request('flood', { mode, id: healthy.id, count, hz: 60 })
      assert.deepEqual(flood.rejected, [])
      const kept = await positions(slow, count)
      // The positions published in the last 2 s.
      const lag = Math.max(...kept.filter(([i]) => i >= count - 120).map(([, lag]) => lag))
      assert(lag < 600, `${mode}: lag ${lag} ms at the end of the flood`)
      checkSequence(
        (await positions(healthy, count)).map(([i]) => i + 1),
        count,
      )

      await sleep(1500)
      await request('flood-receiver', { mode: mode + '-burst', id: healthy.id, serve: 0 })
      const burst = await request('flood', { mode: mode + '-burst', id: healthy.id, count: 30, hz: 0 })
      assert.deepEqual(burst.rejected, [])
      checkSequence(
        (await positions({ mode: mode + '-burst', id: healthy.id }, 30)).map(([i]) => i + 1),
        30,
      )
      console.log(JSON.stringify({ mode, slowKept: kept.length, slowLagAtEnd: lag, healthy: count, burst: 30 }))
    })
  }
}

async function exerciseSharedRoomRelay() {
  await withWorker({ weur: 2 }, async (request) => {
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
      (frames) => frames.length >= 3,
    )
    assert.deepEqual(
      delivered.filter(([room]) => room === 'relay-a'),
      [
        ['relay-a', 1],
        ['relay-a', 2],
      ],
    )
    assert.deepEqual(
      delivered.filter(([room]) => room === 'relay-b'),
      [['relay-b', 3]],
    )
    assert.equal((await request('counters')).forwards, 3)
    console.log(JSON.stringify({ mode, delivered }))
  })
}

async function exerciseRelay() {
  await withWorker({ weur: 2, wnam: 1 }, async (request) => {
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
  for (const [mode, scale, bucket, stall, count, duringPause] of [
    ['direct-lossy', 1, 'wnam', 800, 12],
    ['direct-reliable', 1, 'wnam', 1250, 12],
    ['relay-reliable', { weur: 2 }, 'weur', 1250, 70, 35],
    ['relay-stalled', { weur: 2 }, 'weur', 2750, 70, 69],
    ['room-reliable', { weur: 2 }, 'weur', 2750, 38],
    ['relay-cross-region', { weur: 2, wnam: 2 }, 'wnam', 2750, 70],
  ]) {
    await withWorker(scale, async (request) => {
      const room = mode === 'room-reliable'
      const lossy = mode === 'direct-lossy'
      const recovers = mode === 'relay-reliable' || mode === 'direct-reliable'
      const crossRegion = mode === 'relay-cross-region'
      const healthy = scale === 1 || room ? ['fast'] : ['fast', 'fast-second']
      if (room) await request('room')
      await request('receiver', { id: 'slow', mode, bucket: scale === 1 ? 'weur' : bucket, stall })
      for (const id of healthy) await request('receiver', { id, mode, bucket })
      const received = (id) => request('receiver-stats', { id, mode })
      const publishers = crossRegion ? ['publisher', 'publisher-second'] : ['publisher']
      const pending = Promise.all(publishers.map((id) => request('regression', { id, mode })))
      void pending.catch(() => {})
      let duringStall
      try {
        await waitFor(() => request('stalled', { id: 'slow' }), Boolean)
        duringStall = await waitFor(
          () => Promise.all(healthy.map(received)),
          (results) => results.every((frames) => frames.length >= (duringPause ?? count)),
          120,
        )
        if (room || lossy) checkSequence((await pending).flat(), count)
        if (!crossRegion) assert(await request('stalled', { id: 'slow' }), mode + ': slow member finished early')
        if (mode === 'direct-reliable') {
          assert.equal(await request('direct-receipt-settled'), false)
        }
      } finally {
        if (mode === 'direct-reliable') await request('release-delivery')
      }
      const answers = (await pending).flat()
      const losses = answers.filter((answer) => typeof answer === 'object')
      if (recovers) checkSequence(answers, count)
      if (mode === 'direct-reliable') assert.equal(await request('direct-receipt-settled'), true)
      const expectedSlow = room ? 1 : count - losses.length
      const slowReceived = await waitFor(
        () => received('slow'),
        (seqs) => (lossy ? seqs.at(-1) === count : seqs.length >= expectedSlow),
        120,
      )
      for (const id of healthy) checkSequence(await received(id), count)
      let shedAfter
      if (lossy) {
        assert.deepEqual(slowReceived, [1, 12])
      } else if (recovers) {
        checkSequence(slowReceived, count)
      } else {
        assert.equal(slowReceived[0], 1)
        assert(slowReceived.length < count, mode + ': relay did not shed its slow member')
        if (!room) {
          assert.equal(losses.length, count - slowReceived.length)
          for (const { error, cause } of losses) {
            assert.match(error, /lost to 1\/3 Durable Objects/)
            assert.match(cause, /queue budget/)
          }
          shedAfter = Math.min(...losses.map(({ elapsed }) => elapsed))
          assert(shedAfter >= 2000 && shedAfter < stall, `${mode}: leaf shed after ${shedAfter} ms`)
        }
      }
      console.log(JSON.stringify({ mode, ready: duringStall.map((seqs) => seqs.length), slowReceived, shedAfter }))
    })
  }
}

async function exerciseStalledHops() {
  await withWorker({ weur: 2, wnam: 2 }, async (request) => {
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
    assert(shedAfter >= 4000 && shedAfter < 5500, `${mode}: shed after ${shedAfter} ms`)
    await checkDelivery(request, { id: 'wnam-member', mode }, 70)
    console.log(JSON.stringify({ mode, healthy: 70, callsAtFirstStall: relay, lost: losses.length, shedAfter }))
  })
  await withWorker(1, async (request) => {
    const mode = 'stalled-authority'
    const sibling = { mode: 'session-5', id: 'healthy-sibling' }
    await request('receiver', { ...sibling, bucket: 'weur' })
    const stalled = request('regression', { mode })
    void stalled.catch(() => {})
    try {
      await waitFor(
        () => request('held-calls'),
        ({ authority }) => authority === 74,
      )
      checkReceipts(await request('regression', { mode: sibling.mode }), 5)
      checkSequence(await request('receiver-stats', sibling), 5)
    } finally {
      await request('release-authority')
    }
    const answers = await stalled
    const { authority } = await request('held-calls')
    assert.equal(authority, 74)
    assert.equal(answers.length, 110)
    assert.equal(answers.filter((answer) => typeof answer === 'number').length, 74)
    const losses = answers.filter((answer) => typeof answer === 'object')
    for (const { error, elapsed } of losses) {
      assert.match(error, /telefunc:broadcast:authority:stalled-authority(?:-second)?.*queue budget/)
      assert(elapsed >= 6000 && elapsed < 7500, `${mode}: shed after ${elapsed} ms`)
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
    await withWorker(scale, async (request) => {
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
  await withWorker(1, async (request) => {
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
  await withWorker({ weur: 2, wnam: 2 }, async (request) => {
    const regions = ['weur', 'wnam']
    for (const bucket of regions) await request('receiver', { mode, id: bucket, bucket, pace: 20 })
    checkSequence(
      (await request('regression', { mode })).sort((a, b) => a - b),
      2,
    )
    for (const id of regions) checkSequence(await request('receiver-stats', { mode, id }), 2)
    console.log(JSON.stringify({ mode, regions, delivered: [2, 2] }))
  })

  await withWorker(1, async (request) => {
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
  await withWorker({ weur: 2 }, async (request) => {
    await pressure(request, 'relay-pressure', [12], [11, 11], 1)
    await sharedPressure(request, 'relay-shared-pressure', Array(32).fill(MiB / 2), Array(20).fill(MiB / 2), 450)
  })
  await withWorker(1, async (request) => {
    await request('room')
    await pressure(request, 'room-pressure-siblings', [12], [11, 11], 1)
    await pressure(request, 'room-pressure-heavy', [8.5, 8], [15.9], 1)
    await pressure(request, 'room-pressure-many', [9], [8, 8, 8, 8], 2)
    await pressure(request, 'room-cursor-pressure', [], [11, 11, 11], 1, 1)
    await pressure(request, 'room-pressure-cursors', [], [15, 15, 15], 1, 5)
    await mixedPressure(request, 2, 0.25, 15.7, 15.9)
    await mixedPressure(request, 4, 0.5, 7.6, 7.9)
    await sharedPressure(request, 'room-shared-pressure', [MiB, 15 * MiB], [HELD_BYTES, 9 * MiB], 350)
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
    frames.push([receiver.id, HELD_BYTES, false], [receiver.id, Math.floor(slowMiB * MiB), false])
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
  const add = async (name, sizes, { stall, pace, lossy, first = HELD_BYTES }) => {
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

const [flag] = process.argv.slice(2)
if (flag !== undefined) {
  if (flag === '--stalled-room-uplink') await exerciseStalledRoomUplink()
  else if (flag === '--lossy-flood') await exerciseLossyFlood()
  else if (flag === '--shared-room-relay') await exerciseSharedRoomRelay()
  else assert.fail('Unknown Links test argument: ' + flag)
  process.exit(0)
}
await measure()
await exerciseLinks()
await exerciseRoom()
await exerciseSharedRoomRelay()
await exerciseStalledRoomUplink()
await exerciseLossyFlood()
await exerciseRelay()
await exerciseFanout()
await exerciseStalledHops()
await exerciseBursts()
await exercisePayloads()
await exercisePressureIsolation()
await exerciseHardPressure()
