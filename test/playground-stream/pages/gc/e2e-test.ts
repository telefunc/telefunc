export { testGc }

import { page, test, expect, autoRetry, getServerUrl } from '@brillout/test-e2e'
import { navigate, getResult } from '../../e2e-utils'
import { callServer, forceServerGc, resetServerState, serverState } from '../../control'
import { newCDPSession } from '../../../utils'
import type { LaneView } from '../../lane'
import { sleep } from '../../sleep'
import type { GcResult, GcTicks } from './Gc'

type Case = {
  /** The page's button, `#gc-<name>`, and the server's records, `gc_<name>_<event>`. */
  name: string
  title: string
  /** What the server records once it let go too. */
  server: string[]
  /** What the page records. */
  page?: string[]
  /** How many values the page lets go of. */
  targets?: number
}

const cases: Case[] = [
  { name: 'stream-arg', title: 'a ReadableStream argument the server read to its end', server: ['contextOnClose'] },
  { name: 'file-arg', title: 'a File argument the server read', server: ['contextOnClose'] },
  { name: 'blob-arg', title: 'a Blob argument the server read', server: ['contextOnClose'] },
  { name: 'function-arg', title: 'a function argument the server called', server: ['contextOnClose'] },
  { name: 'subject-arg', title: 'a Subject argument the server took a value from', server: ['contextOnClose'] },
  { name: 'observable-arg', title: 'an Observable argument the server took a value from', server: ['contextOnClose'] },
  {
    name: 'ignored-stream-arg',
    title: 'a ReadableStream argument the server never read, which the page sees cancelled',
    server: ['contextOnClose'],
    page: ['cancel'],
  },
  { name: 'ignored-file-arg', title: 'a File argument the server never read', server: ['contextOnClose'] },
  { name: 'ignored-blob-arg', title: 'a Blob argument the server never read', server: ['contextOnClose'] },
  { name: 'generator', title: 'a returned AsyncGenerator read once', server: ['finally', 'contextOnClose'] },
  { name: 'stream', title: 'a returned ReadableStream read once', server: ['cancel', 'contextOnClose'] },
  { name: 'channel', title: 'a returned Channel', server: ['onClose', 'contextOnClose'] },
  { name: 'broadcast', title: 'a returned BroadcastChannel', server: ['onClose', 'contextOnClose'] },
  { name: 'function', title: 'a returned function called once', server: ['contextOnClose'] },
  { name: 'file-download', title: 'a returned FileDownload never saved', server: ['cancel', 'contextOnClose'] },
  { name: 'blob-download', title: 'a returned BlobDownload never saved', server: ['cancel', 'contextOnClose'] },
  { name: 'pending-promise', title: 'a returned Promise still pending', server: ['contextOnClose'], targets: 2 },
  { name: 'promise', title: 'a returned Promise the page awaited', server: ['contextOnClose'], targets: 2 },
  { name: 'file', title: 'a returned File', server: ['contextOnClose'] },
  { name: 'blob', title: 'a returned Blob', server: ['contextOnClose'] },
  { name: 'subject', title: 'a returned Subject', server: ['contextOnClose'] },
  { name: 'observable', title: 'a returned Observable', server: ['contextOnClose'] },
  {
    name: 'signal-stream-arg',
    title: 'a ReadableStream argument the server read to its end, of a call whose AbortSignal the page keeps',
    server: ['contextOnClose'],
  },
  {
    name: 'signal-stream-arg-blob',
    title: 'a ReadableStream argument the server answered with a Blob, of a call whose AbortSignal the page keeps',
    server: ['contextOnClose'],
    targets: 2,
  },
]

/** The cases whose value is in the response's body on an inline lane: the server hears the page let go only as that
 *  body's cancel. */
const inBody = ['generator', 'stream', 'file-download', 'blob-download', 'pending-promise']

function testGc(lane: LaneView) {
  for (const gcCase of cases) {
    test(`gc: ${gcCase.title}, which the page lets go of without close(), is collected and cleaned up on both ends`, () =>
      collectAndCheck(lane, gcCase))
  }
  test('gc: a channel and Observables that are only listened to stay open until the page stops listening', async () => {
    await navigate(`${getServerUrl()}/gc`)
    await resetServerState()
    await page.click('#gc-listen')
    await expectTicksAfter({ channel: 0, observable: 0 })
    const cdp = await newCDPSession()
    await cdp.send('HeapProfiler.collectGarbage')
    await forceServerGc(lane)
    // A value the pass collected closes right after it, or on Cloudflare at the next look, one each 5 s: it would have
    // closed by now.
    let untilClosed = 1000
    if (lane.runtime === 'cloudflare') untilClosed = 6000
    await sleep(untilClosed)
    await expectTicksAfter(await getResult<GcTicks>('#gc-ticks'))
    await page.click('#gc-stop-listening')
    await autoRetry(
      async () => {
        await cdp.send('HeapProfiler.collectGarbage')
        await forceServerGc(lane)
        expect((await serverState()).gc_listened_contextOnClose).toBe('fired')
      },
      { timeout: 10_000 },
    )
    await cdp.detach()
  })
  if (lane.runtime !== 'cloudflare') return
  // A Durable Object's GcRegistry cleans up on its own timer: one of another object can't do this object's I/O.
  const functionArg = cases.find(({ name }) => name === 'function-arg')!
  test(`gc: ${functionArg.title} is cleaned up on both ends while another Durable Object's GcRegistry waits on a live value`, async () => {
    await callServer('/api/other-object/gc/hold')
    try {
      await collectAndCheck(lane, functionArg)
    } finally {
      await callServer('/api/other-object/gc/release')
    }
  })
}

async function expectTicksAfter(before: GcTicks) {
  await autoRetry(async () => {
    const ticks = await getResult<GcTicks>('#gc-ticks')
    expect(ticks.channel).above(before.channel)
    expect(ticks.observable).above(before.observable)
  })
}

async function collectAndCheck(lane: LaneView, { name, server, page: pageEvents = [], targets = 1 }: Case) {
  const serverEvents = inBody.includes(name) && !lane.seesStreamCancel ? [] : server
  await navigate(`${getServerUrl()}/gc`)
  await resetServerState()
  const before = await forceServerGc(lane)
  await page.click(`#gc-${name}`)
  await autoRetry(async () => {
    expect((await getResult<GcResult | null>('#gc-result'))?.ready).toBe(true)
  })
  const cdp = await newCDPSession()
  await autoRetry(
    async () => {
      // Collecting on one end can be what lets the other end's value go.
      const after = await forceServerGc(lane)
      await cdp.send('HeapProfiler.collectGarbage')
      await page.click('#gc-check')
      const result = await getResult<GcResult>('#gc-result')
      expect(result.collected).deep.equal(Array(targets).fill(true))
      expect(result.tracked).toBe(result.baseline)
      expect(result.pageEvents).deep.equal(pageEvents)
      const state = await serverState()
      expect(serverEvents.filter((event) => state[`gc_${name}_${event}`] !== 'fired')).deep.equal([])
      // Under Docker, the page's sticky cookie takes both samples to its own server of three.
      expect(after.serverId).toBe(before.serverId)
      expect(after.tracked).at.most(before.tracked)
    },
    { timeout: 10_000 },
  )
  await cdp.detach()
}
