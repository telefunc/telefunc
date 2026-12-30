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
  const inBodyCases = cases.filter(({ name }) => inBody.includes(name))
  const otherCases = cases.filter(({ name }) => !inBody.includes(name))
  test('gc: every kind of value a page passes or gets is collected and cleaned up on both ends once the page lets go of it, without close()', () =>
    collectAndCheck(lane, otherCases))
  // On a page of their own: each holds its response open, and a browser opens six connections at most over HTTP/1.1.
  test('gc: every kind of value that is still being sent is collected and cleaned up on both ends once the page lets go of it, without close()', () =>
    collectAndCheck(lane, inBodyCases))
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
  test("gc: a function argument the server called is cleaned up on both ends while another Durable Object's GcRegistry waits on a live value", async () => {
    await callServer('/api/other-object/gc/hold')
    try {
      await collectAndCheck(
        lane,
        cases.filter(({ name }) => name === 'function-arg'),
      )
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

/** Runs the cases on one page, then collects what they let go of, all at once: Cloudflare looks only each 5 s. */
async function collectAndCheck(lane: LaneView, gcCases: Case[]) {
  await navigate(`${getServerUrl()}/gc`)
  await resetServerState()
  const before = await forceServerGc(lane)
  for (const { name } of gcCases) {
    await page.click(`#gc-${name}`)
    await autoRetry(async () => {
      expect(Object.keys((await getResult<GcResult | null>('#gc-result'))?.cases ?? {})).toContain(name)
    })
  }
  const cdp = await newCDPSession()
  await autoRetry(
    async () => {
      // Collecting on one end can be what lets the other end's value go.
      const after = await forceServerGc(lane)
      await cdp.send('HeapProfiler.collectGarbage')
      await page.click('#gc-check')
      const result = await getResult<GcResult>('#gc-result')
      const state = await serverState()
      for (const { name, title, server, page: pageEvents = [], targets = 1 } of gcCases) {
        const onPage = result.cases[name]
        expect({ title, ...onPage }).deep.equal({ title, collected: Array(targets).fill(true), pageEvents })
        if (inBody.includes(name) && !lane.seesStreamCancel) continue
        const missing = server.filter((event) => state[`gc_${name}_${event}`] !== 'fired')
        expect({ title, missing }).deep.equal({ title, missing: [] })
      }
      expect(result.tracked).toBe(result.baseline)
      // Under Docker, the page's sticky cookie takes both samples to its own server of three.
      expect(after.serverId).toBe(before.serverId)
      expect(after.tracked).at.most(before.tracked)
    },
    { timeout: 30_000 },
  )
  await cdp.detach()
}
