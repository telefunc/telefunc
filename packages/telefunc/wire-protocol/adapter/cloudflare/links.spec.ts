import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { binaryPayload } from '../../channel/broadcastPayload.js'
import { LinkEnd } from './LinkEnd.js'
import { Links, type Frame, type Invoke, type CallOptions, type LinkStub } from './Links.js'
import { CallNotSent, CallTimedOut } from './transientRetry.js'
import { ENTRY_BYTES, HARD_QUEUE_BYTES, LARGE_BYTES, WINDOW_BYTES } from './linkPressure.js'
import type { TelefuncExtensionStub } from './extensions.js'

vi.mock('cloudflare:workers', () => ({ RpcTarget: class {} }))

/** A link to a peer that receives each frame as `receive` does. */
function linkEnd(receive: (frame: Frame) => unknown, dispose = () => {}): LinkStub {
  return Object.assign(new LinkEnd(receive), { [Symbol.dispose]: dispose })
}

type Stub = { send: (what: string) => Promise<void> }

function line() {
  let open: () => Stub
  const links = new Links(() => {
    const stub = open()
    return {
      telefuncLink() {
        throw new Error('A one-shot call opened a link')
      },
      async telefuncDurableObjectCall(what) {
        await stub.send(what)
      },
    }
  })
  return {
    call(
      target: string,
      make: () => Stub,
      invoke: Invoke<Stub, void> | Promise<Invoke<Stub, void>>,
      options?: CallOptions,
    ) {
      open = make
      const dispatch = (fn: Invoke<Stub, void>) => (peer: TelefuncExtensionStub) =>
        fn({ send: async (what) => void (await peer.telefuncDurableObjectCall(what, '', [])) })
      return links.call({ name: target }, typeof invoke === 'function' ? dispatch(invoke) : whenReady(invoke), options)

      async function whenReady(deferred: Promise<Invoke<Stub, void>>) {
        return dispatch(await deferred)
      }
    },
  }
}

function recordingStub(name: string, record: string[]): Stub {
  return { send: async (what) => void record.push(`${name}:${what}`) }
}

describe("a Durable Object's calls to another, through Links", () => {
  it("that can't open a stub rejects the call instead of throwing, and the next call opens one again", async () => {
    const stubs = line()
    const record: string[] = []
    const refusal = new Error('the stub could not be opened')
    let opens = 0
    const open = () => {
      opens++
      if (opens === 1) throw refusal
      return recordingStub(`stub ${opens}`, record)
    }
    const calls: Promise<void>[] = []
    expect(() => calls.push(stubs.call('target', open, (stub) => stub.send('first')))).not.toThrow()
    await expect(calls[0]).rejects.toBe(refusal)
    await stubs.call('target', open, (stub) => stub.send('second'))
    expect(record).toEqual(['stub 2:second'])
  })

  it('made in one turn reach the stub in that turn, in the order they were made', () => {
    const stubs = line()
    const record: string[] = []
    const open = () => recordingStub('stub', record)
    void stubs.call('target', open, (stub) => stub.send('first'))
    void stubs.call('target', open, (stub) => stub.send('second'))
    expect(record).toEqual(['stub:first', 'stub:second'])
  })

  // A lease write is called before its grant is answered, and the calls made after it must not overtake it.
  it('made after one whose invoke is still to come reach the stub after it, whether it is sent or not', async () => {
    const stubs = line()
    const record: string[] = []
    // Its first call is never answered, so the line stays open throughout.
    const open = () => ({
      send: (what: string) => (record.push(what), what === 'first' ? new Promise<void>(() => {}) : Promise.resolve()),
    })
    const turns = () => new Promise((resolve) => setTimeout(resolve, 0))
    const write = Promise.withResolvers<(stub: Stub) => Promise<void>>()
    const refused = Promise.withResolvers<(stub: Stub) => Promise<void>>()
    void stubs.call('target', open, (stub) => stub.send('first'))
    const written = stubs.call('target', open, write.promise)
    void stubs.call('target', open, (stub) => stub.send('after the write'))
    const notSent = stubs.call('target', open, refused.promise).catch((error: Error) => error.message)
    void stubs.call('target', open, (stub) => stub.send('after the refused one'))
    refused.reject(new Error('no grant'))
    await turns()
    expect(record).toEqual(['first'])
    write.resolve((stub) => stub.send('the write'))
    await written
    expect(await notSent).toBe('no grant')
    await turns()
    expect(record).toEqual(['first', 'the write', 'after the write', 'after the refused one'])
    void stubs.call('target', open, (stub) => stub.send('last'))
    expect(record.at(-1)).toBe('last')
  })
})

describe("a Durable Object's call with a deadline, through Links", () => {
  afterEach(() => void vi.useRealTimers())

  /** A target whose stubs answer each call as `answers` says, by what it sends, and record what reached them. */
  function target(answers: Record<string, Promise<void>>) {
    const record: string[] = []
    let opened = 0
    const open = (): Stub => {
      const name = `stub ${++opened}`
      return { send: (what) => (record.push(`${name}:${what}`), answers[what] ?? Promise.resolve()) }
    }
    return { record, open }
  }
  async function outcome(call: Promise<unknown>) {
    try {
      await call
      return 'answered'
    } catch (error) {
      return error instanceof Error ? error.constructor.name : 'thrown'
    }
  }
  const overloaded = () => Object.assign(new Error('overloaded'), { overloaded: true })

  it("that waits behind a call of a failed stub the target never answers rejects at its deadline as not sent, and isn't sent after", async () => {
    vi.useFakeTimers()
    const stubs = line()
    const { record, open } = target({ hung: new Promise(() => {}), failed: Promise.reject(new Error('reset')) })
    void stubs.call('target', open, (stub) => stub.send('hung'))
    void stubs.call('target', open, (stub) => stub.send('failed')).catch(() => {})
    await vi.advanceTimersByTimeAsync(0)
    const later = outcome(stubs.call('target', open, (stub) => stub.send('later'), { deadline: Date.now() + 10_000 }))
    await vi.advanceTimersByTimeAsync(10_000)
    expect(await later).toBe(CallNotSent.name)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(record).toEqual(['stub 1:hung', 'stub 1:failed'])
  })

  it('that its target answers after its deadline keeps its place until then: a call made after it on a fresh stub goes once it is answered', async () => {
    vi.useFakeTimers()
    const stubs = line()
    const slow = Promise.withResolvers<void>()
    const { record, open } = target({ slow: slow.promise, failed: Promise.reject(new Error('reset')) })
    const timedOut = outcome(stubs.call('target', open, (stub) => stub.send('slow'), { deadline: Date.now() + 10_000 }))
    void stubs.call('target', open, (stub) => stub.send('failed')).catch(() => {})
    await vi.advanceTimersByTimeAsync(10_000)
    expect(await timedOut).toBe(CallTimedOut.name)
    void stubs.call('target', open, (stub) => stub.send('next'))
    await vi.advanceTimersByTimeAsync(5_000)
    expect(record).toEqual(['stub 1:slow', 'stub 1:failed'])
    slow.resolve()
    await vi.advanceTimersByTimeAsync(0)
    expect(record).toEqual(['stub 1:slow', 'stub 1:failed', 'stub 2:next'])
  })

  it('that its target answers overloaded after its deadline pauses the target for the calls that obey its pause', async () => {
    vi.useFakeTimers()
    const stubs = line()
    const slow = Promise.withResolvers<void>()
    const { record, open } = target({ slow: slow.promise })
    const timedOut = outcome(stubs.call('target', open, (stub) => stub.send('slow'), { deadline: Date.now() + 10_000 }))
    await vi.advanceTimersByTimeAsync(11_000)
    slow.reject(overloaded())
    await vi.advanceTimersByTimeAsync(0)
    const paused = outcome(stubs.call('target', open, (stub) => stub.send('paused'), { paused: true }))
    expect({ timedOut: await timedOut, paused: await paused, record }).toEqual({
      timedOut: CallTimedOut.name,
      paused: CallNotSent.name,
      record: ['stub 1:slow'],
    })
  })

  it('on a fresh stub whose calls all reached their deadlines unsent leaves the failed stub ahead of the calls after them', async () => {
    vi.useFakeTimers()
    const stubs = line()
    const hung = Promise.withResolvers<void>()
    const { record, open } = target({ hung: hung.promise, failed: Promise.reject(new Error('reset')) })
    void stubs.call('target', open, (stub) => stub.send('hung'))
    void stubs.call('target', open, (stub) => stub.send('failed')).catch(() => {})
    await vi.advanceTimersByTimeAsync(0)
    const unsent = outcome(stubs.call('target', open, (stub) => stub.send('unsent'), { deadline: Date.now() + 5_000 }))
    await vi.advanceTimersByTimeAsync(6_000)
    void stubs.call('target', open, (stub) => stub.send('after'))
    await vi.advanceTimersByTimeAsync(0)
    expect({ unsent: await unsent, record }).toEqual({
      unsent: CallNotSent.name,
      record: ['stub 1:hung', 'stub 1:failed'],
    })
    hung.resolve()
    await vi.advanceTimersByTimeAsync(0)
    expect(record).toEqual(['stub 1:hung', 'stub 1:failed', 'stub 2:after'])
  })

  it('answered in its time leaves no timer', async () => {
    vi.useFakeTimers()
    const stubs = line()
    const { open } = target({})
    await stubs.call('target', open, (stub) => stub.send('answered'), { deadline: Date.now() + 10_000 })
    expect(vi.getTimerCount()).toBe(0)
  })
})

const MiB = 1024 * 1024
const tiny = Uint8Array.of(1)
/** How the stubs here answer a lossy frame that went, one a newer frame replaced, and one dropped. */
const outcome = {
  sent: { kind: 'sent', answer: 0 },
  replaced: { kind: 'replaced', answer: 0 },
  dropped: { kind: 'dropped' },
} as const

function deliveryLinks() {
  let first = Promise.withResolvers<number>()
  const received: [string, number][] = []
  const opened: string[] = []
  const disposed: string[] = []
  const links = new Links(({ name }) => ({
    telefuncLink() {
      opened.push(name)
      return linkEnd(
        (frame) => {
          if (frame.kind !== 'deliver') throw new Error('Expected a delivery')
          const { seq } = frame.delivery.info
          if (seq > 0) received.push([name, seq])
          return seq <= 1 ? first.promise : 0
        },
        () => void disposed.push(name),
      )
    },
    async telefuncDurableObjectCall() {},
  }))
  onTestFinished(() => links.close())
  function sendDelivery(name: string, delivery: Extract<Frame, { kind: 'deliver' }>['delivery'], slot?: string) {
    const frame = { kind: 'deliver', delivery } as const
    return slot === undefined ? links.send({ name }, frame) : links.send({ name }, frame, { slot })
  }
  return {
    sendDelivery,
    opened,
    disposed,
    send(name: string, seq: number, payload: string | Uint8Array, slot?: string) {
      return sendDelivery(name, { routes: [], payload, info: { seq, timestamp: 0 } }, slot)
    },
    received,
    call: (name: string, invoke: Promise<Invoke<TelefuncExtensionStub, unknown>>, options: CallOptions) =>
      links.call({ name }, invoke, options),
    /** Fills the window of `name`'s link for frames up to `LARGE_BYTES` with frames of seq 0, which the peer answers
     *  with seq 1 and leaves out of `received`. */
    holdWindow(name: string) {
      return Array.from({ length: WINDOW_BYTES / LARGE_BYTES }, () =>
        sendDelivery(name, {
          routes: [],
          payload: new Uint8Array(LARGE_BYTES - ENTRY_BYTES),
          info: { seq: 0, timestamp: 0 },
        }),
      )
    },
    hold() {
      first = Promise.withResolvers<number>()
    },
    release: () => first.resolve(0),
    close: () => links.close(),
  }
}

function useFakeTimers() {
  vi.useFakeTimers()
  onTestFinished(() => void vi.useRealTimers())
}

function settledFrame(kind: 'forward' | 'publish', payload: Uint8Array, seq = 1) {
  const route = { key: 'video', kind: 'binary' } as const
  if (kind === 'publish') return { kind, request: { ...route, payload } }
  const request = { payload, info: { seq, timestamp: 0 }, routes: [route], members: ['viewer'], settled: true as const }
  return { kind, request }
}

describe('the outgoing Cloudflare link for settled fan-out', () => {
  beforeEach(useFakeTimers)

  function openLinks(take: (frame: Frame) => Promise<unknown>) {
    const links = new Links(() => ({
      telefuncLink: () => linkEnd(take),
      async telefuncDurableObjectCall() {},
    }))
    onTestFinished(() => links.close())
    return links
  }

  it.each([
    ['forward', 35, 4000],
    ['publish', 37, 6000],
  ] as const)('sheds a stalled %s after its grace', async (kind, count, grace) => {
    const held = Promise.withResolvers<null>()
    const take = vi.fn(() => held.promise)
    const links = openLinks(take)
    const payload = new Uint8Array(MiB / 2)
    const target = { name: 'stalled' }
    const send = () => links.send(target, settledFrame(kind, payload), { settled: kind })
    const sent = Array.from({ length: count }, send)
    const next = send()
    await vi.advanceTimersByTimeAsync(2 * grace)
    expect(take).toHaveBeenCalledTimes(count)
    expect(vi.getTimerCount()).toBe(1)
    const queued = [next, send()]
    const rejected = Promise.allSettled(queued)
    await vi.advanceTimersByTimeAsync(grace - 1)
    expect(vi.getTimerCount()).toBe(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(await rejected).toEqual(
      queued.map(() => ({
        status: 'rejected',
        reason: expect.objectContaining({ message: expect.stringContaining('queue budget') }),
      })),
    )
    expect(take).toHaveBeenCalledTimes(count)
    expect(vi.getTimerCount()).toBe(0)
    held.resolve(null)
    await Promise.all(sent)
  })

  it.each([
    ['forward', 1, 68, 4000, 33],
    ['publish', 1, 70, 6000, 33],
    ['publish', 2, 55, 6000, 36],
    ['publish', 1, 101, 0, 1],
  ] as const)(
    'sheds %s under pressure (%i peers, %i frames each) at %i ms',
    async (kind, peers, count, grace, lost) => {
      const held = Promise.withResolvers<null>()
      const links = openLinks(() => held.promise)
      const rejected = vi.fn()
      const answers = []
      for (let peer = 0; peer < peers; peer++) {
        for (let i = 0; i < count; i++) {
          const target = { name: String(peer) }
          const payload = new Uint8Array(MiB / 2)
          const answer = links.send(target, settledFrame(kind, payload, i + 1), { settled: kind })
          answers.push(answer.catch(rejected))
        }
      }
      if (grace > 0) {
        await vi.advanceTimersByTimeAsync(grace - 1)
        expect(rejected).not.toHaveBeenCalled()
        await vi.advanceTimersByTimeAsync(1)
      } else {
        await vi.advanceTimersByTimeAsync(0)
      }
      expect(rejected).toHaveBeenCalledTimes(lost)
      held.resolve(null)
      await Promise.all(answers)
    },
  )

  it.each([60, 80])('keeps an above-budget leaf burst draining across a %i ms delay', async (delay) => {
    const first = Promise.withResolvers<number>()
    const second = Promise.withResolvers<number>()
    const take = vi.fn().mockReturnValue(0).mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise)
    const links = openLinks(take)
    const sent = Promise.allSettled(
      Array.from({ length: 36 }, (_, i) =>
        links.send(
          { name: 'leaf' },
          {
            kind: 'deliver',
            delivery: { payload: new Uint8Array(MiB / 2), routes: [], info: { seq: i + 1, timestamp: 0 } },
          },
        ),
      ),
    )
    await vi.advanceTimersByTimeAsync(delay)
    first.resolve(0)
    await vi.advanceTimersByTimeAsync(1)
    expect(take).toHaveBeenCalledTimes(2)
    expect(vi.getTimerCount()).toBe(2)
    second.resolve(0)
    expect((await sent).map(({ status }) => status)).toEqual(Array(36).fill('fulfilled'))
    expect(vi.getTimerCount()).toBe(1)
  })

  it('uses one timer for leaf pressure and a later settled deadline', async () => {
    const held = Promise.withResolvers<null>()
    const links = openLinks(() => held.promise)
    const route = { key: 'video', kind: 'binary' } as const
    const delivery = { routes: [route], info: { seq: 1, timestamp: 0 } }
    const leaf = Promise.allSettled(
      Array.from({ length: 34 }, () =>
        links.send({ name: 'leaf' }, { kind: 'deliver', delivery: { ...delivery, payload: new Uint8Array(MiB / 2) } }),
      ),
    )
    const relay = Promise.allSettled(
      Array.from({ length: 37 }, () =>
        links.send(
          { name: 'relay' },
          {
            kind: 'forward',
            request: { ...delivery, payload: new Uint8Array(MiB / 2), members: ['viewer'], settled: true },
          },
          { settled: 'forward' },
        ),
      ),
    )
    expect(vi.getTimerCount()).toBe(3)
    await vi.advanceTimersByTimeAsync(2000)
    expect(vi.getTimerCount()).toBe(2)
    await vi.advanceTimersByTimeAsync(2000)
    expect(vi.getTimerCount()).toBe(0)
    held.resolve(null)
    expect((await leaf).filter(({ status }) => status === 'rejected')).toHaveLength(33)
    expect((await relay).filter(({ status }) => status === 'rejected')).toHaveLength(2)
  })

  it('sends a settled publish once pressure drops the large lossy frame it waits behind', async () => {
    const held = Promise.withResolvers<null>()
    const take = vi.fn().mockResolvedValue(null).mockReturnValueOnce(held.promise)
    const links = openLinks(take)
    const target = { name: 'authority' }
    const first = links.send(target, settledFrame('publish', new Uint8Array(MiB)))
    const lossy = links.send(target, settledFrame('publish', new Uint8Array(16 * MiB)), { slot: 'video' })
    const settled = links.send(target, settledFrame('publish', new Uint8Array(1024)), { settled: 'publish' })
    await vi.advanceTimersByTimeAsync(1999)
    expect(take).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(await lossy).toEqual(outcome.dropped)
    expect(take).toHaveBeenCalledTimes(2)
    await expect(settled).resolves.toBe(null)
    held.resolve(null)
    await first
  })

  it('clears every link timer when closed after a lossy intake receipt', async () => {
    const first = Promise.withResolvers<null>()
    const second = Promise.withResolvers<null>()
    const take = vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise)
    const links = openLinks(take)
    const send = (bytes: number) =>
      links.send(
        { name: 'authority' },
        {
          kind: 'publish',
          request: { key: 'video', kind: 'binary', payload: binaryPayload(new Uint8Array(bytes), true) },
        },
      )
    const intake = send(MiB)
    const next = Promise.allSettled([send(1024)])
    first.resolve(null)
    await intake
    links.close()
    expect(vi.getTimerCount()).toBe(0)
    second.resolve(null)
    await next
  })
})

describe('the outgoing Cloudflare link queue', () => {
  beforeEach(useFakeTimers)

  it.each(['binary', 'text'])('waits behind a large frame in flight with a valid large %s frame', async (kind) => {
    const wire = deliveryLinks()
    const first = wire.send('peer', 1, new Uint8Array(MiB))
    const payload = kind === 'binary' ? new Uint8Array(17 * MiB) : 'x'.repeat(8.5 * MiB)
    const large = wire.send('peer', 2, payload)
    const queued = kind === 'text' ? [large, wire.send('peer', 3, tiny)] : [large]
    await Promise.resolve()
    expect(wire.received).toEqual([['peer', 1]])
    wire.release()
    await expect(Promise.all([first, ...queued])).resolves.toEqual(kind === 'text' ? [0, 0, 0] : [0, 0])
  })

  it.each([
    [17, 1],
    [8, 2],
  ])('keeps reliable and lossy siblings with %i MiB waiting on each of %i other links', async (size, count) => {
    const wire = deliveryLinks()
    const waiting = Array.from({ length: count }, (_, i) => [
      wire.send('slow-large-' + i, 1, new Uint8Array(16)),
      wire.send('slow-large-' + i, 2, new Uint8Array(size * MiB)),
    ]).flat()
    const frames = [
      ...waiting,
      wire.send('fast-sib', 1, new Uint8Array(MiB)),
      wire.send('fast-sib', 2, new Uint8Array(1024)),
      wire.send('fast-sib', 3, new Uint8Array(1024)),
      wire.send('fast-lossy', 1, new Uint8Array(MiB)),
      wire.send('fast-lossy', 2, new Uint8Array(1024), 'cursor'),
    ]
    wire.release()
    await expect(Promise.all(frames)).resolves.toEqual([...frames.slice(0, -1).map(() => 0), outcome.sent])
    expect(wire.received.filter(([name]) => name === 'fast-sib')).toEqual([
      ['fast-sib', 1],
      ['fast-sib', 2],
      ['fast-sib', 3],
    ])
    expect(wire.received).toContainEqual(['fast-lossy', 2])
  })

  it.each([undefined, 'video'])(
    'charges fan-out payloads once and keeps every waiting frame (slot = %s)',
    async (slot) => {
      const wire = deliveryLinks()
      const names = Array.from({ length: 10 }, (_, i) => 'viewer-' + i)
      const received = Promise.allSettled([
        ...names.map((name) => wire.send(name, 1, new Uint8Array(MiB))),
        ...Array.from({ length: 5 }, (_, i) => {
          const payload = new Uint8Array(MiB)
          return names.map((name) => wire.send(name, i + 2, payload, slot))
        }).flat(),
      ])
      await Promise.resolve()
      expect(wire.received).toEqual(names.map((name) => [name, 1]))
      expect(wire.disposed).toEqual([])
      wire.release()
      const lossy = slot === undefined ? 0 : outcome.sent
      expect(await received).toEqual(
        [...Array(10).fill(0), ...Array(50).fill(lossy)].map((value) => ({ status: 'fulfilled', value })),
      )
      expect(wire.received).toHaveLength(60)
    },
  )

  it.each(['binary', 'text'])('charges a shared %s payload to both budgets when a line changes class', async (kind) => {
    const wire = deliveryLinks()
    const payload = kind === 'binary' ? new Uint8Array(17 * MiB) : 'x'.repeat(17 * MiB)
    const delivery = { routes: [], payload, info: { seq: 2, timestamp: 0 } }
    const names = ['large', 'mixed', 'ordinary']
    const first = names.map((name) => wire.send(name, 1, new Uint8Array(MiB)))
    const large = wire.sendDelivery('large', delivery)
    const mixed = Promise.allSettled([wire.sendDelivery('mixed', delivery), wire.send('mixed', 3, tiny)])
    expect(wire.disposed).toEqual([])
    // The mixed line's frame now counts toward the 32 MiB hard budget, more than its share beside this one.
    const ordinary = wire.send('ordinary', 2, new Uint8Array(15 * MiB))
    expect(wire.disposed).toEqual(['mixed'])
    const nextLarge = Promise.allSettled([
      wire.send('ordinary-large', 1, new Uint8Array(MiB)),
      wire.sendDelivery('ordinary-large', delivery),
    ])
    wire.release()
    await expect(Promise.all([...first, large, ordinary])).resolves.toEqual(Array(5).fill(0))
    expect((await mixed).map(({ status }) => status)).toEqual(['rejected', 'rejected'])
    expect(await nextLarge).toEqual(Array(2).fill({ status: 'fulfilled', value: 0 }))
  })

  it.each([
    [5, 15, 3, 1],
    [30, 1, 0, 15],
    [100, 1, 69, 16],
  ])(
    'bounds %i stalled siblings with %i MiB of ordinary frames each: refuses %i, then sheds %i',
    async (count, size, refused, shed) => {
      const wire = deliveryLinks()
      const rejected: unknown[] = []
      const outcomes = Promise.all(
        Array.from({ length: count }, (_, i) => [
          wire.send('slow-' + i, 1, new Uint8Array(MiB)),
          wire.send('slow-' + i, 2, new Uint8Array(size * MiB)).catch((error) => void rejected.push(error)),
        ]).flat(),
      )
      const fast = wire.send('healthy', 2, tiny)
      await Promise.resolve()
      expect(rejected).toHaveLength(refused)
      await vi.advanceTimersByTimeAsync(1999)
      expect(wire.disposed).toEqual(['healthy'])
      await vi.advanceTimersByTimeAsync(1)
      expect(wire.disposed).toHaveLength(shed + 1)
      expect(vi.getTimerCount()).toBe(count - shed)
      wire.release()
      await expect(fast).resolves.toBe(0)
      await outcomes
      expect(rejected).toHaveLength(refused + shed)
      await vi.advanceTimersByTimeAsync(1000)
      expect(vi.getTimerCount()).toBe(0)
    },
  )

  it.each([false, true])('clears shared pressure after drain or close (close = %s)', async (close) => {
    const wire = deliveryLinks()
    const first = wire.send('first', 1, new Uint8Array(MiB))
    const second = wire.send('second', 1, new Uint8Array(MiB))
    const waiting = Promise.allSettled([
      wire.send('first', 2, new Uint8Array(8 * MiB)),
      wire.send('second', 2, new Uint8Array(8 * MiB)),
    ])
    expect(vi.getTimerCount()).toBe(3)
    if (close) wire.close()
    wire.release()
    await Promise.all([first, second])
    expect((await waiting).map(({ status }) => status)).toEqual(Array(2).fill(close ? 'rejected' : 'fulfilled'))
    expect(vi.getTimerCount()).toBe(close ? 0 : 2)
    await vi.advanceTimersByTimeAsync(1000)
    expect(vi.getTimerCount()).toBe(0)

    wire.hold()
    const next = Promise.allSettled([
      wire.send('fresh', 1, new Uint8Array(MiB)),
      wire.send('fresh', 2, new Uint8Array(16 * MiB - 513)),
      wire.send('fresh', 3, Uint8Array.of(1)),
    ])
    await vi.advanceTimersByTimeAsync(2000)
    wire.release()
    expect(await next).toEqual(Array(3).fill({ status: 'fulfilled', value: 0 }))
  })

  it('coalesces waiting lossy frames before shedding a link above 32 MiB', async () => {
    const wire = deliveryLinks()
    const payload = new Uint8Array(MiB)
    const held = [wire.send('viewer', 1, payload), wire.send('sibling', 1, payload), ...wire.holdWindow('sibling')]
    const superseded = Promise.allSettled(
      Array.from({ length: 14 }, (_, i) => wire.send('viewer', i + 2, new Uint8Array(MiB), 'video')),
    )
    const latest = wire.send('viewer', 16, new Uint8Array(MiB), 'video')
    const sibling = wire.send('sibling', 2, tiny)
    expect(vi.getTimerCount()).toBe(2)
    // The sibling's second waiting frame brings the ordinary queue to 33 MiB.
    const remaining = Promise.allSettled([latest, sibling, wire.send('sibling', 3, new Uint8Array(18 * MiB))])
    expect(wire.disposed).toEqual([])
    wire.release()
    await Promise.all(held)
    expect(await superseded).toEqual(Array(14).fill({ status: 'fulfilled', value: outcome.replaced }))
    expect(await remaining).toEqual([outcome.sent, 0, 0].map((value) => ({ status: 'fulfilled', value })))
    expect(vi.getTimerCount()).toBe(2)
    expect(wire.disposed).toEqual([])
    expect(wire.received.filter(([name]) => name === 'viewer')).toEqual([
      ['viewer', 1],
      ['viewer', 16],
    ])
  })

  it('drops at once the calls a stalled lossy frame would replace past the queue budget', async () => {
    const wire = deliveryLinks()
    // A frame is 4,352 bytes with its entry: the queue coalesces each time 3,856 of them pass 16 MiB, and the calls of
    // 7,710 fit 32 MiB.
    const { replaced, dropped, sent } = outcome
    const expected = [...Array(7710).fill(replaced), ...Array(3855).fill(dropped), sent]
    for (let round = 0; round < 2; round++) {
      wire.hold()
      const held = wire.holdWindow('peer')
      const waiting = expected.map((_, i) => wire.send('peer', i + 2, new Uint8Array(4096), 'cursor'))
      expect(await Promise.race([waiting[7709], 'waiting'])).toBe('waiting')
      expect(await Promise.race([waiting[7710], 'waiting'])).toEqual(dropped)
      wire.release()
      await Promise.all(held)
      // The first round's answer let go of its calls' frames.
      expect(await Promise.all(waiting)).toEqual(expected)
    }
    expect(wire.disposed).toEqual([])
  })

  it.each([
    ['video', [...Array(8).fill(outcome.dropped), outcome.sent]],
    ['cursor', [...Array(7).fill(outcome.replaced), outcome.dropped, outcome.sent]],
  ])("drops the calls video frames replaced, not a cursor's, past 32 MiB (%s first)", async (first, videoOutcomes) => {
    const wire = deliveryLinks()
    const held = [wire.send('peer', 1, new Uint8Array(MiB)), ...wire.holdWindow('peer')]
    // Eight replaced frames of 4 MiB with their entries hold the 32 MiB.
    const sendVideo = () =>
      Array.from({ length: 9 }, (_, i) => wire.send('peer', i + 2, new Uint8Array(4 * MiB - 256), 'video'))
    const sendCursor = () => [wire.send('peer', 11, tiny, 'cursor'), wire.send('peer', 12, tiny, 'cursor')]
    const cursorFirst = first === 'cursor' ? sendCursor() : undefined
    const video = sendVideo()
    const cursor = cursorFirst ?? sendCursor()
    await vi.advanceTimersByTimeAsync(50)
    // A frame after the cursor's 50 ms wait replaces its older frame.
    void wire.send('peer', 13, tiny, 'other')
    wire.release()
    await Promise.all(held)
    expect(await Promise.all(video)).toEqual(videoOutcomes)
    expect(await Promise.all(cursor)).toEqual([outcome.replaced, outcome.sent])
  })

  const { sent, replaced } = outcome
  it.each([
    [49, false, [2, 3, 4, 5, 6], [sent, sent, sent, sent]],
    [50, false, [4, 6], [replaced, replaced, replaced, sent]],
    [50, true, [4, 7], [replaced, replaced, replaced, replaced]],
  ] as const)(
    'keeps the newest waiting lossy frame in its place after %i ms (enqueue = %s)',
    async (elapsed, enqueue, expected, outcomes) => {
      const wire = deliveryLinks()
      const held = wire.holdWindow('peer')
      const before = [wire.send('peer', 2, tiny, 'cursor'), wire.send('peer', 3, tiny, 'cursor')]
      const reliable = wire.send('peer', 4, tiny)
      const after = [wire.send('peer', 5, tiny, 'cursor'), wire.send('peer', 6, tiny, 'cursor')]
      await vi.advanceTimersByTimeAsync(elapsed)
      const latest = enqueue ? wire.send('peer', 7, tiny, 'cursor') : undefined
      wire.release()
      await Promise.all([...held, reliable, latest])
      expect(await Promise.all([...before, ...after])).toEqual(outcomes)
      expect(wire.received.map(([, seq]) => seq)).toEqual(expected)
    },
  )

  it('rejects the frames a lossy frame replaced when it fails', async () => {
    const held = Promise.withResolvers<number>()
    const reset = new Error('reset')
    const taken: number[] = []
    const links = new Links(() => ({
      telefuncLink: () =>
        linkEnd((frame) => {
          if (frame.kind !== 'deliver') throw new Error('Expected a delivery')
          const { seq } = frame.delivery.info
          if (seq === 1) return held.promise
          taken.push(seq)
          return Promise.reject(reset)
        }),
      async telefuncDurableObjectCall() {},
    }))
    onTestFinished(() => links.close())
    const send = (seq: number, bytes: number, slot?: string) => {
      const frame = {
        kind: 'deliver' as const,
        delivery: { routes: [], payload: new Uint8Array(bytes), info: { seq, timestamp: 0 } },
      }
      return slot === undefined ? links.send({ name: 'peer' }, frame) : links.send({ name: 'peer' }, frame, { slot })
    }
    const first = Array.from({ length: WINDOW_BYTES / LARGE_BYTES }, () => send(1, LARGE_BYTES - ENTRY_BYTES))
    const cursor = Promise.allSettled([send(2, 1, 'cursor'), send(3, 1, 'cursor')])
    await vi.advanceTimersByTimeAsync(50)
    held.resolve(0)
    await Promise.all(first)
    expect(await cursor).toEqual(Array(2).fill({ status: 'rejected', reason: reset }))
    expect(taken).toEqual([3])
  })

  it.each([
    [17, 17, 'newer', 'older'],
    [17, 18, 'newer', 'older'],
    [18, 17, 'older', 'newer'],
  ] as const)('sheds the excess large frame with %i MiB waiting before %i MiB', async (older, newer, shed, keep) => {
    const wire = deliveryLinks()
    const first = [wire.send('newer', 1, new Uint8Array(MiB)), wire.send('older', 1, new Uint8Array(MiB))]
    const waiting = {
      older: wire.send('older', 2, new Uint8Array(older * MiB)),
      newer: wire.send('newer', 2, new Uint8Array(newer * MiB)),
    }
    const discarded = expect(waiting[shed]).rejects.toThrow('queue budget')
    void waiting[keep].catch(() => {})
    expect(wire.disposed).toEqual([shed])
    wire.release()
    await discarded
    await Promise.all([...first, waiting[keep]])
    expect(wire.received).toContainEqual([keep, 2])
    expect(wire.received).not.toContainEqual([shed, 2])
  })

  it('delivers a sole 32 MiB waiting binary frame with its escape byte', async () => {
    const wire = deliveryLinks()
    const source = new Uint8Array(32 * MiB)
    source[0] = 0xfd
    const first = wire.send('peer', 1, new Uint8Array(MiB))
    const large = wire.send('peer', 2, binaryPayload(source))
    wire.release()
    await expect(Promise.all([first, large])).resolves.toEqual([0, 0])
    expect(wire.received).toContainEqual(['peer', 2])
  })

  it.each([
    [2, 200, undefined],
    [4, 512, undefined],
    [4, 512, 'video'],
    [10, 2048, undefined],
    [10, 0, undefined],
  ] as const)('delivers a shared frame to %i links at 32 MiB minus %i bytes (slot %s)', async (count, spare, slot) => {
    const wire = deliveryLinks()
    const payload = new Uint8Array(32 * MiB - spare)
    const names = Array.from({ length: count }, (_, i) => 'peer-' + i)
    const deliveries = Promise.allSettled(
      names.flatMap((name) => [wire.send(name, 1, new Uint8Array(MiB)), wire.send(name, 2, payload, slot)]),
    )
    wire.release()
    const second = slot === undefined ? 0 : outcome.sent
    expect(await deliveries).toEqual(names.flatMap(() => [0, second]).map((value) => ({ status: 'fulfilled', value })))
    expect(wire.received).toEqual([...names.map((name) => [name, 1]), ...names.map((name) => [name, 2])])
    expect(wire.disposed).toEqual([])
  })

  it('replaces a waiting lossy frame when its payload at the limit is shared', async () => {
    const wire = deliveryLinks()
    const payload = new Uint8Array(32 * MiB)
    const waiting = Promise.allSettled([
      wire.send('first', 1, new Uint8Array(MiB)),
      wire.send('second', 1, new Uint8Array(MiB)),
      wire.send('first', 2, payload, 'video'),
      wire.send('second', 2, payload, 'video'),
      wire.send('second', 3, payload, 'video'),
    ])
    wire.release()
    expect(await waiting).toEqual([0, 0, sent, outcome.dropped, sent].map((value) => ({ status: 'fulfilled', value })))
    expect(wire.received).toContainEqual(['second', 3])
    expect(wire.disposed).toEqual([])
  })

  it.each([false, true])('gives a small frame behind a large frame 2 s of grace (stalled = %s)', async (stalled) => {
    const wire = deliveryLinks()
    const first = wire.send('peer', 1, new Uint8Array(MiB))
    const waiting = Promise.allSettled([wire.send('peer', 2, new Uint8Array(17 * MiB)), wire.send('peer', 3, tiny)])
    await vi.advanceTimersByTimeAsync(1999)
    expect(wire.disposed).toEqual([])
    if (!stalled) {
      wire.release()
      await first
    }
    await vi.advanceTimersByTimeAsync(1)
    expect(wire.disposed).toEqual(stalled ? ['peer'] : [])
    wire.release()
    await first
    expect((await waiting).map(({ status }) => status)).toEqual(Array(2).fill(stalled ? 'rejected' : 'fulfilled'))
    expect(wire.received.map(([, seq]) => seq)).toEqual(stalled ? [1] : [1, 2, 3])
  })

  it('sheds the backed-up sibling after its grace and delivers the new cursor frame', async () => {
    const wire = deliveryLinks()
    const held = new Uint8Array(MiB)
    const slow = wire.send('slow', 1, held)
    const backlog = Promise.allSettled(
      Array.from({ length: 32 }, (_, i) => wire.send('slow', i + 2, new Uint8Array(i < 31 ? MiB / 2 : 400 * 1024))),
    )
    await vi.advanceTimersByTimeAsync(1)
    const fast = wire.send('fast', 1, held)
    const fastWindow = wire.holdWindow('fast')
    const old = wire.send('fast', 2, new Uint8Array(10 * 1024), 'cursor')
    const latest = wire.send('fast', 3, new Uint8Array(200 * 1024), 'cursor')
    await vi.advanceTimersByTimeAsync(1998)
    expect(wire.disposed).toEqual([])
    expect(vi.getTimerCount()).toBe(3)
    await vi.advanceTimersByTimeAsync(1)
    expect(wire.disposed).toEqual(['slow'])
    expect(vi.getTimerCount()).toBe(1)
    wire.release()
    await Promise.all(fastWindow)
    await expect(Promise.all([slow, fast, old, latest])).resolves.toEqual([0, 0, outcome.replaced, outcome.sent])
    for (const outcome of await backlog) {
      expect(outcome).toMatchObject({
        status: 'rejected',
        reason: { message: expect.stringContaining('queue budget') },
      })
    }
    expect(wire.received).toEqual([
      ['slow', 1],
      ['fast', 1],
      ['fast', 3],
    ])
  })

  it.each([
    [11, 1],
    [15, 5],
  ])('keeps healthy cursors (%i MiB per stalled reliable link, %i cursors)', async (size, cursors) => {
    const wire = deliveryLinks()
    const fast = Array.from({ length: cursors }, (_, i) => [
      wire.send('fast-' + i, 1, new Uint8Array(MiB)),
      wire.send('fast-' + i, 2, new Uint8Array(1024), 'cursor'),
    ]).flat()
    const slow = ['slow-0', 'slow-1', 'slow-2']
    const pending = Promise.allSettled(
      slow.flatMap((name) => [wire.send(name, 1, new Uint8Array(MiB)), wire.send(name, 2, new Uint8Array(size * MiB))]),
    )
    wire.release()
    await expect(Promise.all(fast)).resolves.toEqual(Array.from({ length: cursors }, () => [0, outcome.sent]).flat())
    expect((await pending).map(({ status }) => status)).toEqual([
      'fulfilled',
      'fulfilled',
      'fulfilled',
      'fulfilled',
      'fulfilled',
      'rejected',
    ])
    expect(wire.disposed).toEqual([])
  })

  it('refuses the reliable frame past the budget while a shared fan-out drains', async () => {
    const wire = deliveryLinks()
    const shared = new Uint8Array(15 * MiB)
    const healthy = Array.from({ length: 10 }, (_, i) => 'healthy-' + i)
    const deliveries = Promise.allSettled(
      healthy.map((name) => {
        void wire.send(name, 1, new Uint8Array(MiB))
        return wire.send(name, 2, shared)
      }),
    )
    const slow = Promise.allSettled(
      ['slow-0', 'slow-1'].map((name) => {
        void wire.send(name, 1, new Uint8Array(MiB))
        return wire.send(name, 2, new Uint8Array(9 * MiB))
      }),
    )
    wire.release()
    expect(await deliveries).toEqual(Array(10).fill({ status: 'fulfilled', value: 0 }))
    expect((await slow).map(({ status }) => status)).toEqual(['fulfilled', 'rejected'])
    expect(wire.disposed).toEqual([])
  })

  it('keeps a shared fan-out whole past 32 MiB, shedding the slow live link holding the most', async () => {
    const wire = deliveryLinks()
    const slow = ['slow-0', 'slow-1'].map((name) => {
      void wire.send(name, 1, new Uint8Array(MiB))
      return Promise.allSettled(Array.from({ length: 20 }, (_, i) => wire.send(name, i + 2, new Uint8Array(MiB / 2))))
    })
    const healthy = Array.from({ length: 10 }, (_, i) => 'healthy-' + i)
    for (const name of healthy) void wire.send(name, 1, new Uint8Array(MiB))
    const shared = Array.from({ length: 32 }, () => new Uint8Array(MiB / 2))
    const deliveries = Promise.allSettled(
      shared.flatMap((payload, i) => healthy.map((name) => wire.send(name, i + 2, payload))),
    )
    expect(wire.disposed).toEqual(['slow-0'])
    wire.release()
    expect(await deliveries).toEqual(Array(320).fill({ status: 'fulfilled', value: 0 }))
    expect((await slow[0]!).every(({ status }) => status === 'rejected')).toBe(true)
    expect(await slow[1]).toEqual(Array(20).fill({ status: 'fulfilled', value: 0 }))
  })

  it.each([
    ['large reliable', 20, 17, undefined, 0],
    ['large lossy', 20, 17, 'video', 0],
    ['ordinary lossy', 15, 10, 'video', 8],
  ] as const)('preserves shared %s deliveries under pressure', async (_case, sharedMiB, slowMiB, slot, reliableMiB) => {
    const wire = deliveryLinks()
    const shared = new Uint8Array(sharedMiB * MiB)
    const healthy = Array.from({ length: 10 }, (_, i) => 'healthy-' + i)
    const reliable = [...healthy, 'slow'].map((name) => wire.send(name, 1, new Uint8Array(MiB)))
    const deliveries = Promise.allSettled(healthy.map((name) => wire.send(name, 2, shared, slot)))
    if (reliableMiB > 0) {
      reliable.push(
        wire.send('reliable', 1, new Uint8Array(MiB)),
        wire.send('reliable', 2, new Uint8Array(reliableMiB * MiB)),
      )
    }
    const slow = Promise.allSettled([wire.send('slow', 2, new Uint8Array(slowMiB * MiB), slot)])
    wire.release()
    await Promise.all(reliable)
    const delivered = slot === undefined ? 0 : outcome.sent
    expect(await deliveries).toEqual(Array(10).fill({ status: 'fulfilled', value: delivered }))
    expect(await slow).toMatchObject(
      slot === undefined
        ? [{ status: 'rejected', reason: { message: expect.stringContaining('queue budget') } }]
        : [{ status: 'fulfilled', value: outcome.dropped }],
    )
    expect(wire.disposed).toEqual(slot === undefined ? ['slow'] : [])
  })

  it('charges separate reliable publishes of identical text to the queue budget', async () => {
    const wire = deliveryLinks()
    const first = wire.send('text', 1, new Uint8Array(MiB))
    const payload = 'x'.repeat(MiB / 2)
    const text = Promise.allSettled(Array.from({ length: 64 }, (_, i) => wire.send('text', i + 2, payload)))
    wire.release()
    await first
    expect((await text).map(({ status }) => status)).toEqual([...Array(63).fill('fulfilled'), 'rejected'])
    expect(wire.received).toHaveLength(64)
    expect(wire.disposed).toEqual([])
  })

  it('sheds the links sharing 30 MiB for a 5 MiB reliable frame within its share', async () => {
    const wire = deliveryLinks()
    const shared = [new Uint8Array(15 * MiB), new Uint8Array(15 * MiB)]
    const slow = Promise.allSettled(
      ['slow-0', 'slow-1'].flatMap((name) => {
        void wire.send(name, 1, new Uint8Array(MiB))
        return shared.map((payload, i) => wire.send(name, i + 2, payload))
      }),
    )
    const healthy = [wire.send('healthy', 1, new Uint8Array(MiB)), wire.send('healthy', 2, new Uint8Array(5 * MiB))]
    expect(wire.disposed).toEqual(['slow-0', 'slow-1'])
    wire.release()
    await expect(Promise.all(healthy)).resolves.toEqual([0, 0])
    expect((await slow).map(({ status }) => status)).toEqual(Array(4).fill('rejected'))
  })

  it('counts only reliable frames against the budget a reliable frame must fit', async () => {
    const wire = deliveryLinks()
    const shared = new Uint8Array(12 * MiB)
    const first = ['lossy', 'reliable-1', 'reliable-2'].map((name) => wire.send(name, 1, new Uint8Array(MiB)))
    const lossy = [wire.send('lossy', 2, shared, 'camera'), wire.send('lossy', 3, shared, 'screen')]
    const reliable = Promise.allSettled([
      wire.send('reliable-1', 2, shared),
      wire.send('reliable-2', 2, shared),
      wire.send('reliable-1', 3, new Uint8Array(10 * MiB)),
      wire.send('reliable-2', 3, new Uint8Array(11 * MiB)),
    ])
    wire.release()
    await Promise.all(first)
    await expect(Promise.all(lossy)).resolves.toEqual([outcome.sent, outcome.sent])
    expect((await reliable).map(({ status }) => status)).toEqual(['fulfilled', 'fulfilled', 'fulfilled', 'rejected'])
    expect(wire.disposed).toEqual([])
  })

  it('keeps a slow live link open past 32 MiB and refuses only the frames that would wait past it', async () => {
    const wire = deliveryLinks()
    const first = wire.send('room', 1, new Uint8Array(MiB))
    const quiet = [2, 3, 4].map((seq) => wire.send('room', seq, new Uint8Array(100 * 1024)))
    const flood = Promise.allSettled(
      Array.from({ length: 40 }, (_, i) => wire.send('room', i + 5, new Uint8Array(MiB))),
    )
    await vi.advanceTimersByTimeAsync(1999)
    wire.release()
    await expect(Promise.all([first, ...quiet])).resolves.toEqual([0, 0, 0, 0])
    const outcomes = await flood
    expect(outcomes.slice(0, 31)).toEqual(Array(31).fill({ status: 'fulfilled', value: 0 }))
    expect(outcomes.slice(31)).toEqual(
      Array(9).fill({
        status: 'rejected',
        reason: new Error("Cloudflare link to 'room' exceeded the outgoing queue budget"),
      }),
    )
    expect(wire.received).toEqual(Array.from({ length: 35 }, (_, i) => ['room', i + 1]))
    expect(wire.disposed).toEqual([])
  })

  it('refuses a call that would wait past 32 MiB without leaving its invoke unhandled', async () => {
    const wire = deliveryLinks()
    const sent = Array.from({ length: 32 }, (_, i) => wire.send('room', i + 1, new Uint8Array(MiB)))
    const timers = vi.getTimerCount()
    const options = { bytes: MiB, deadline: Date.now() + 1000 }
    const refused = wire.call('room', Promise.reject(new Error('never invoked')), options)
    expect(vi.getTimerCount()).toBe(timers)
    await expect(refused).rejects.toThrow('queue budget')
    wire.release()
    await Promise.allSettled(sent)
  })

  it('lets a small reliable frame wait alone on a full window past 32 MiB, shedding the line holding the most', async () => {
    const wire = deliveryLinks()
    const slow = Promise.allSettled(
      ['slow-0', 'slow-1'].flatMap((name) => [
        wire.send(name, 1, new Uint8Array(MiB)),
        wire.send(name, 2, new Uint8Array(HARD_QUEUE_BYTES / 2 - ENTRY_BYTES - 50)),
      ]),
    )
    const held = wire.holdWindow('chat')
    const chat = wire.send('chat', 2, tiny)
    expect(wire.disposed).toEqual(['slow-0'])
    wire.release()
    await Promise.all(held)
    await expect(chat).resolves.toBe(0)
    expect((await slow).map(({ status }) => status)).toEqual(['fulfilled', 'rejected', 'fulfilled', 'fulfilled'])
  })

  it('counts a waiting large frame against the budget once a frame would wait behind it', async () => {
    const wire = deliveryLinks()
    const sent = [wire.send('big', 1, new Uint8Array(MiB)), wire.send('big', 2, new Uint8Array(17 * MiB))]
    const behind = Promise.allSettled([wire.send('big', 3, new Uint8Array(16 * MiB))])
    wire.release()
    await expect(Promise.all(sent)).resolves.toEqual([0, 0])
    expect(await behind).toMatchObject([
      { status: 'rejected', reason: { message: expect.stringContaining('queue budget') } },
    ])
    expect(wire.disposed).toEqual([])
  })

  it('counts a payload once where a waiting large frame and the frame behind it share it', async () => {
    const wire = deliveryLinks()
    const payload = new Uint8Array(17 * MiB)
    const sent = [wire.send('big', 1, new Uint8Array(MiB)), wire.send('big', 2, payload), wire.send('big', 3, payload)]
    wire.release()
    await expect(Promise.all(sent)).resolves.toEqual([0, 0, 0])
    expect(wire.disposed).toEqual([])
  })

  it.each([
    [2, 0.25, 15.7, 15.9],
    [4, 0.5, 7.6, 7.9],
  ])('keeps a mixed carrier beside %i stalled reliable links under hard pressure', async (peers, doc, cam, stalled) => {
    const wire = deliveryLinks()
    const alice = [
      wire.send('alice', 1, new Uint8Array(MiB)),
      wire.send('alice', 2, new Uint8Array(doc * MiB)),
      wire.send('alice', 3, new Uint8Array(cam * MiB), 'camera'),
    ]
    const healthy = Promise.all(alice)
    void healthy.catch(() => {})
    const slow = Promise.allSettled(
      Array.from({ length: peers }, (_, i) => [
        wire.send('slow-' + i, 1, new Uint8Array(MiB)),
        wire.send('slow-' + i, 2, new Uint8Array(stalled * MiB)),
      ]).flat(),
    )
    wire.release()
    await expect(healthy).resolves.toEqual([0, 0, outcome.sent])
    expect((await slow).filter(({ status }) => status === 'rejected')).toHaveLength(1)
    expect(wire.disposed).toEqual([])
    expect(wire.received.filter(([name]) => name === 'alice')).toEqual([
      ['alice', 1],
      ['alice', 2],
      ['alice', 3],
    ])
  })

  it.each([
    [[11, 12, 11], [], [1]],
    [[11, 11], [12], [0]],
    [[11, 11], [12, 12, 12], [0]],
    [[15.9], [8.5, 8], [0]],
    [[8, 8, 8, 8], [9], [0, 1]],
  ])('drops the heaviest lossy frame at hard pressure (%j lossy, %j reliable)', async (sizes, reliable, dropped) => {
    const wire = deliveryLinks()
    const names = [...sizes.map((_, i) => 'lossy-' + i), 'reliable', 'cursor']
    const held = names.flatMap((name) =>
      name === 'cursor' ? wire.holdWindow(name) : wire.send(name, 1, new Uint8Array(MiB)),
    )
    const shared = new Uint8Array((reliable[0] ?? 0) * MiB)
    const reliableAnswers = reliable.map((size, i) =>
      wire.send('reliable', i + 2, size === reliable[0] ? shared : new Uint8Array(size * MiB)),
    )
    const waiting = Promise.allSettled([
      wire.send('cursor', 2, new Uint8Array(1024), 'cursor'),
      ...sizes.map((size, i) => wire.send('lossy-' + i, 2, new Uint8Array(size * MiB), 'video')),
      ...reliableAnswers,
    ])
    wire.release()
    await Promise.all(held)
    const lossy = sizes.map((_, i) => (dropped.includes(i) ? outcome.dropped : outcome.sent))
    expect(await waiting).toEqual(
      [outcome.sent, ...lossy, ...reliable.map(() => 0)].map((value) => ({ status: 'fulfilled', value })),
    )
    expect(wire.disposed).toEqual([])
  })

  it.each([
    ['a reliable frame on the same link', 'first', 1024, undefined, 17 * MiB],
    ['a heavier reliable sibling', 'second', 11 * MiB, undefined, 10 * MiB],
    ['another lossy track', 'first', 9 * MiB, 'screen', 9 * MiB],
  ] as const)('drops a stalled lossy frame before shedding %s', async (_case, target, size, slot, lossySize) => {
    const wire = deliveryLinks()
    const held = [...new Set(['first', target])].map((name) => wire.send(name, 1, new Uint8Array(MiB)))
    held.push(...wire.holdWindow(target))
    const frames = [
      wire.send(target, 2, new Uint8Array(size), slot),
      wire.send('first', 3, new Uint8Array(lossySize), 'cam'),
    ]
    const waiting = Promise.allSettled(frames)
    const dropped = slot === undefined ? frames[1] : frames[0]
    await vi.advanceTimersByTimeAsync(1999)
    expect(wire.disposed).toEqual([])
    expect(await Promise.race([dropped, 'waiting'])).toBe('waiting')
    await vi.advanceTimersByTimeAsync(1)
    expect(await Promise.race([dropped, 'waiting'])).toEqual(outcome.dropped)
    wire.release()
    await Promise.all(held)
    const kept = slot === undefined ? 2 : 3
    const answers = slot === undefined ? [0, outcome.dropped] : [outcome.dropped, outcome.sent]
    expect(await waiting).toEqual(answers.map((value) => ({ status: 'fulfilled', value })))
    expect(wire.received).toContainEqual([kept === 2 ? target : 'first', kept])
    expect(wire.disposed).toEqual([])
  })

  it.each([17, 18])('keeps a cursor whose replacement competes with a %i MiB reliable frame', async (size) => {
    const wire = deliveryLinks()
    const held = [wire.send('viewer', 1, new Uint8Array(MiB)), wire.send('sibling', 1, new Uint8Array(MiB))]
    const waiting = Promise.allSettled([
      wire.send('viewer', 2, new Uint8Array(1024), 'cursor'),
      wire.send('sibling', 2, new Uint8Array(size * MiB)),
    ])
    const replacement = wire.send('viewer', 3, new Uint8Array(17 * MiB), 'cursor')
    wire.release()
    await expect(replacement).resolves.toEqual(outcome.dropped)
    await Promise.all(held)
    expect(await waiting).toEqual([outcome.sent, 0].map((value) => ({ status: 'fulfilled', value })))
    expect(wire.disposed).toEqual([])
  })

  it.each([32, 33])('drops a %i MiB lossy frame behind a waiting reliable frame', async (size) => {
    const wire = deliveryLinks()
    const held = wire.holdWindow('viewer')
    const reliable = Promise.allSettled([wire.send('viewer', 2, new Uint8Array(1024))])
    const lossy = wire.send('viewer', 3, new Uint8Array(size * MiB), 'cursor')
    wire.release()
    await expect(lossy).resolves.toEqual(outcome.dropped)
    expect(await reliable).toEqual([{ status: 'fulfilled', value: 0 }])
    await Promise.all(held)
    expect(wire.disposed).toEqual([])
  })

  it('sends small frames past large ones: a large lossy frame waiting for room holds back its slot and reliable frames', async () => {
    const wire = deliveryLinks()
    const answers = [wire.send('peer', 1, new Uint8Array(4 * MiB), 'video')]
    for (let seq = 2; seq <= 51; seq++) answers.push(wire.send('peer', seq, tiny, 'cursor-' + seq))
    answers.push(wire.send('peer', 52, tiny))
    await Promise.resolve()
    expect(wire.received.map(([, seq]) => seq)).toEqual(Array.from({ length: 52 }, (_, i) => i + 1))
    answers.push(
      wire.send('peer', 53, new Uint8Array(4 * MiB), 'video'),
      wire.send('peer', 54, tiny, 'cursor-2'),
      wire.send('peer', 55, tiny, 'video'),
      wire.send('peer', 56, tiny),
      wire.send('peer', 57, tiny, 'cursor-3'),
    )
    await Promise.resolve()
    expect(wire.received.map(([, seq]) => seq).slice(52)).toEqual([54])
    wire.release()
    await Promise.all(answers)
    expect(wire.received.map(([, seq]) => seq).slice(53)).toEqual([53, 55, 56, 57])
  })

  it('sends the frames a large lossy frame held back once pressure coalesces it away', async () => {
    const wire = deliveryLinks()
    const answers = [
      wire.send('peer', 1, new Uint8Array(MiB), 'video'),
      wire.send('peer', 2, new Uint8Array(MiB), 'video'),
      wire.send('peer', 3, tiny),
      wire.send('peer', 4, tiny, 'video'),
    ]
    await Promise.resolve()
    expect(wire.received).toEqual([['peer', 1]])
    // Another link's backlog, which its peer holds, takes the frames waiting past QUEUE_BYTES.
    const backlog = Array.from({ length: 17 }, () => wire.send('other', 0, new Uint8Array(MiB)))
    await Promise.resolve()
    expect(wire.received).toEqual([
      ['peer', 1],
      ['peer', 3],
      ['peer', 4],
    ])
    wire.release()
    expect(await Promise.all(answers)).toEqual([outcome.sent, outcome.replaced, 0, outcome.sent])
    await Promise.all(backlog)
  })

  it('lets each link waiting with a shared 17 MiB frame take a small reliable frame behind it', async () => {
    const wire = deliveryLinks()
    const delivery = { routes: [], payload: new Uint8Array(17 * MiB), info: { seq: 2, timestamp: 0 } }
    const answers = ['a', 'b'].flatMap((name) => [
      wire.send(name, 1, new Uint8Array(MiB)),
      wire.sendDelivery(name, delivery),
      wire.send(name, 3, tiny),
    ])
    wire.release()
    expect(await Promise.all(answers)).toEqual(Array(6).fill(0))
  })

  it('drops an oversized lossy frame before opening the carrier', async () => {
    const wire = deliveryLinks()
    await expect(wire.send('viewer', 2, new Uint8Array(33 * MiB), 'cursor')).resolves.toEqual(outcome.dropped)
    expect(wire.received).toEqual([])
    expect(wire.opened).toEqual([])
  })

  it('drops a sole large lossy frame before shedding a heavier reliable sibling', async () => {
    const wire = deliveryLinks()
    const held = [wire.send('viewer', 1, new Uint8Array(MiB)), wire.send('sibling', 1, new Uint8Array(MiB))]
    const waiting = Promise.allSettled([
      wire.send('sibling', 2, new Uint8Array(18 * MiB)),
      wire.send('viewer', 2, new Uint8Array(17 * MiB), 'cursor'),
    ])
    wire.release()
    await Promise.all(held)
    expect(await waiting).toEqual([
      { status: 'fulfilled', value: 0 },
      { status: 'fulfilled', value: outcome.dropped },
    ])
    expect(wire.disposed).toEqual([])
  })

  it('keeps the waiting cursor and its place when its replacement would overflow the same link', async () => {
    const wire = deliveryLinks()
    const held = wire.holdWindow('peer')
    const old = wire.send('peer', 2, tiny, 'cursor')
    const other = wire.send('peer', 3, tiny, 'other')
    await expect(wire.send('peer', 4, new Uint8Array(16 * MiB), 'cursor')).resolves.toEqual(outcome.dropped)
    wire.release()
    await Promise.all(held)
    await expect(Promise.all([old, other])).resolves.toEqual([outcome.sent, outcome.sent])
    expect(wire.received).toEqual([
      ['peer', 2],
      ['peer', 3],
    ])
  })
})

/** A peer `roundMs` away that serves one frame at a time for `serveMs`, standing still for `stall.ms` every
 *  `stall.every` ms. A frame's lag runs from its publish to the end of its service. */
function servingPeer(roundMs: number, serveMs: number, stall?: { every: number; ms: number }) {
  const published = new Map<number, number>()
  const lags = new Map<number, number>()
  const taken: number[] = []
  let free = 0
  let answering = 0
  let gateMs = 1
  const links = new Links(() => ({
    telefuncLink: () =>
      linkEnd((frame) => {
        if (frame.kind !== 'deliver') throw new Error('Expected a delivery')
        const { seq } = frame.delivery.info
        taken.push(seq)
        let start = Math.max(Date.now() + roundMs / 2, free)
        if (stall !== undefined) start = Math.max(start, Math.floor(start / stall.every) * stall.every + stall.ms)
        free = start + serveMs
        lags.set(seq, free - published.get(seq)!)
        answering++
        const { promise, resolve } = Promise.withResolvers<number>()
        setTimeout(
          () => {
            answering--
            resolve(0)
          },
          Math.ceil((free + roundMs / 2) / gateMs) * gateMs - Date.now(),
        )
        return promise
      }),
    async telefuncDurableObjectCall() {},
  }))
  onTestFinished(() => links.close())
  const cursor = publisher(links, published)
  return {
    publish: cursor.publish,
    publishBarrier: cursor.publishBarrier,
    stream: cursor.stream,
    taken,
    lags,
    /** Moves the peer `ms` away. */
    set roundMs(ms: number) {
      roundMs = ms
    },
    /** Serves each frame for `ms`. */
    set serveMs(ms: number) {
      serveMs = ms
    },
    /** Lets its answers go together every `ms`, as workerd's output gate does once a storage write is confirmed. */
    set gateMs(ms: number) {
      gateMs = ms
    },
    get answering() {
      return answering
    },
    /** The most lag of the frames published since `seq`, once each went. */
    lagSince(since: number) {
      expect(lags.has(cursor.seq)).toBe(true)
      return Math.max(...Array.from(lags).flatMap(([each, lag]) => (each > since ? [lag] : [])))
    },
    get seq() {
      return cursor.seq
    },
  }
}

/** A peer whose `carrier`-th link answers a frame `answer(carrier)` ms after it went, or fails it 300 ms after where
 *  that is null. */
function timedPeer(answer: (carrier: number) => number | null) {
  let carriers = 0
  const links = new Links(() => {
    const carrier = ++carriers
    return {
      telefuncLink: () =>
        linkEnd(async () => {
          const ms = answer(carrier)
          await new Promise((resolve) => setTimeout(resolve, ms ?? 300))
          if (ms === null) throw new Error('The peer failed the frame')
          return 0
        }),
      async telefuncDurableObjectCall() {},
    }
  })
  onTestFinished(() => links.close())
  return publisher(links)
}

/** Publishes deliveries to the peer of `links`, noting when each went in `published`. */
function publisher(links: Links, published?: Map<number, number>) {
  let seq = 0
  function publish(slot?: string) {
    seq++
    published?.set(seq, Date.now())
    const frame = { kind: 'deliver' as const, delivery: { routes: [], payload: tiny, info: { seq, timestamp: 0 } } }
    return slot === undefined ? links.send({ name: 'peer' }, frame) : links.send({ name: 'peer' }, frame, { slot })
  }
  /** Publishes a reliable delivery that keeps its order with the lossy ones of `slot`. */
  function publishBarrier(slot: string) {
    seq++
    published?.set(seq, Date.now())
    const frame = { kind: 'deliver' as const, delivery: { routes: [], payload: tiny, info: { seq, timestamp: 0 } } }
    return links.send({ name: 'peer' }, frame, { barrier: slot })
  }
  /** Publishes cursor frames at `hz` for `ms`. */
  async function stream(hz: number, ms: number) {
    const answers = []
    for (let i = 0; i < (hz * ms) / 1000; i++) {
      answers.push(publish('cursor'))
      await vi.advanceTimersByTimeAsync(Math.round(((i + 1) * 1000) / hz) - Math.round((i * 1000) / hz))
    }
    return answers
  }
  return {
    publish,
    publishBarrier,
    stream,
    get seq() {
      return seq
    },
  }
}

/** 20 members' cursors at 30 Hz, each in a turn of its own, and a chat message at 10 Hz unless `chat` is false. */
function crowd(peer: Peer, { chat = true, each = () => {} }: { chat?: boolean; each?: () => void } = {}) {
  const slots = new Map<number, string>()
  const outcomes = new Map<number, unknown>()
  /** Publishes for `ms`. */
  async function room(ms: number) {
    const from = peer.seq
    for (let tick = 0; tick < ms / 33; tick++) {
      for (let member = 0; member < 20; member++) {
        const answer = peer.publish(String(member))
        const seq = peer.seq
        slots.set(seq, String(member))
        void answer.then((outcome) => outcomes.set(seq, outcome))
        await vi.advanceTimersByTimeAsync(1)
        each()
      }
      if (chat && tick % 3 === 0) void peer.publish()
      await vi.advanceTimersByTimeAsync(13)
    }
    return { from, to: peer.seq }
  }
  return { room, slots, outcomes }
}

describe("the outgoing Cloudflare link's lossy frames, on a peer that serves them in its own time", () => {
  beforeEach(useFakeTimers)

  it.each([
    [70, 400],
    [500, 900],
  ])('keep the newest of a 60 Hz cursor that a peer %i ms away serves at 12/s within %i ms', async (roundMs, most) => {
    const peer = servingPeer(roundMs, 83)
    await peer.stream(60, 10_000)
    const tail = peer.seq - 120
    await vi.advanceTimersByTimeAsync(60_000)
    expect(peer.lagSince(tail)).toBeLessThan(most)
  })

  it('learn their round only from frames sent in time, so the lag stays flat through 40 s of overload', async () => {
    const peer = servingPeer(70, 83)
    await peer.stream(60, 40_000)
    const tail = peer.seq - 120
    await vi.advanceTimersByTimeAsync(5_000)
    expect(peer.lagSince(tail)).toBeLessThan(400)
  })

  it.each([
    ['a burst of 30 that a peer 50 ms away serves at 100/s', () => servingPeer(50, 10), burst],
    ['a 60 Hz cursor on a peer 900 ms away', () => servingPeer(900, 5), (peer: Peer) => peer.stream(60, 10_000)],
    [
      'a 60 Hz cursor through a 150 ms stall of its peer every 2 s',
      () => servingPeer(70, 5, { every: 2_000, ms: 150 }),
      (peer: Peer) => peer.stream(60, 10_000),
    ],
  ])('go whole in %s', async (_case, open, publish) => {
    const peer = open()
    const answers = await publish(peer)
    await vi.advanceTimersByTimeAsync(5_000)
    expect(await Promise.all(answers)).toEqual(answers.map(() => outcome.sent))
    expect(peer.taken).toHaveLength(answers.length)
  })

  /** Three frames a second apart, then 30 at once. */
  async function burst(peer: Peer) {
    const answers = []
    for (let i = 0; i < 3; i++) {
      answers.push(peer.publish('cursor'))
      await vi.advanceTimersByTimeAsync(1_000)
    }
    return [...answers, ...Array.from({ length: 30 }, () => peer.publish('cursor'))]
  }

  it('go freely again once the peer answers one with nothing waiting', async () => {
    const peer = servingPeer(70, 83)
    await peer.stream(60, 3_000)
    // Within the link's idle second, so the same link sends the burst.
    await vi.advanceTimersByTimeAsync(500)
    expect(peer.answering).toBe(0)
    const burst = Array.from({ length: 10 }, () => peer.publish('cursor'))
    await Promise.resolve()
    expect(peer.taken.slice(-10)).toEqual(Array.from({ length: 10 }, (_, i) => peer.seq - 9 + i))
    await vi.advanceTimersByTimeAsync(5_000)
    expect(await Promise.all(burst)).toEqual(burst.map(() => outcome.sent))
  })

  it('go freely on a carrier that replaced one whose frame failed late', async () => {
    let failLate = false
    // The first carrier answers in 10 ms, then fails a frame after 300 ms; the next answers in 100 ms.
    const peer = timedPeer((carrier) => (carrier > 1 ? 100 : failLate ? null : 10))
    void peer.publish('cursor')
    await vi.advanceTimersByTimeAsync(20)
    failLate = true
    void peer.publish('cursor').catch(() => {})
    await vi.advanceTimersByTimeAsync(200)
    void peer.publish('cursor')
    await vi.advanceTimersByTimeAsync(150)
    const answers = await peer.stream(60, 2_000)
    await vi.advanceTimersByTimeAsync(1_000)
    expect(await Promise.all(answers)).toEqual(answers.map(() => outcome.sent))
  })

  it('go freely on a slower path once the round they learned is older than its window', async () => {
    let ms = 10
    const peer = timedPeer(() => ms)
    void peer.publish('cursor')
    await vi.advanceTimersByTimeAsync(500)
    ms = 500
    // The cursor keeps the link open while the 10 ms round ages out of its 10 s window.
    await peer.stream(60, 11_000)
    const answers = await peer.stream(60, 1_000)
    await vi.advanceTimersByTimeAsync(1_000)
    expect(await Promise.all(answers)).toEqual(answers.map(() => outcome.sent))
  })

  it('add no timer while they wait', async () => {
    const peer = servingPeer(70, 83)
    await peer.stream(60, 2_000)
    void peer.publish('cursor')
    await Promise.resolve()
    expect(peer.taken).not.toContain(peer.seq)
    // The peer's answers and the link's idle timer.
    expect(vi.getTimerCount()).toBe(peer.answering + 1)
    await vi.advanceTimersByTimeAsync(5_000)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('share a peer that falls behind fairly between their slots, and go whole again once it catches up', async () => {
    const peer = servingPeer(70, 1)
    const { room, slots, outcomes } = crowd(peer)
    await room(3_000)
    // Each frame now takes the peer 10 ms: it serves 100 of the 630 a second.
    peer.serveMs = 10
    await room(4_000)
    const behind = await room(2_000)
    peer.serveMs = 1
    await room(2_000)
    const caughtUp = await room(2_000)
    await vi.advanceTimersByTimeAsync(10_000)
    const seqs = ({ from, to }: { from: number; to: number }) =>
      Array.from({ length: to - from }, (_, i) => from + 1 + i)
    const perSlot = new Map<string, number>()
    for (const seq of seqs(behind)) {
      const slot = slots.get(seq)
      if (slot === undefined) expect(peer.lags.get(seq)).toBeLessThan(600)
      else if (peer.taken.includes(seq)) perSlot.set(slot, (perSlot.get(slot) ?? 0) + 1)
    }
    expect(Math.max(...perSlot.values()) - Math.min(...perSlot.values())).toBeLessThanOrEqual(2)
    const cursors = seqs(caughtUp).filter((seq) => slots.has(seq))
    expect(cursors.map((seq) => outcomes.get(seq))).toEqual(cursors.map(() => outcome.sent))
  })

  it.each([7, 21, 35])('go whole again once a peer they share catches up %i ms into a round', async (ms) => {
    const peer = servingPeer(70, 1)
    const { room, slots, outcomes } = crowd(peer)
    await room(3_000)
    peer.serveMs = 10
    // As long behind as the test above, to the turn, so that `ms` moves the catching up within a round.
    await room(4_000)
    await room(2_000)
    setTimeout(() => {
      peer.serveMs = 1
    }, ms)
    await room(2_000)
    const { from, to } = await room(2_000)
    await vi.advanceTimersByTimeAsync(10_000)
    const cursors = Array.from({ length: to - from }, (_, i) => from + 1 + i).filter((seq) => slots.has(seq))
    expect(cursors.map((seq) => outcomes.get(seq))).toEqual(cursors.map(() => outcome.sent))
  })

  it('keep a peer that stays behind paced once the round they learned in time leaves its window', async () => {
    const peer = servingPeer(70, 1)
    let most = 0
    const { room } = crowd(peer, { chat: false, each: () => (most = Math.max(most, peer.answering)) })
    await room(4_000)
    // The peer moves away and serves each frame in 10 ms: 100 of the 600 a second.
    peer.roundMs = 500
    peer.serveMs = 10
    await room(4_000)
    peer.roundMs = 70
    await room(2_000)
    most = 0
    // Past the 10 s window of the round learned before the peer fell behind.
    await room(12_000)
    await vi.advanceTimersByTimeAsync(10_000)
    // Never more than the peer serves in a second.
    expect(most).toBeLessThanOrEqual(100)
  })

  it('keep a peer that falls behind paced while its answers arrive together', async () => {
    const peer = servingPeer(70, 1)
    const { room } = crowd(peer)
    await room(3_000)
    // Each frame now takes the peer 4 ms, and its answers leave together every 20 ms.
    peer.gateMs = 20
    peer.serveMs = 4
    await room(2_000)
    const behind = await room(8_000)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(peer.lagSince(behind.from)).toBeLessThan(300)
  })

  it('carry at most one frame of a slot per take while behind, however fast it publishes beside chat', async () => {
    const take = vi.spyOn(LinkEnd.prototype, 'take')
    onTestFinished(() => void take.mockRestore())
    const peer = servingPeer(70, 1)
    const blaster = new Set<number>()
    async function publish(ms: number) {
      for (let tick = 0; tick < ms; tick++) {
        void peer.publish('blaster')
        blaster.add(peer.seq)
        // 19 members chatting at 10 Hz.
        if (tick % 5 === 0) void peer.publish()
        await vi.advanceTimersByTimeAsync(1)
      }
    }
    await publish(1_000)
    peer.roundMs = 500
    peer.serveMs = 2
    await publish(4_000)
    const from = take.mock.calls.length
    await publish(3_000)
    await vi.advanceTimersByTimeAsync(10_000)
    const perTake = take.mock.calls
      .slice(from)
      .map(([frames]) => frames.filter((frame) => frame.kind === 'deliver' && blaster.has(frame.delivery.info.seq)))
      .filter((frames) => frames.length > 0)
    // A take a 500 ms round for 3 s, and one for the last frame: the chat leaves in takes of its own.
    expect(perTake.length).toBeLessThanOrEqual(7)
    expect(Math.max(...perTake.map((frames) => frames.length))).toBe(1)
  })

  it('wait for the next take while the reliable frames among them leave at once', async () => {
    const peer = servingPeer(70, 83)
    await peer.stream(60, 2_000)
    const seq = peer.seq
    const waiting = [peer.publish('other'), peer.publish(), peer.publish('cursor')]
    await Promise.resolve()
    expect(peer.taken.slice(-1)).toEqual([seq + 2])
    await vi.advanceTimersByTimeAsync(5_000)
    expect(peer.taken.slice(-3)).toEqual([seq + 2, seq + 1, seq + 3])
    expect(await Promise.all(waiting)).toEqual([outcome.sent, 0, outcome.sent])
  })

  // A camera track's retained keyframe after a lossy delta, or a Broadcast key's reliable publish after a lossy one.
  it('keep the reliable frames of their slot behind them, and none after those replaces them', async () => {
    const peer = servingPeer(70, 83)
    await peer.stream(60, 2_000)
    const seq = peer.seq
    const waiting = [
      peer.publish('camera'),
      peer.publish(),
      peer.publishBarrier('camera'),
      peer.publish('camera'),
      peer.publishBarrier('other'),
      peer.publish('cursor'),
    ]
    await Promise.resolve()
    expect(peer.taken.slice(-1)).toEqual([seq + 2])
    await vi.advanceTimersByTimeAsync(5_000)
    expect(peer.taken.filter((taken) => taken > seq)).toEqual([seq + 2, seq + 1, seq + 3, seq + 4, seq + 5, seq + 6])
    expect(await Promise.all(waiting)).toEqual([outcome.sent, 0, 0, outcome.sent, 0, outcome.sent])
  })
})

type Peer = ReturnType<typeof servingPeer>

describe("the outgoing Cloudflare link's takes", () => {
  beforeEach(useFakeTimers)

  /** A peer that answers each frame as `receive` does, and the frames of each take, by seq or kind. */
  function peer(receive: (frame: Frame) => unknown = () => 0) {
    const take = vi.spyOn(LinkEnd.prototype, 'take')
    onTestFinished(() => void take.mockRestore())
    const links = new Links(() => ({ telefuncLink: () => linkEnd(receive), async telefuncDurableObjectCall() {} }))
    onTestFinished(() => links.close())
    const takes = () =>
      take.mock.calls.map(([frames]) =>
        frames.map((frame) => (frame.kind === 'deliver' ? frame.delivery.info.seq : frame.kind)),
      )
    return { links, takes }
  }
  const target = { name: 'peer' }
  const delivery = (seq: number) => ({
    kind: 'deliver' as const,
    delivery: { routes: [], payload: tiny, info: { seq, timestamp: 0 } },
  })

  it('send a lone frame as its turn ends, with no timer of their own', async () => {
    const { links, takes } = peer()
    const answer = links.send(target, delivery(1))
    expect(takes()).toEqual([])
    // The link's idle close.
    expect(vi.getTimerCount()).toBe(1)
    await Promise.resolve()
    expect(takes()).toEqual([[1]])
    expect(await answer).toBe(0)
  })

  it('carry every frame of a turn that its receiver answers at intake', async () => {
    const { links, takes } = peer()
    const answers = [
      links.send(target, delivery(1)),
      links.send(target, delivery(2), { slot: 'cursor' }),
      links.send(target, delivery(3)),
    ]
    await Promise.resolve()
    expect(takes()).toEqual([[1, 2, 3]])
    expect(await Promise.all(answers)).toEqual([0, outcome.sent, 0])
  })

  it('send a frame whose answer waits in a take of its own, after the frames before it', async () => {
    const { links, takes } = peer((frame) => (frame.kind === 'deliver' ? 0 : null))
    void links.send(target, delivery(1), { slot: 'cursor' })
    void links.send(target, settledFrame('publish', tiny), { settled: 'publish' })
    void links.send(target, delivery(2), { slot: 'other' })
    await Promise.resolve()
    expect(takes()).toEqual([[1], ['publish'], [2]])
  })

  it('reject only the call whose frame its receiver failed', async () => {
    const refused = new Error('refused')
    const { links } = peer((frame) => {
      if (frame.kind === 'deliver' && frame.delivery.info.seq === 2) throw refused
      return 0
    })
    const answers = Promise.allSettled([1, 2, 3].map((seq) => links.send(target, delivery(seq))))
    expect(await answers).toEqual([
      { status: 'fulfilled', value: 0 },
      { status: 'rejected', reason: refused },
      { status: 'fulfilled', value: 0 },
    ])
  })
})
