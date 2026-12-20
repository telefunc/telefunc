import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import {
  DEFAULT_BROADCAST_BUCKETS,
  assertLocationFallbackIsScaled,
  relayCount,
  resolveCloudflareLocationHint,
  readForwardedTarget,
  resolveSessionRoutingTarget,
} from './routing.js'
import { CloudflareBroadcastAuthorityState } from './CloudflareBroadcastAuthorityState.js'
import { CloudflareBroadcast, BROADCAST_LEASE_EXTENSION } from './CloudflareBroadcast.js'
import type {
  BroadcastLeaseMethods,
  BroadcastHoldRequest,
  BroadcastLeaseRequest,
  BroadcastNamespace,
  BroadcastReleaseRequest,
} from './broadcastRpc.js'
import type {
  BroadcastDelivery,
  BroadcastForwardRequest,
  BroadcastPublishRequest,
  ForwardLoss,
  PublishAnswer,
} from './linkProtocol.js'
import { LEASE_TTL_MS } from './leases.js'
import { integerColumn } from './sqlStorage.js'
import { LinkEnd } from './LinkEnd.js'
import type { TelefuncExtensionNamespace } from './extensions.js'
import type { BroadcastRoute } from '../../backend/driver.js'
import { hasNodeSqlite, sqliteStorage } from '../../test/cloudflareSql.js'
import { CloudflareBackend } from './CloudflareBackend.js'
import { cloudflareSession, servesRequest, withCloudflareSession, type CloudflareSession } from './session.js'
import { disposeBackend, installBackend } from '../../backend/install.js'
import { broadcastRouteKey } from '../../backend/routeKey.js'
import { Broadcast, ServerBroadcast } from '../../channel/server/ServerBroadcast.js'
import { getChannelMux } from '../../channel/server/ChannelMux.js'
import { onBug } from '../../../node/server/runTelefunc/onBug.js'
import { raceTimeout } from '../../../utils/raceTimeout.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import type { Links } from './Links.js'

vi.mock('cloudflare:workers', () => ({ RpcTarget: class {} }))

/** What the server reported through `onBug()`. */
const bugs: unknown[] = []
onBug((bug) => bugs.push(bug))

type CloudflareRequest = Request & { cf?: { colo?: string; continent?: string } }

function createCloudflareRequest({ colo, continent }: { colo?: string; continent?: string } = {}): CloudflareRequest {
  return Object.assign(new Request('https://telefunc.test'), { cf: { colo, continent } })
}

function createAuthorityState() {
  return new CloudflareBroadcastAuthorityState({ storage: sqliteStorage().storage })
}

/** A member Durable Object's call about its presence at a key's authority. */
type PresenceCall =
  | { op: 'grant'; member: string }
  | ({ op: 'hold' } & BroadcastHoldRequest)
  | ({ op: 'renew' } & BroadcastLeaseRequest)
  | ({ op: 'release' } & BroadcastReleaseRequest)

/** What a presence call does at the key's authority, once it reaches it. */
type ApplyPresence<Answer> = (authority: CloudflareBroadcastAuthorityState) => Promise<Answer>

/** `member`'s presence on the text route of `key`, recorded at `authority` in `bucket`. */
async function recordPresence(
  authority: CloudflareBroadcastAuthorityState,
  key: string,
  member: string,
  bucket: BroadcastHoldRequest['bucket'],
) {
  const grant = await authority.grant(member)
  await authority.hold({ key, kind: 'text', member, lease: crypto.randomUUID(), bucket, order: { grant, seq: 1 } })
}

async function flushMicrotasks(turns = 6): Promise<void> {
  for (let index = 0; index < turns; index++) {
    await Promise.resolve()
  }
}

/** The Telefunc Durable Object binding, by DO name: each Broadcast call goes to the handler `overrides` gives it, and
 *  is answered at once otherwise. A presence call's handler gets what the call does at the key's authority. */
function createBasicBinding(
  overrides?: Partial<{
    onPublish: (id: { name: string }, request: BroadcastPublishRequest) => Promise<PublishAnswer>
    onForward: (id: { name: string }, request: BroadcastForwardRequest) => Promise<ForwardLoss | null>
    onDeliver: (id: { name: string }, delivery: BroadcastDelivery) => Promise<number>
    onPresence: <Answer>(id: { name: string }, call: PresenceCall, apply: ApplyPresence<Answer>) => Promise<Answer>
  }>,
): BroadcastNamespace & TelefuncExtensionNamespace {
  const named = (id: unknown): { name: string } => {
    if (typeof id !== 'string') throw new Error('The spec names each Durable Object by a string')
    return { name: id }
  }
  return {
    idFromName: (name: string) => name,
    idFromString: (id: string) => id,
    get(key: unknown) {
      const id = named(key)
      const presence = <Answer>(call: PresenceCall, apply: ApplyPresence<Answer>, otherwise: Answer) =>
        overrides?.onPresence?.(id, call, apply) ?? Promise.resolve(otherwise)
      const methods: BroadcastLeaseMethods = {
        telefuncBroadcastGrant: (member) =>
          presence({ op: 'grant', member }, (authority) => authority.grant(member), 1),
        telefuncBroadcastHold: (request) =>
          presence({ op: 'hold', ...request }, (authority) => authority.hold(request), 'registered'),
        telefuncBroadcastRenew: (request) =>
          presence({ op: 'renew', ...request }, async (authority) => authority.renew(request), 'renewed'),
        telefuncBroadcastRelease: (request) =>
          presence({ op: 'release', ...request }, (authority) => authority.release(request), 'removed'),
      }
      const call = (extension: string, method: string, args: unknown[]): Promise<unknown> => {
        if (extension !== BROADCAST_LEASE_EXTENSION) throw new Error("The spec's binding serves no extension call")
        return Reflect.apply(Reflect.get(methods, method), methods, args)
      }
      return {
        telefuncLink: () =>
          Object.assign(
            new LinkEnd(async (frame) => {
              switch (frame.kind) {
                case 'publish':
                  return (
                    overrides?.onPublish?.(id, frame.request) ?? {
                      kind: 'published',
                      info: { seq: 1, timestamp: Date.now() },
                    }
                  )
                case 'forward':
                  return overrides?.onForward?.(id, frame.request) ?? null
                case 'deliver':
                  return overrides?.onDeliver?.(id, frame.delivery) ?? 0
                case 'call':
                  return call(frame.extension, frame.method, frame.args)
              }
            }),
            { [Symbol.dispose]() {} },
          ),
        telefuncDurableObjectCall: call,
      }
    },
  }
}

function createBroadcast(binding = createBasicBinding()): CloudflareBroadcast {
  return new CloudflareBroadcast({
    baseInstanceName: 'telefunc',
    scale: 2,
    locationFallback: 'weur',
    getNamespace: () => binding,
  })
}

describe('cloudflare broadcast routing', () => {
  it('uses the six default canonical buckets for mapped Cloudflare locations', () => {
    expect(DEFAULT_BROADCAST_BUCKETS).toEqual(['wnam', 'enam', 'weur', 'eeur', 'apac', 'oc'])
  })

  it('reads a request the Worker forwarded to a session Durable Object as its shard and bucket, and one whose bucket header names no bucket as a bug', () => {
    const forwarded = (bucket: string) =>
      new Request('https://telefunc.test/_telefunc', {
        headers: { 'x-telefunc-shard': 'telefunc-shard-weur-1', 'x-telefunc-broadcast-bucket': bucket },
      })
    expect(readForwardedTarget(forwarded('weur'))).toEqual({
      sessionInstanceName: 'telefunc-shard-weur-1',
      locationBucket: 'weur',
    })
    expect(() => readForwardedTarget(forwarded('mars'))).toThrow('Invalid Broadcast location bucket "mars"')
  })

  it('resolves request colos to canonical location hints', () => {
    const losAngeles = createCloudflareRequest({ colo: 'LAX' })
    const chicago = createCloudflareRequest({ colo: 'ORD' })
    const london = createCloudflareRequest({ colo: 'LHR' })
    const warsaw = createCloudflareRequest({ colo: 'WAW' })
    const mumbai = createCloudflareRequest({ colo: 'BOM' })
    const sydney = createCloudflareRequest({ colo: 'SYD' })

    expect(resolveCloudflareLocationHint(losAngeles, 'weur')).toBe('wnam')
    expect(resolveCloudflareLocationHint(chicago, 'weur')).toBe('enam')
    // A fallback other than its bucket, so London resolves by its colo.
    expect(resolveCloudflareLocationHint(london, 'enam')).toBe('weur')
    expect(resolveCloudflareLocationHint(warsaw, 'weur')).toBe('eeur')
    expect(resolveCloudflareLocationHint(mumbai, 'weur')).toBe('apac')
    expect(resolveCloudflareLocationHint(sydney, 'weur')).toBe('oc')
  })

  it('maps unambiguous continents directly to session-placement buckets', () => {
    expect(resolveCloudflareLocationHint(createCloudflareRequest({ continent: 'AF' }), 'weur')).toBe('weur')
    expect(resolveCloudflareLocationHint(createCloudflareRequest({ continent: 'AS' }), 'weur')).toBe('apac')
    expect(resolveCloudflareLocationHint(createCloudflareRequest({ continent: 'OC' }), 'weur')).toBe('oc')
    expect(resolveCloudflareLocationHint(createCloudflareRequest({ continent: 'SA' }), 'weur')).toBe('enam')
  })

  it('prefers a mapped continent bucket when the colo is unmapped', () => {
    const unknown = createCloudflareRequest({ colo: 'ZZZ', continent: 'AF' })

    expect(resolveCloudflareLocationHint(unknown, 'weur')).toBe('weur')
  })

  it('falls back to locationFallback for ambiguous continents', () => {
    const request = createCloudflareRequest({ colo: 'ZZZ', continent: 'EU' })

    expect(resolveCloudflareLocationHint(request, 'weur')).toBe('weur')
    expect(resolveCloudflareLocationHint(request, 'apac')).toBe('apac')
  })

  it('falls back to locationFallback when cf.continent is unavailable', () => {
    const request = createCloudflareRequest({ colo: 'ZZZ' })

    expect(resolveCloudflareLocationHint(request, 'weur')).toBe('weur')
  })

  it('falls back to locationFallback when neither colo nor continent exists', () => {
    expect(resolveCloudflareLocationHint(createCloudflareRequest(), 'weur')).toBe('weur')
  })

  it('partitions bucket relays at ceil(sessionScale / 2) per bucket', () => {
    expect(relayCount(1, 'wnam')).toBe(0)
    expect(relayCount(2, 'wnam')).toBe(1)
    expect(relayCount(3, 'wnam')).toBe(2)
    expect(relayCount({ weur: 2, apac: 1 }, 'apac')).toBe(0)
  })

  it('resolves session targets from request location and scale', () => {
    const exactRequest = createCloudflareRequest({ colo: 'LHR' })
    const unknownRequest = createCloudflareRequest({ continent: 'EU' })
    const exactTarget = resolveSessionRoutingTarget(
      'telefunc',
      { weur: 2, apac: 1 },
      exactRequest,
      'weur',
      'token',
      null,
    )
    const fallbackTarget = resolveSessionRoutingTarget(
      'telefunc',
      { weur: 1, apac: 1 },
      unknownRequest,
      'weur',
      'token',
      null,
    )

    expect(exactTarget).toMatchObject({
      sessionInstanceName: expect.stringMatching(/^telefunc-shard-weur-/),
      locationBucket: 'weur',
    })
    expect(fallbackTarget).toMatchObject({
      sessionInstanceName: 'telefunc-shard-weur-0',
      locationBucket: 'weur',
    })
  })

  it('routes a recognized region missing from the scale map to locationFallback instead of throwing', () => {
    // `ABQ` resolves to `wnam`, which is absent from this per-region scale map.
    const wnamRequest = createCloudflareRequest({ colo: 'ABQ' })
    const target = resolveSessionRoutingTarget('telefunc', { weur: 2, apac: 1 }, wnamRequest, 'weur', 'token', null)

    expect(target).toMatchObject({
      sessionInstanceName: expect.stringMatching(/^telefunc-shard-weur-[01]$/),
      locationBucket: 'weur',
    })
  })

  it('rejects a per-region scale map whose locationFallback region has no shards', () => {
    // `locationFallback` is where unlisted regions land, so it must itself be scaled.
    expect(() => assertLocationFallbackIsScaled({ enam: 3, apac: 2 }, 'weur')).toThrow(/locationFallback/)
    expect(() => assertLocationFallbackIsScaled({ weur: 2, apac: 1 }, 'weur')).not.toThrow()
    // A uniform numeric scale (or the default) applies to every region, so any fallback is fine.
    expect(() => assertLocationFallbackIsScaled(4, 'weur')).not.toThrow()
    expect(() => assertLocationFallbackIsScaled(undefined, 'weur')).not.toThrow()
  })

  it('forwarded publish delivers to DO names listed in the request', async () => {
    const deliveredTo: string[] = []
    const broadcast = createBroadcast(
      createBasicBinding({
        onDeliver(id) {
          deliveredTo.push(id.name)
          return Promise.resolve(0)
        },
      }),
    )

    await broadcast.forwardToBucket(broadcast.links(), {
      routes: [{ key: 'room:test', kind: 'text' }],
      payload: '{"text":"hello"}',
      info: { seq: 1, timestamp: Date.now() },
      members: ['telefunc-shard-weur-0', 'telefunc-shard-weur-1'],
    })

    expect(deliveredTo.sort()).toEqual(['telefunc-shard-weur-0', 'telefunc-shard-weur-1'])
  })
})

describe.runIf(hasNodeSqlite)("cloudflare broadcast through a key's authority", () => {
  it('authority forwards once to each populated bucket relay', async () => {
    const authorityState = createAuthorityState()
    const relays: string[] = []
    const broadcast: CloudflareBroadcast = createBroadcast(
      createBasicBinding({
        onForward(id) {
          relays.push(id.name)
          return Promise.resolve(null)
        },
      }),
    )
    for (const bucket of ['weur', 'apac', 'eeur'] as const) {
      await recordPresence(authorityState, 'room:test', `telefunc-shard-${bucket}-0`, bucket)
    }
    await broadcast.publishToSubscribers(authorityState, broadcast.links(), {
      key: 'room:test',
      kind: 'text',
      payload: '{"text":"hello"}',
    })
    expect(relays.sort()).toEqual([
      'telefunc:broadcast:apac:0',
      'telefunc:broadcast:eeur:0',
      'telefunc:broadcast:weur:0',
    ])
  })

  it('a member that unsubscribes withdraws its presence, so the next publish forwards to no relay', async () => {
    const authorityState = createAuthorityState()
    const relays: string[] = []
    const broadcast = createBroadcast(
      createBasicBinding({
        onForward(id) {
          relays.push(id.name)
          return Promise.resolve(null)
        },
        // The key's authority, as a member's presence reaches it.
        onPresence: (_id, _call, apply) => apply(authorityState),
      }),
    )
    const member = broadcast.member('telefunc-shard-weur-0', broadcast.links())
    member.locate('weur')
    const attempt = member.openSubscription({ key: 'room:test', kind: 'text' }, { deliver() {} })
    const ready = Promise.withResolvers<void>()
    attempt.onStateChange((state) => {
      if (state === 'ready') ready.resolve()
    })
    await ready.promise
    const publish = (payload: string) =>
      broadcast.publishToSubscribers(authorityState, broadcast.links(), { key: 'room:test', kind: 'text', payload })

    await publish('"first"')
    expect(relays).toEqual(['telefunc:broadcast:weur:0'])

    await attempt.unsubscribe()
    await publish('"second"')
    expect(relays).toEqual(['telefunc:broadcast:weur:0'])
  })

  it("a publish its bucket's relay couldn't hand to a member rejects with that member's error as its cause", async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
    const authorityState = createAuthorityState()
    // As the member throws it: its link marks it remote, as Workers RPC marks an error thrown across it.
    const refused = new Error('The member Durable Object refused the delivery')
    // An answer returned across Workers RPC is a copy: an error in it keeps its cause and loses its own properties.
    const returned = <Answer>(answer: Answer) => structuredClone(answer)
    const broadcast: CloudflareBroadcast = createBroadcast(
      createBasicBinding({
        // The authority and relay each return an answer over their link.
        onPublish: async (_id, request) =>
          returned(await broadcast.publishToSubscribers(authorityState, broadcast.links(), request)),
        onForward: async (_id, request) => returned(await broadcast.forwardToBucket(broadcast.links(), request)),
        onDeliver: (id) => (id.name === 'telefunc-shard-weur-1' ? Promise.reject(refused) : Promise.resolve(0)),
      }),
    )
    await recordPresence(authorityState, 'room:test', 'telefunc-shard-weur-0', 'weur')
    await recordPresence(authorityState, 'room:test', 'telefunc-shard-weur-1', 'weur')
    await expect(broadcast.publish({ key: 'room:test', kind: 'text' }, '"hello"')).rejects.toMatchObject({
      message: "Cloudflare Broadcast delivery of 'room:test' lost to 1/2 Durable Objects",
      cause: { message: 'The member Durable Object refused the delivery', remote: true },
    })
    logged.mockRestore()
  })

  it('serializes authority dispatch without blocking later publishes on remote delivery completion', async () => {
    const authorityState = createAuthorityState()
    const relayPublishes: string[] = []
    const firstRemotePublish = Promise.withResolvers<ForwardLoss | null>()
    const broadcast = createBroadcast(
      createBasicBinding({
        onForward(id, { payload: text }) {
          relayPublishes.push(`${id.name}:${text}`)
          if (id.name.includes(':broadcast:apac:') && text === '{"text":"first"}') return firstRemotePublish.promise
          return Promise.resolve(null)
        },
      }),
    )
    for (const bucket of ['weur', 'apac'] as const) {
      await recordPresence(authorityState, 'room:test', `telefunc-shard-${bucket}-0`, bucket)
    }
    const links = broadcast.links()
    const firstPublish = broadcast.publishToSubscribers(authorityState, links, {
      key: 'room:test',
      kind: 'text',
      payload: '{"text":"first"}',
    })
    await flushMicrotasks(8)
    const secondPublish = broadcast.publishToSubscribers(authorityState, links, {
      key: 'room:test',
      kind: 'text',
      payload: '{"text":"second"}',
    })
    await flushMicrotasks(8)

    expect(relayPublishes).toContain('telefunc:broadcast:weur:0:{"text":"first"}')
    expect(relayPublishes).toContain('telefunc:broadcast:apac:0:{"text":"first"}')
    expect(relayPublishes).toContain('telefunc:broadcast:weur:0:{"text":"second"}')
    expect(relayPublishes).toContain('telefunc:broadcast:apac:0:{"text":"second"}')

    firstRemotePublish.resolve(null)
    await Promise.all([firstPublish, secondPublish])
  })

  // A take in flight holds the next lossy frame back, behind its pace, until the take is answered.
  describe('behind a held lossy text delivery of a key', () => {
    /** Forwards `x` deliveries through one relay link, the relay holding its answer to seq 2: what it took, in order. */
    async function forwardBehindHeld(
      send: (forward: (seq: number, kind: 'text' | 'binary', lossy: boolean) => unknown) => unknown[],
    ) {
      vi.useFakeTimers({ now: 0 })
      onTestFinished(() => void vi.useRealTimers())
      const held = Promise.withResolvers<null>()
      const taken: string[] = []
      const broadcast = createBroadcast(
        createBasicBinding({
          onForward(_id, { payload, info }) {
            taken.push(`${info.seq}:${typeof payload === 'string' ? 'text' : 'binary'}`)
            return info.seq === 2 ? held.promise : Promise.resolve(null)
          },
        }),
      )
      const regions = broadcast.regions(broadcast.links())
      const forward = (seq: number, kind: 'text' | 'binary', lossy: boolean) => {
        const delivery: BroadcastDelivery = {
          routes: [{ key: 'x', kind }],
          payload: kind === 'text' ? '"m"' : new Uint8Array([seq]),
          info: { seq, timestamp: seq },
        }
        if (lossy) delivery.lossy = true
        return regions.forward('x', delivery, [{ member: 's', bucket: 'weur' }])
      }
      await forward(1, 'text', true)
      const second = forward(2, 'text', true)
      await flushMicrotasks()
      vi.advanceTimersByTime(200)
      const rest = send(forward)
      await flushMicrotasks()
      // Past a blip, the waiting lossy frames of one route coalesce.
      vi.advanceTimersByTime(60)
      held.resolve(null)
      await Promise.all([second, ...rest])
      return taken
    }

    it.each(['text', 'binary'] as const)('a reliable %s one waits its turn', async (kind) => {
      const taken = await forwardBehindHeld((forward) => [forward(3, 'text', true), forward(4, kind, false)])
      expect(taken).toEqual(['1:text', '2:text', '3:text', `4:${kind}`])
    })

    it('a lossy frame replaces only older waiting lossy frames of its own kind', async () => {
      const taken = await forwardBehindHeld((forward) => [
        forward(3, 'text', true),
        forward(4, 'text', true),
        forward(5, 'text', true),
        forward(6, 'binary', true),
        forward(7, 'binary', true),
      ])
      expect(taken).toEqual(['1:text', '2:text', '5:text', '7:binary'])
    })
  })

  it("a key's receipts never go back in time when its authority restarts on a clock that is behind", () => {
    const { storage } = sqliteStorage()
    const route: BroadcastRoute = { key: 'room:test', kind: 'text' }
    const authority = new CloudflareBroadcastAuthorityState({ storage })
    authority.sequencedPresence(route, 1000)
    const last = authority.sequencedPresence(route, 2000).info
    const restarted = new CloudflareBroadcastAuthorityState({ storage })
    const next = restarted.sequencedPresence(route, 1999).info
    expect(next.seq).toBeGreaterThan(last.seq)
    expect(next.timestamp).toBe(2000)
  })

  it("a key's authority keeps no lease or holder row of a member Durable Object that left, once its alarm fires 90 s after the member's release", async () => {
    vi.useFakeTimers()
    onTestFinished(() => void vi.useRealTimers())
    const { storage } = sqliteStorage()
    const authority = new CloudflareBroadcastAuthorityState({ storage })
    const rows = (table: string) => integerColumn(storage.sql.exec(`SELECT COUNT(*) AS n FROM ${table}`).one(), 'n')
    const member = 'telefunc-shard-weur-0'
    const grant = await authority.grant(member)
    const route: BroadcastLeaseRequest = { key: 'room:test', kind: 'text', member, lease: crypto.randomUUID() }
    await authority.hold({ ...route, bucket: 'weur', order: { grant, seq: 1 } })
    await authority.release({ ...route, order: { grant, seq: 2 } })
    const releasedAt = Date.now()
    expect({ alarm: await storage.getAlarm(), holders: rows('telefunc_lease_holder') }).toEqual({
      alarm: releasedAt + 90_000,
      holders: 1,
    })
    vi.setSystemTime(releasedAt + 90_000)
    // The runtime clears an alarm as it runs it.
    await storage.deleteAlarm()
    await authority.alarm()
    expect({
      leases: rows('telefunc_lease'),
      holders: rows('telefunc_lease_holder'),
      alarm: await storage.getAlarm(),
    }).toEqual({ leases: 0, holders: 0, alarm: null })
  })

  // A Cloudflare alarm can run late: it is retried with backoff when it throws.
  for (const granted of [false, true]) {
    it(`a key's authority refuses a write under the grant of a member Durable Object that has held nothing for 90 s, while its alarm hasn't run${granted ? ', after another member asked for a grant' : ''}`, async () => {
      vi.useFakeTimers()
      onTestFinished(() => void vi.useRealTimers())
      const authority = createAuthorityState()
      const member = 'telefunc-shard-weur-0'
      const grant = await authority.grant(member)
      const route: BroadcastLeaseRequest = { key: 'room:test', kind: 'text', member, lease: crypto.randomUUID() }
      await authority.hold({ ...route, bucket: 'weur', order: { grant, seq: 1 } })
      await authority.release({ ...route, order: { grant, seq: 2 } })
      vi.setSystemTime(Date.now() + 90_000)
      if (granted) await authority.grant('telefunc-shard-weur-1')
      const late: BroadcastHoldRequest = {
        ...route,
        lease: crypto.randomUUID(),
        bucket: 'weur',
        order: { grant, seq: 3 },
      }
      expect(await authority.hold(late)).toBe('regrant')
    })
  }
})

// What a subscriber's `ready` says: the REAL ServerBroadcast on the REAL
// CloudflareBackend and CloudflareBroadcast, each session's member registering its presence with the key's authority,
// whose RPC this test answers from a real authority state, refusing or holding it where a case asks.
describe.runIf(hasNodeSqlite)("a subscriber's `ready` on Cloudflare", () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    return disposeBackend()
  })

  const REFUSAL = 'presence refused: 429 Too Many Requests'

  /** A Worker whose sessions subscribe through its CloudflareBackend. The key's authority stores what reaches it unless
   *  `refuse` or `fail` is set, and a call then rejects with REFUSAL or with `fail`; `held`, where set when a presence
   *  call is made, holds that call's answer until it settles, and `grantHeld` a grant's; `throwAtOnce` makes the call
   *  throw before it returns. */
  function worker() {
    const authority = createAuthorityState()
    const state: {
      refuse: boolean
      fail?: Error
      /** Where set, only calls of this kind fail with `fail`. */
      failOnly?: PresenceCall['op']
      held?: Promise<void>
      waitForDelivery?: () => Promise<void>
      throwAtOnce?: Error
      grantHeld?: Promise<void>
    } = { refuse: false }
    /** The writes of presence that reached the authority, not counting the grants each member asked for first. */
    const presences: Exclude<PresenceCall, { op: 'grant' }>[] = []
    /** How many grants the members asked the authority for. */
    const grants = { asked: 0 }
    const outgoing = new Map<string, Links>()
    /** The Durable Object's one pool of outgoing links. */
    const linksOf = ({ name }: { name: string }) => getOrCreate(outgoing, name, () => broadcast.links())
    const binding = createBasicBinding({
      onPresence(_id, call, apply) {
        if (call.op === 'grant') {
          grants.asked++
          return state.grantHeld === undefined ? apply(authority) : state.grantHeld.then(() => apply(authority))
        }
        if (state.throwAtOnce) throw state.throwAtOnce
        const { refuse, held } = state
        const fail = state.failOnly === undefined || state.failOnly === call.op ? state.fail : undefined
        presences.push(call)
        // The authority applies the calls one stub carries in the order they come, whenever its answer reaches the member.
        const refusal = refuse ? new Error(REFUSAL) : fail
        const answer = refusal === undefined ? apply(authority) : null
        return (async () => {
          await held
          if (answer === null) throw refusal
          return answer
        })()
      },
      onPublish: (id, request) => broadcast.publishToSubscribers(authority, linksOf(id), request),
      onForward: (id, request) => broadcast.forwardToBucket(linksOf(id), request),
      // Each member Durable Object takes deliveries in its own session.
      async onDeliver(id, request) {
        if (state.waitForDelivery) await state.waitForDelivery()
        const session = byName.get(id.name)
        if (session === undefined) return 0
        delivering.in = id.name
        try {
          return withCloudflareSession(session, () => session.broadcast.deliver(request))
        } finally {
          delivering.in = null
        }
      },
    })
    const byName = new Map<string, CloudflareSession>()
    /** The member Durable Object a delivery runs in now. */
    const delivering: { in: string | null } = { in: null }
    const broadcast = createBroadcast(binding)
    installBackend(
      () => new CloudflareBackend({ planeKit: { getNamespace: () => binding, locationFallback: 'weur' }, broadcast }),
      [crypto.randomUUID()],
    )
    const session = (name: string): CloudflareSession => {
      const member = broadcast.member(name, broadcast.links())
      member.locate('weur')
      const session = cloudflareSession(member, getChannelMux())
      byName.set(name, session)
      return session
    }
    const sessions = { first: session('telefunc-shard-weur-0'), second: session('telefunc-shard-weur-1') }
    return {
      state,
      presences,
      grants,
      /** The members the authority holds a live presence of for the key's text route. */
      present: (key: string) => authority.livePresence(broadcastRouteKey({ key, kind: 'text' }), Date.now()),
      inObject: <T>(run: () => T, session = sessions.first) => withCloudflareSession(session, run),
      sessions,
      session,
      delivering,
      /** A sender's delivery of `routes` to the named member DOs, through the relays, as Room's fanout sends it. */
      forward: (routes: BroadcastRoute[], members: string[], owed: boolean) =>
        broadcast.regions(broadcast.links()).forward(
          'room:test',
          { routes, payload: 'frame', info: { seq: 1, timestamp: 1 }, ...(owed ? { owed: true } : {}) },
          members.map((member) => ({ member, bucket: 'weur' })),
        ),
    }
  }

  /** What `promise` settles with: 'resolved', or the message of the error it rejects with, else of that error's cause. */
  function outcome(promise: Promise<unknown>): Promise<string> {
    return promise.then(
      () => 'resolved',
      (err: unknown) => (err instanceof Error && err.cause instanceof Error ? err.cause.message : String(err)),
    )
  }

  // A page subscribes and calls at once, so its call brings the subscription before its wire attaches; the call runs in
  // the session's Durable Object, which knows the request.
  describe("a page's subscription its call brings", () => {
    /** A broadcast a call of the first session returned, its want brought by that session's next call. */
    const brought = (w: ReturnType<typeof worker>) => {
      const returning = new Request('https://telefunc.test/_telefunc?session=page', { method: 'POST' })
      const call = new Request('https://telefunc.test/_telefunc?session=page', { method: 'POST' })
      // Both reached the session's Durable Object, which `fetch` records.
      servesRequest(w.sessions.first, returning)
      servesRequest(w.sessions.first, call)
      const broadcast = new ServerBroadcast<string>({ key: 'room:test' })
      getChannelMux().registerChannel(broadcast._end, returning)
      const inEffect = getChannelMux().applyCallWants(call, [
        { channel: broadcast.id, version: 1, text: true, binary: false },
      ])
      return { broadcast, inEffect }
    }

    it("a page's subscription its call brings before its first attach is the Durable Object's that the call reached", async () => {
      const w = worker()
      const { broadcast, inEffect } = brought(w)
      await inEffect
      expect({ closed: broadcast.isClosed, members: w.presences.map(({ member }) => member) }).toEqual({
        closed: false,
        members: ['telefunc-shard-weur-0'],
      })
      broadcast.abort()
    })

    it("holds its call until the key's authority answers, and the call runs after it", async () => {
      const w = worker()
      const stored = Promise.withResolvers<void>()
      w.state.held = stored.promise
      const { broadcast, inEffect } = brought(w)
      let ran = false
      void Promise.resolve(inEffect).then(() => (ran = true))
      await new Promise((resolve) => setTimeout(resolve, 0))
      expect(ran).toBe(false)
      stored.resolve()
      await vi.waitFor(() => expect(ran).toBe(true))
      broadcast.abort()
    })

    it("ends the page's broadcast, its subscription not in effect, where the key's authority refuses it, and the call goes on", async () => {
      const w = worker()
      w.state.refuse = true
      const { broadcast, inEffect } = brought(w)
      await inEffect
      expect((await broadcast.closed)?.cause).toMatchObject({ message: REFUSAL })
    })
  })

  // Its publishes reach this Durable Object only where another one's publish finds its presence at the key's authority.
  it("a subscriber's `ready` resolves once the key's authority stored its Durable Object's presence", async () => {
    const { state, inObject, present } = worker()
    const stored = Promise.withResolvers<void>()
    state.held = stored.promise
    const remove = inObject(() => Broadcast.subscribe('room:test', () => {}))
    let ready = false
    void remove.opened.then(() => (ready = true))
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(ready).toBe(false)
    stored.resolve()
    await vi.waitFor(() => expect(ready).toBe(true))
    expect(present('room:test').map(({ member }) => member)).toEqual(['telefunc-shard-weur-0'])
    remove()
  })

  it("a subscriber's presence is renewed every 30 s and stays at the key's authority for as long as it is subscribed", async () => {
    vi.useFakeTimers()
    const { inObject, present, presences } = worker()
    const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
    await vi.advanceTimersByTimeAsync(0)
    await subscriber.opened
    await vi.advanceTimersByTimeAsync(300_000)
    expect({
      present: present('room:test').map(({ member }) => member),
      renewals: presences.filter((call) => call.op === 'renew').length,
    }).toEqual({ present: ['telefunc-shard-weur-0'], renewals: 10 })
    subscriber()
  })

  // A private message's sender learns that it was lost where a Durable Object it went to had no receiver for it.
  describe('a delivery whose sender is owed every receiver', () => {
    const route: BroadcastRoute = { key: 'room:lane', kind: 'text' }
    const [first, second] = ['telefunc-shard-weur-0', 'telefunc-shard-weur-1']

    it('to a Durable Object that has no receiver for its route rejects', async () => {
      const { forward } = worker()
      await expect(forward([route], [first], true)).rejects.toThrow('lost to 1/1')
    })

    it('to two Durable Objects rejects where one has no receiver, though the other took it', async () => {
      const { forward, sessions } = worker()
      const taken: unknown[] = []
      sessions.first.broadcast.subscribeLocal(route, { deliver: (payload) => void taken.push(payload) })
      await expect(forward([route], [first, second], true)).rejects.toThrow('lost to 1/2')
      expect(taken).toEqual(['frame'])
    })

    it('counts a forwarded delivery as taken after the authority confirms its receiver was released', async () => {
      const { forward, present, sessions, state } = worker()
      const member = sessions.first.broadcast
      const received = vi.fn()
      const receiver = { deliver: received }
      const attempt = member.openSubscription(route, receiver)
      const ready = Promise.withResolvers<void>()
      attempt.onStateChange((state) => {
        if (state === 'ready') ready.resolve()
      })
      await ready.promise

      const release = member.subscribeLocal(route, receiver)
      const forwarded = Promise.withResolvers<void>()
      const deliver = Promise.withResolvers<void>()
      state.waitForDelivery = () => {
        forwarded.resolve()
        return deliver.promise
      }

      const delivery = forward([route], [first], true)
      await forwarded.promise
      release()
      await attempt.unsubscribe()
      expect(present(route.key)).toEqual([])
      deliver.resolve()
      await expect(delivery).resolves.toBeUndefined()
      expect(received).not.toHaveBeenCalled()

      member.subscribeLocal(route, receiver)
      release()
      await expect(forward([route], [first], true)).resolves.toBeUndefined()
      expect(received).toHaveBeenCalledOnce()
    })

    it('forgets a thousand retired receivers after a lease without scheduling any timers', () => {
      vi.useFakeTimers()
      const member = worker().sessions.first.broadcast
      const delivery = { routes: [route], payload: 'frame', owed: true as const, info: { seq: 1, timestamp: 0 } }
      member.subscribeLocal(route, { deliver() {} })()
      for (let index = 1; index < 1_000; index++) {
        member.subscribeLocal({ key: String(index), kind: 'text' }, { deliver() {} })()
      }
      expect(vi.getTimerCount()).toBe(0)
      vi.advanceTimersByTime(LEASE_TTL_MS - 1)
      expect(member.deliver(delivery)).toBe(0)
      expect(member['localReceivers'].size).toBe(1_000)
      vi.advanceTimersByTime(1)
      expect(member.deliver(delivery)).toBe(1)
      expect(member['localReceivers'].size).toBe(0)
    })

    it('that is a publish, owed no receiver, resolves where a Durable Object has none', async () => {
      const { forward } = worker()
      await expect(forward([route], [first], false)).resolves.toBeUndefined()
    })
  })

  // A page that subscribes and then announces itself, as a chat's "joined", hears its own announcement.
  it('a publish the Durable Object makes right after it subscribes reaches the authority after its presence', async () => {
    const { inObject } = worker()
    const heard: string[] = []
    const subscriber = inObject(() => {
      const subscriber = Broadcast.subscribe<string>('room:test', (text) => heard.push(text))
      void Broadcast.publish('room:test', 'joined')
      return subscriber
    })
    await subscriber.opened
    await vi.waitFor(() => expect(heard).toEqual(['joined']))
    subscriber()
  })

  // The second publish is made at each turn while the first is on its way out behind the presence write.
  it('two publishes the Durable Object makes while its subscription waits for its grant reach the authority in call order', async () => {
    const receipts: number[][] = []
    for (let turns = 0; turns < 10; turns++) {
      const { state, inObject } = worker()
      const grant = Promise.withResolvers<void>()
      state.grantHeld = grant.promise
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const first = inObject(() => Broadcast.publish('room:test', 'first'))
      grant.resolve()
      await flushMicrotasks(turns)
      const second = inObject(() => Broadcast.publish('room:test', 'second'))
      receipts.push((await Promise.all([first, second])).map(({ seq }) => seq))
      subscriber()
      disposeBackend()
    }
    expect(receipts).toEqual(Array.from({ length: 10 }, () => [1, 2]))
  })

  // C's publish must wait for C's presence renewal before its link opens, so it is the one past its share.
  it("a publish waiting for its key's presence renewal is refused past the outgoing budget, not another key's earlier publish", async () => {
    vi.useFakeTimers()
    const { state, inObject, sessions } = worker()
    const subscribers = [
      inObject(() => Broadcast.subscribe('C', () => {})),
      ...['A', 'B'].map((key) => inObject(() => Broadcast.subscribeBinary(key, () => {}), sessions.second)),
    ]
    await vi.advanceTimersByTimeAsync(0)
    await Promise.all(subscribers.map(({ opened }) => opened))
    const answers = Promise.withResolvers<void>()
    state.held = answers.promise
    state.waitForDelivery = () => answers.promise
    await vi.advanceTimersByTimeAsync(30_000)
    const refused: string[] = []
    const publish = (key: string, mib: number) =>
      Promise.resolve(inObject(() => Broadcast.publishBinary(key, new Uint8Array(mib * 1024 * 1024)))).catch(() => {
        refused.push(key)
      })
    const publishes = [publish('A', 8), publish('A', 12), publish('B', 9), publish('B', 11), publish('C', 11)]
    await vi.advanceTimersByTimeAsync(5)
    answers.resolve()
    await vi.advanceTimersByTimeAsync(10)
    await Promise.all(publishes)
    expect(refused).toEqual(['C'])
    for (const unsubscribe of subscribers) unsubscribe()
  })

  // The two text updates wait 20 ms behind the grant, well within the 50 ms a lossy frame may wait before it is
  // coalesced, while the first binary update, which waited 80 ms, gives way to the second.
  it('two lossy publishes the Durable Object makes while its subscription waits for its grant both reach a subscriber', async () => {
    vi.useFakeTimers()
    const { state, inObject, sessions } = worker()
    const heard: string[] = []
    const remote = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)), sessions.second)
    await vi.advanceTimersByTimeAsync(0)
    await remote.opened
    state.grantHeld = new Promise((resolve) => setTimeout(resolve, 80))
    const local = inObject(() => Broadcast.subscribe('room:test', () => {}))
    const binary = () => inObject(() => Broadcast.publishBinary('room:test', Uint8Array.of(5), { lossy: true }))
    const first = binary()
    await vi.advanceTimersByTimeAsync(60)
    const texts = ['a', 'b'].map((text) => inObject(() => Broadcast.publish('room:test', text, { lossy: true })))
    const publishes = [first, ...texts, binary()]
    await vi.advanceTimersByTimeAsync(21)
    const receipts = await Promise.all(publishes)
    await local.opened
    expect({ heard, seqs: receipts.map(({ seq }) => seq) }).toEqual({ heard: ['a', 'b'], seqs: [3, 1, 2, 3] })
    local()
    remote()
  })

  // `a` and `b` wait 80 ms behind the grant, past the 50 ms a lossy frame may wait, and `c` and `d` 20 ms.
  it('two lossy publishes the Durable Object makes before a reliable one coalesce once they waited 50 ms for its grant, and two after it that waited less both reach a subscriber', async () => {
    vi.useFakeTimers()
    const { state, inObject, sessions } = worker()
    const heard: string[] = []
    const remote = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)), sessions.second)
    await vi.advanceTimersByTimeAsync(0)
    await remote.opened
    state.grantHeld = new Promise((resolve) => setTimeout(resolve, 80))
    const local = inObject(() => Broadcast.subscribe('room:test', () => {}))
    const lossy = (text: string) => inObject(() => Broadcast.publish('room:test', text, { lossy: true }))
    const older = [lossy('a'), lossy('b'), inObject(() => Broadcast.publish('room:test', 'R'))]
    await vi.advanceTimersByTimeAsync(60)
    const later = [lossy('c'), lossy('d')]
    await vi.advanceTimersByTimeAsync(21)
    const receipts = await Promise.all([...older, ...later])
    await local.opened
    expect({ heard, seqs: receipts.map(({ seq }) => seq) }).toEqual({
      heard: ['b', 'R', 'c', 'd'],
      seqs: [1, 1, 2, 3, 4],
    })
    local()
    remote()
  })

  // Two 540 KiB frames don't fit the link's window together: 2 waits behind 1, which left at 40 ms, for 1's answer at
  // 60 ms, and has waited 28 ms, within the 50 ms grace, when 3 joins it.
  it('keeps a short binary burst when its first publish has left the queue', async () => {
    vi.useFakeTimers()
    const { state, inObject } = worker()
    const publish = CloudflareBroadcast.prototype.publishToSubscribers
    vi.spyOn(CloudflareBroadcast.prototype, 'publishToSubscribers').mockImplementationOnce(async function (
      this: CloudflareBroadcast,
      ...args
    ) {
      const answer = await publish.apply(this, args)
      await new Promise((resolve) => setTimeout(resolve, 20))
      return answer
    })
    state.grantHeld = new Promise((resolve) => setTimeout(resolve, 40))
    const local = inObject(() => Broadcast.subscribeBinary('room:test', () => {}))
    const send = () => inObject(() => Broadcast.publishBinary('room:test', new Uint8Array(540 * 1024), { lossy: true }))
    const first = send()
    await vi.advanceTimersByTimeAsync(28)
    const second = send()
    await vi.advanceTimersByTimeAsync(28)
    const third = send()
    await vi.advanceTimersByTimeAsync(5)
    const receipts = await Promise.all([first, second, third])
    await local.opened
    local()
    expect(receipts.map(({ seq }) => seq)).toEqual([1, 2, 3])
  })

  it("a subscriber's `ready`, whose first presence write waits behind a publish the key's authority never answers, settles within 10 s", async () => {
    vi.useFakeTimers()
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const { state, inObject } = worker()
    vi.spyOn(CloudflareBroadcast.prototype, 'publishToSubscribers').mockReturnValue(new Promise(() => {}))
    void Promise.resolve(inObject(() => Broadcast.publish('room:test', 'hello'))).catch(() => {})
    // The presence write fails as one Cloudflare says to retry: the stub it went through may be broken.
    state.fail = Object.assign(new Error('reset'), { retryable: true })
    state.failOnly = 'hold'
    const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
    const ready = outcome(subscriber.opened)
    await vi.advanceTimersByTimeAsync(0)
    state.fail = undefined
    await vi.advanceTimersByTimeAsync(10_000)
    expect(await Promise.race([ready, 'pending'])).toBe('reset')
    subscriber()
  })

  // A key's text and binary routes share its authority, which issues a grant in a round trip of its own.
  it("a Durable Object's text and binary subscriptions to one key, made at once, wait for one grant", async () => {
    const { grants, presences, inObject } = worker()
    const [text, binary] = inObject(() => [
      Broadcast.subscribe('room:test', () => {}),
      Broadcast.subscribeBinary('room:test', () => {}),
    ])
    await Promise.all([text.opened, binary.opened])
    expect({ grants: grants.asked, holds: presences.filter(({ op }) => op === 'hold').length }).toEqual({
      grants: 1,
      holds: 2,
    })
    text()
    binary()
  })

  // A presence the authority refuses to store is a subscription that failed, as a refused one is on any other backend.
  describe("where the key's authority refuses the presence write", () => {
    it("a subscriber's `ready` rejects with the authority's error, the subscriber is removed, and a later one of the same Durable Object registers again", async () => {
      vi.useFakeTimers()
      const { state, presences, inObject, present } = worker()
      state.refuse = true
      const first = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const firstOpened = outcome(first.opened)
      await vi.advanceTimersByTimeAsync(0)
      expect(await firstOpened).toBe(REFUSAL)
      // Each refused first write is released after, which the authority refuses too until it takes it.
      const holds = () => presences.filter(({ op }) => op === 'hold')
      expect(holds()).toHaveLength(1)
      const second = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const secondOpened = outcome(second.opened)
      await vi.advanceTimersByTimeAsync(0)
      expect(await secondOpened).toBe(REFUSAL)
      expect(holds()).toHaveLength(2)
      first()
      second()
      state.refuse = false
      const third = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const thirdOpened = outcome(third.opened)
      await vi.advanceTimersByTimeAsync(0)
      expect(await thirdOpened).toBe('resolved')
      third()
      // Each release is made again until the authority takes it, at most 5 s after the last: none goes on past this row.
      await vi.advanceTimersByTimeAsync(5_000)
      const calls = presences.length
      await vi.advanceTimersByTimeAsync(5_000)
      expect({ present: present('room:test'), callsSince: presences.length - calls }).toEqual({
        present: [],
        callsSince: 0,
      })
    })

    // Cloudflare marks a transient failure `.retryable`, and one it says not to retry `.overloaded`. Neither appeared on
    // any error local workerd raised, so these errors are made here.
    const transient = (overloaded: boolean, message = 'Durable Object is overloaded or reset') =>
      Object.assign(new Error(message), { retryable: true, overloaded })

    /** What the subscriber's `ready` settled with (`'resolved'`, the cause of its rejection, or `'pending'`), when each
     *  presence write reached the authority in ms after it subscribed, and the bugs reported, `ms` after it subscribed:
     *  the n-th write fails with `failures[n]`, while one is left, and the subscriber is removed at `removeAt`. */
    async function firstRegistration(failures: Error[], { ms = 2_000, random = 1, removeAt = Infinity } = {}) {
      vi.useFakeTimers()
      vi.spyOn(Math, 'random').mockReturnValue(random)
      vi.spyOn(console, 'error').mockImplementation(() => {})
      bugs.length = 0
      // A test may make more than one.
      disposeBackend()
      const { state, presences, inObject } = worker()
      const startedAt = Date.now()
      const writtenAt: number[] = []
      // A first write that failed is released after; only the first writes count here.
      const holds = () => presences.filter(({ op }) => op === 'hold')
      const written = () => {
        while (writtenAt.length < holds().length) writtenAt.push(Date.now() - startedAt)
        state.fail = failures[holds().length]
      }
      state.fail = failures[0]
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      // Its first write goes once the authority granted its Durable Object, in this millisecond.
      await vi.advanceTimersByTimeAsync(0)
      written()
      let ready: unknown = 'pending'
      subscriber.opened.then(
        () => (ready = 'resolved'),
        (err: unknown) => (ready = err instanceof Error ? err.cause : err),
      )
      for (let elapsed = 1; elapsed <= ms; elapsed++) {
        await vi.advanceTimersByTimeAsync(1)
        written()
        if (elapsed === removeAt) subscriber()
      }
      if (removeAt === Infinity) subscriber()
      return { ready, writtenAt, bugs: [...bugs] }
    }

    it("a first presence write that fails as retryable twice is written again after the waits the backoff draws, and the subscriber's `ready` resolves once it is stored", async () => {
      const failures = [transient(false, 'first'), transient(false, 'second')]
      expect({
        1: await firstRegistration(failures, { random: 1 }),
        0.5: await firstRegistration(failures, { random: 0.5 }),
      }).toEqual({
        1: { ready: 'resolved', writtenAt: [0, 100, 300], bugs: [] },
        0.5: { ready: 'resolved', writtenAt: [0, 50, 150], bugs: [] },
      })
    })

    it("a first presence write that fails as retryable 3 times rejects the subscriber's `ready` with the last error, reports it once, and is not written again", async () => {
      const last = transient(false, 'third')
      const { ready, writtenAt, bugs } = await firstRegistration([
        transient(false, 'first'),
        transient(false, 'second'),
        last,
      ])
      expect(writtenAt).toEqual([0, 100, 300])
      expect(ready).toBe(last)
      expect(bugs.map((bug) => (bug instanceof Error ? bug.cause : bug))).toEqual([last])
      expect(bugs.map((bug) => bug instanceof Error && bug.cause === last)).toEqual([true])
    })

    it("a first presence write that fails as overloaded, at once or once written again, rejects the subscriber's `ready` with that error, and is not written again", async () => {
      const overloaded = transient(true, 'overloaded')
      const atOnce = await firstRegistration([overloaded])
      const writtenAgain = await firstRegistration([transient(false), overloaded])
      expect({ atOnce: atOnce.writtenAt, writtenAgain: writtenAgain.writtenAt }).toEqual({
        atOnce: [0],
        writtenAgain: [0, 100],
      })
      expect([atOnce.ready, writtenAgain.ready]).toEqual([overloaded, overloaded])
      expect([atOnce.ready === overloaded, writtenAgain.ready === overloaded]).toEqual([true, true])
      expect([atOnce.bugs.length, writtenAgain.bugs.length]).toEqual([1, 1])
    })

    // The runtime retries a call itself for up to 10 s; a failure that reaches the code that late isn't made again.
    it("a first presence write that fails as retryable 10 seconds in rejects the subscriber's `ready` with that error, and is not written again", async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, presences, inObject } = worker()
      const failed = transient(false)
      state.held = new Promise((resolve) => setTimeout(resolve, 9_999))
      state.fail = failed
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      let ready: unknown = 'pending'
      subscriber.opened.catch((err: unknown) => (ready = err instanceof Error ? err.cause : err))
      // Its first write goes once the authority granted its Durable Object.
      await vi.advanceTimersByTimeAsync(0)
      state.held = undefined
      await vi.advanceTimersByTimeAsync(12_000)
      expect(presences.filter(({ op }) => op === 'hold')).toHaveLength(1)
      expect(ready).toBe(failed)
      subscriber()
    })

    it('a subscriber removed while its retryable first presence write waits 50 ms to be written again is not written again', async () => {
      const waiting = await firstRegistration([transient(false)], { ms: 60, random: 0.5 })
      const removed = await firstRegistration([transient(false)], { random: 0.5, removeAt: 25 })
      expect({ waiting: waiting.writtenAt, removed: removed.writtenAt }).toEqual({ waiting: [0, 50], removed: [0] })
    })

    // A refresh that fails loses the subscription for a while, whatever the failure: the next one that succeeds restores it.
    it('a subscriber whose presence refresh fails hears what another Durable Object publishes once a later refresh succeeds', async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject, sessions } = worker()
      const heard: string[] = []
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      state.refuse = true
      await vi.advanceTimersByTimeAsync(30_000)
      state.refuse = false
      await vi.advanceTimersByTimeAsync(30_000)
      await inObject(() => Broadcast.publish('room:test', 'after'), sessions.second)
      await vi.advanceTimersByTimeAsync(0)
      expect(heard).toEqual(['after'])
      subscriber()
    })

    // A publish the authority answered overloaded pauses this Durable Object's calls to it for 10 s.
    const overloadedPublish = async (inObject: <T>(run: () => T) => T) => {
      vi.spyOn(CloudflareBroadcast.prototype, 'publishToSubscribers').mockRejectedValueOnce(transient(true))
      await Promise.resolve(inObject(() => Broadcast.publish('room:test', 'hello'))).catch(() => {})
    }

    it('a held presence whose refresh falls in a pause a publish answered overloaded caused is not reported lost, is tried no more while the pause lasts, and is refreshed once it ends', async () => {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const lost = () => reported.mock.calls.filter(([error]) => String(error).includes('presence for')).length
      const { inObject, present, presences, sessions } = worker()
      // This Durable Object's calls, which are all a spy on the prototype counts only while no other row's go on.
      const tried = vi.spyOn(sessions.first.broadcast.links, 'call')
      const renewals = () => presences.filter((call) => call.op === 'renew').length
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      await vi.advanceTimersByTimeAsync(29_000)
      await overloadedPublish(inObject)
      const before = tried.mock.calls.length
      await vi.advanceTimersByTimeAsync(9_500)
      expect({
        present: present('room:test').length,
        lost: lost(),
        renewals: renewals(),
        tries: tried.mock.calls.length - before,
      }).toEqual({ present: 1, lost: 0, renewals: 0, tries: 1 })
      await vi.advanceTimersByTimeAsync(2_500)
      expect({ present: present('room:test').length, lost: lost(), renewals: renewals() }).toEqual({
        present: 1,
        lost: 0,
        renewals: 1,
      })
      subscriber()
    })

    it('a held presence whose refreshes the pause keeps from being sent for longer than its 90 s is reported lost, and recorded again once the authority takes calls', async () => {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const lost = () => reported.mock.calls.filter(([error]) => String(error).includes('presence for')).length
      const { inObject, present, presences } = worker()
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      // A publish answered overloaded every 9 s keeps the authority paused from 25 s to 107 s.
      await vi.advanceTimersByTimeAsync(25_000)
      for (let at = 25_000; at < 100_000; at += 9_000) {
        await overloadedPublish(inObject)
        await vi.advanceTimersByTimeAsync(9_000)
      }
      expect({ lost: lost(), renewals: presences.filter((call) => call.op === 'renew').length }).toEqual({
        lost: 1,
        renewals: 0,
      })
      await vi.advanceTimersByTimeAsync(60_000)
      expect(present('room:test').map(({ member }) => member)).toEqual(['telefunc-shard-weur-0'])
      subscriber()
    })

    it('a held presence whose first write was answered 8 s after it went out is reported lost once 90 s have passed since it went out, while the pause keeps its refreshes from being sent', async () => {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const lost = () => reported.mock.calls.filter(([error]) => String(error).includes('presence for')).length
      const { inObject, presences, state } = worker()
      state.held = new Promise((resolve) => setTimeout(resolve, 8_000))
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(8_000)
      await subscriber.opened
      // A publish answered overloaded every 9 s keeps the authority paused from 21 s to 103 s, and the refresh due at
      // 38 s is tried at each pause's end: 40 s, 49 s, and so on to 94 s.
      await vi.advanceTimersByTimeAsync(13_000)
      for (let at = 21_000; at < 95_000; at += 9_000) {
        await overloadedPublish(inObject)
        await vi.advanceTimersByTimeAsync(Math.min(9_000, 95_000 - at))
      }
      expect({ lost: lost(), renewals: presences.filter((call) => call.op === 'renew').length }).toEqual({
        lost: 1,
        renewals: 0,
      })
      subscriber()
    })

    it('a held presence whose refresh waits for a pause is refreshed no more, and leaves no timer, once its last subscriber left', async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { inObject, presences } = worker()
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      await vi.advanceTimersByTimeAsync(29_000)
      await overloadedPublish(inObject)
      await vi.advanceTimersByTimeAsync(2_000)
      subscriber()
      await vi.advanceTimersByTimeAsync(20_000)
      expect({
        renewals: presences.filter((call) => call.op === 'renew').length,
        timers: vi.getTimerCount(),
      }).toEqual({ renewals: 0, timers: 0 })
    })

    it("a first presence write the key's authority never answers rejects the subscriber's `ready` within 10 s", async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject } = worker()
      state.held = new Promise<void>(() => {})
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      let ready = 'pending'
      subscriber.opened.then(
        () => (ready = 'resolved'),
        () => (ready = 'rejected'),
      )
      await vi.advanceTimersByTimeAsync(0)
      state.held = undefined
      await vi.advanceTimersByTimeAsync(10_000)
      expect(ready).toBe('rejected')
      subscriber()
    })

    it('a presence that lapsed is reported lost once, however many refreshes the authority tells of it before it is recorded again', async () => {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const lost = () => reported.mock.calls.filter(([text]) => String(text).startsWith('Broadcast delivery of')).length
      const { state, inObject, present } = worker()
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      // Its refreshes fail past the presence's 90 s.
      state.fail = new Error('reset')
      await vi.advanceTimersByTimeAsync(90_000)
      expect([present('room:test'), lost()]).toEqual([[], 0])
      // The next refresh is told of the lapse; recording the presence again fails twice, then succeeds.
      state.failOnly = 'hold'
      await vi.advanceTimersByTimeAsync(60_000)
      expect([present('room:test'), lost()]).toEqual([[], 1])
      state.fail = undefined
      await vi.advanceTimersByTimeAsync(30_000)
      expect([present('room:test').map(({ member }) => member), lost()]).toEqual([['telefunc-shard-weur-0'], 1])
      subscriber()
    })

    it('a presence write that throws at once fails as a refused one: `ready` rejects with its error, and a publish goes on', async () => {
      const { state, inObject } = worker()
      state.throwAtOnce = new Error('RPC invocation failed')
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      expect(await outcome(subscriber.opened)).toBe('RPC invocation failed')
      const publish = Promise.resolve(inObject(() => Broadcast.publish('room:test', 'hello')))
      const published = await raceTimeout(
        publish.then(() => 'published'),
        1_000,
        () => 'held',
      )
      expect(published).toBe('published')
      subscriber()
    })

    // A withdrawal that fails lapses with the presence's time to live; its error is logged, not thrown at the subscriber.
    it('a presence delete that throws at once is warned of as a refused one', async () => {
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject } = worker()
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await subscriber.opened
      state.throwAtOnce = new Error('RPC invocation failed')
      subscriber()
      await vi.waitFor(() =>
        expect(
          logged.mock.calls.some(([error]) => error instanceof Error && error.message.includes('RPC invocation')),
        ).toBe(true),
      )
    })

    // The authority applies a refresh it answers late before a withdrawal asked of it meanwhile, as one stub carries both.
    for (const comesBack of [false, true]) {
      it(`a refresh the key's authority acknowledges after the Durable Object's last subscriber left${comesBack ? ', and a new one came' : ''} ${comesBack ? 'keeps' : 'leaves no'} presence`, async () => {
        vi.useFakeTimers()
        const { state, inObject, present } = worker()
        const left = inObject(() => Broadcast.subscribe('room:test', () => {}))
        await vi.advanceTimersByTimeAsync(0)
        await left.opened
        const written = present('room:test').map(({ member }) => member)
        const acknowledge = Promise.withResolvers<void>()
        state.held = acknowledge.promise
        await vi.advanceTimersByTimeAsync(30_000)
        state.held = undefined
        left()
        const back = comesBack ? inObject(() => Broadcast.subscribe('room:test', () => {})) : undefined
        acknowledge.resolve()
        await vi.advanceTimersByTimeAsync(0)
        await back?.opened
        expect(present('room:test').map(({ member }) => member)).toEqual(comesBack ? written : [])
        back?.()
      })
    }

    it('whose publish right after it subscribed, 100 s after its last subscriber left and another Durable Object subscribed, reaches its presence', async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { inObject, sessions } = worker()
      const first = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await first.opened
      first()
      await vi.advanceTimersByTimeAsync(100_000)
      // Another Durable Object subscribes. The first one's grant ended 90 s after it left, and it asks for another.
      const other = inObject(() => Broadcast.subscribe('room:test', () => {}), sessions.second)
      await vi.advanceTimersByTimeAsync(0)
      await other.opened
      const heard: string[] = []
      const back = inObject(() => {
        const back = Broadcast.subscribe<string>('room:test', (text) => heard.push(text))
        void Broadcast.publish('room:test', 'joined')
        return back
      })
      for (let turn = 0; turn < 5; turn++) await vi.advanceTimersByTimeAsync(0)
      await back.opened
      for (let turn = 0; turn < 5; turn++) await vi.advanceTimersByTimeAsync(0)
      expect(heard).toEqual(['joined'])
      back()
      other()
    })

    it('whose refresh is answered lapsed after the last subscriber left stores no presence', async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject, present } = worker()
      const left = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await left.opened
      // Its refreshes fail past the presence's 90 s.
      state.fail = new Error('reset')
      await vi.advanceTimersByTimeAsync(90_000)
      state.fail = undefined
      // The next refresh reaches the authority; its answer comes after the last subscriber left.
      const answer = Promise.withResolvers<void>()
      state.held = answer.promise
      await vi.advanceTimersByTimeAsync(30_000)
      state.held = undefined
      left()
      await vi.advanceTimersByTimeAsync(0)
      answer.resolve()
      await vi.advanceTimersByTimeAsync(0)
      await vi.advanceTimersByTimeAsync(0)
      expect(present('room:test').map(({ member }) => member)).toEqual([])
    })

    // A Durable Object subscribes again while the withdrawal of its presence is on its way: that of its release, or the
    // one after a refresh the authority answered once it had left. Its one stub to the authority carries the withdrawal
    // ahead of the new registration (Links), so the authority applies them in that order.
    for (const withdrawing of ['its release', 'a late refresh'] as const) {
      it(`a Durable Object that subscribes again while the withdrawal after ${withdrawing} is under way keeps its presence`, async () => {
        vi.useFakeTimers()
        const { state, inObject, present, presences } = worker()
        const left = inObject(() => Broadcast.subscribe('room:test', () => {}))
        await vi.advanceTimersByTimeAsync(0)
        await left.opened
        const written = present('room:test').map(({ member }) => member)
        const answer = Promise.withResolvers<void>()
        state.held = answer.promise
        if (withdrawing === 'a late refresh') await vi.advanceTimersByTimeAsync(30_000)
        left()
        await vi.advanceTimersByTimeAsync(0)
        state.held = undefined
        const back = inObject(() => Broadcast.subscribe('room:test', () => {}))
        answer.resolve()
        await vi.advanceTimersByTimeAsync(0)
        await back.opened
        expect({
          asked: presences.map(({ op }) => (op === 'release' ? 'withdraw' : 'record')).slice(-2),
          present: present('room:test').map(({ member }) => member),
        }).toEqual({ asked: ['withdraw', 'record'], present: written })
        back()
      })
    }

    it("a broadcast that subscribes closes with the authority's error", async () => {
      const { state, inObject } = worker()
      state.refuse = true
      const room = inObject(() => {
        const broadcast = new ServerBroadcast<string>({ key: 'room:test:refused' })
        broadcast.subscribe(() => {})
        return broadcast
      })
      expect((await room.closed)?.cause).toMatchObject({ message: REFUSAL })
    })

    // A removed subscriber's `opened` keeps what its subscription's start came to.
    it("a static subscriber's remover keeps the authority's first refusal in its `opened` once it is removed", async () => {
      const { state, inObject } = worker()
      state.refuse = true
      const remove = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await new Promise((resolve) => setTimeout(resolve, 0))
      remove()
      state.refuse = false
      expect(await outcome(remove.opened)).toBe(REFUSAL)
    })
  })

  it('records what a call subscribes after an `await` under the Durable Object that received that call', async () => {
    const w = worker()
    const deliveredIn: string[] = []
    const subscribingTelefunction = async (name: string, resumeAfter: Promise<void>) => {
      await resumeAfter
      const channel = new ServerBroadcast<string>({ key: 'room:test:call' })
      const subscribed = channel.subscribe(() => deliveredIn.push(`${name}'s listener in ${w.delivering.in}`))
      await subscribed.opened
      return channel
    }
    const secondCallStart = Promise.withResolvers<void>()
    // The first call resumes only after the second one ran, so each subscribes while the other's call is under way.
    const firstCall = w.inObject(
      () => subscribingTelefunction('telefunc-shard-weur-1', secondCallStart.promise),
      w.session('telefunc-shard-weur-1'),
    )
    const secondCall = w.inObject(() => {
      secondCallStart.resolve()
      return subscribingTelefunction('telefunc-shard-weur-2', Promise.resolve())
    }, w.session('telefunc-shard-weur-2'))
    const channels = await Promise.all([firstCall, secondCall])
    await channels[0].publish('hello')

    expect({ deliveredIn: deliveredIn.sort(), members: w.presences.map(({ member }) => member).sort() }).toEqual({
      deliveredIn: [
        "telefunc-shard-weur-1's listener in telefunc-shard-weur-1",
        "telefunc-shard-weur-2's listener in telefunc-shard-weur-2",
      ],
      members: ['telefunc-shard-weur-1', 'telefunc-shard-weur-2'],
    })
    for (const channel of channels) channel.abort()
  })

  it('records what a listener subscribes while a publish is delivered under the Durable Object it runs in', async () => {
    const w = worker()
    const deliveredIn: Array<string | null> = []
    const joined = new ServerBroadcast<string>({ key: 'room:test:joined' })
    const joining = Promise.withResolvers<Promise<void>>()
    const join = w.inObject(
      () =>
        new ServerBroadcast<string>({ key: 'room:test:join' }).subscribe(() =>
          joining.resolve(joined.subscribe(() => deliveredIn.push(w.delivering.in)).opened),
        ),
      w.session('telefunc-shard-weur-1'),
    )
    await join.opened
    await Broadcast.publish('room:test:join', 'join')
    await await joining.promise
    await joined.publish('hello')

    expect(deliveredIn).toEqual(['telefunc-shard-weur-1'])
    joined.abort()
  })

  it('a subscriber with no page, outside the code of any Durable Object, throws an error that says where to subscribe', () => {
    worker()
    expect(() => Broadcast.subscribe('room:test', () => {})).toThrow(
      'subscribe from a telefunction or a channel handler, not from outside a request',
    )
  })
})

describe("a Durable Object's delivery to a receiver that throws, ahead of another route's receiver", () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('is reported, and the route after it and the deliveries after it still arrive', () => {
    const reports: unknown[] = []
    vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(error))
    const broadcast = createBroadcast()
    const member = broadcast.member('telefunc-shard-weur-0', broadcast.links())
    const throwing: BroadcastRoute = { key: 'room:throwing', kind: 'text' }
    const healthyRoute: BroadcastRoute = { key: 'room:healthy', kind: 'text' }
    const thrower: unknown[] = []
    const healthy: unknown[] = []
    member.subscribeLocal(throwing, {
      deliver(payload) {
        thrower.push(payload)
        throw new Error('Test: a receiver throws')
      },
    })
    member.subscribeLocal(healthyRoute, { deliver: (payload) => void healthy.push(payload) })

    const missing = [1, 2].map((seq) =>
      member.deliver({
        routes: [throwing, healthyRoute],
        payload: `"${seq}"`,
        info: { seq, timestamp: 1 },
        owed: true,
      }),
    )

    expect({ missing, thrower, healthy }).toEqual({ missing: [0, 0], thrower: ['"1"', '"2"'], healthy: ['"1"', '"2"'] })
    expect(reports.map(String)).toEqual(['Error: Test: a receiver throws', 'Error: Test: a receiver throws'])
  })
})
