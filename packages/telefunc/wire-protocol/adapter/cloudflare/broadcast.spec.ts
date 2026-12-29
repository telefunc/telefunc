import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import {
  DEFAULT_BROADCAST_BUCKETS,
  assertLocationFallbackIsScaled,
  relayCount,
  resolveCloudflareLocationHint,
  readForwardedTarget,
  resolveSessionRoutingTarget,
} from './routing.js'
import {
  CloudflareBroadcast,
  OPENED_HEADER,
  SERVER_HELLO_HEADER,
  type AnsweredSocket,
  type CloudflareNamespace,
} from './CloudflareBroadcast.js'
import type { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'
import { ConnectedServers, SERVER_LEFT, type ServerHello, type ServerSocket } from './ConnectedServers.js'
import { KeptMessages, type Place } from './KeptMessages.js'
import { SERVERS_EXTENSION, type MissedAfter } from './ServerConnection.js'
import { SequenceBlocks } from './SequenceBlocks.js'
import { sessionOf } from './serverNames.js'
import type {
  BroadcastDelivery,
  BroadcastForwardRequest,
  BroadcastPublishRequest,
  ForwardLoss,
} from './linkProtocol.js'
import { LinkEnd } from './LinkEnd.js'
import { hasNodeSqlite, sqliteStorage } from '../../test/cloudflareSql.js'
import { cloudflareSession } from './session.js'
import { disposeBackend, installBackend } from '../../backend/install.js'
import type { BroadcastRoute, PublishResult } from '../../backend/driver.js'
import { Broadcast, ServerBroadcast } from '../../channel/server/ServerBroadcast.js'
import type { ChannelMux } from '../../channel/server/ChannelMux.js'
import { onBug } from '../../../node/server/runTelefunc/onBug.js'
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

/** A key's authority: its `seq`, the servers connected to it, and the messages it keeps. */
function createAuthority() {
  const storage = sqliteStorage()
  const host = { storage, acceptWebSocket() {}, getWebSockets: () => [] }
  const servers = new ConnectedServers(host, { hasScope: () => true, serverEnded() {} })
  const kept = new KeptMessages()
  const giveUp = (members: string[], place: Place | undefined) => servers.reconnect(members, place !== undefined)
  return { sequences: new SequenceBlocks(storage.sql), servers, kept, giveUp }
}
type Authority = ReturnType<typeof createAuthority>

/** Both ends of a server's WebSocket: a close at one is heard at the server's, once that accepted it. */
function socketPair(onServerClose: (socket: ServerSocket) => void = () => {}) {
  let attachment: unknown = null
  const listeners: (() => void)[] = []
  const accepted = Promise.withResolvers<void>()
  const ours: ServerSocket = {
    close: () => void accepted.promise.then(() => listeners.forEach((listener) => listener())),
    serializeAttachment: (value) => void (attachment = structuredClone(value)),
    deserializeAttachment: () => attachment,
  }
  const theirs: AnsweredSocket = {
    accept: () => accepted.resolve(),
    close: () => onServerClose(ours),
    addEventListener: (_type, listener) => void listeners.push(listener),
  }
  return { ours, theirs }
}

/** A session Durable Object connected to `authority` from `bucket`, taking the key's text. */
function connectServer({ servers }: Authority, member: string, bucket: string) {
  servers.open(socketPair().ours, { connection: `${member}.run.1`, bucket, extension: null, scope: 'text' }, 0)
}

/** What a server asks of the key's authority. */
type ServerCall =
  | { op: 'connect'; hello: ServerHello }
  | { op: 'take' | 'release'; connection: string; scopes: string[] }

/** What the call does at the key's authority, once it reaches it. */
type ApplyCall<Answer> = (authority: Authority) => Answer

async function flushMicrotasks(turns = 6): Promise<void> {
  for (let index = 0; index < turns; index++) {
    await Promise.resolve()
  }
}

/** The Telefunc Durable Object's namespace, by DO name: each Broadcast call goes to the handler `overrides` gives it, and
 *  is answered at once otherwise. `onServer` gets what a server's call does at the key's authority. */
function createBasicNamespace(
  overrides?: Partial<{
    onPublish: (id: { name: string }, request: BroadcastPublishRequest) => Promise<PublishResult>
    onForward: (id: { name: string }, request: BroadcastForwardRequest) => Promise<ForwardLoss | null>
    onDeliver: (id: { name: string }, delivery: BroadcastDelivery) => Promise<number>
    onServer: <Answer>(call: ServerCall, apply: ApplyCall<Answer>) => Promise<Answer>
    /** Which run of the Durable Objects it is: a link to an earlier one fails. */
    run: () => number
  }>,
): CloudflareNamespace {
  const named = (id: unknown): { name: string } => {
    if (typeof id !== 'string') throw new Error('The spec names each Durable Object by a string')
    return { name: id }
  }
  return {
    idFromName: (name: string) => name,
    idFromString: (id: string) => id,
    get(key: unknown) {
      const id = named(key)
      const serve = <Answer>(call: ServerCall, apply: ApplyCall<Answer>): Promise<Answer> => {
        if (overrides?.onServer === undefined) throw new Error("The spec's namespace takes no server")
        return overrides.onServer(call, apply)
      }
      const call = (extension: string, method: string, args: unknown[]): Promise<unknown> => {
        const [connection, scopes, after] = args as [string, string[], MissedAfter]
        if (extension !== SERVERS_EXTENSION) throw new Error("The spec's namespace serves no extension call")
        if (method === 'release') {
          return serve({ op: method, connection, scopes }, ({ servers }) => servers.release(connection, scopes))
        }
        return serve({ op: 'take', connection, scopes }, ({ servers, kept }) => {
          const refused = servers.take(connection, scopes)
          if (refused === null) return null
          return { ...kept.missed(after.places, servers.isMissing(connection, after.since)), refused }
        })
      }
      const run = overrides?.run ?? (() => 1)
      return {
        telefuncLink: () => {
          const opened = run()
          return Object.assign(
            new LinkEnd(async (frame) => {
              if (run() !== opened)
                throw new Error('The execution context which hosts this callback is no longer running.')
              switch (frame.kind) {
                case 'publish':
                  return overrides?.onPublish?.(id, frame.request) ?? { seq: 1, timestamp: Date.now() }
                case 'forward':
                  return overrides?.onForward?.(id, frame) ?? null
                case 'deliver':
                  return overrides?.onDeliver?.(id, frame.delivery) ?? 0
                case 'call':
                  return call(frame.extension, frame.method, frame.args)
              }
            }),
            { [Symbol.dispose]() {} },
          )
        },
        telefuncDurableObjectCall: call,
        async fetch(_url, { headers }) {
          const hello: ServerHello = JSON.parse(decodeURIComponent(headers[SERVER_HELLO_HEADER] ?? ''))
          return serve({ op: 'connect', hello }, ({ servers, kept }) => {
            const { ours, theirs } = socketPair((socket) => servers.closed(socket, SERVER_LEFT))
            servers.open(ours, hello, kept.place.at)
            const headers = new Headers({
              [OPENED_HEADER]: JSON.stringify({ place: kept.place, openedAt: Date.now() }),
            })
            return { status: 101, headers, webSocket: theirs }
          })
        },
      }
    },
  }
}

function createBroadcast(namespace = createBasicNamespace(), scale = 2): CloudflareBroadcast {
  return new CloudflareBroadcast({
    baseInstanceName: 'telefunc',
    scale,
    locationFallback: 'weur',
    getNamespace: () => namespace,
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
      createBasicNamespace({
        onDeliver(id) {
          deliveredTo.push(id.name)
          return Promise.resolve(0)
        },
      }),
    )

    await broadcast.forwardToBucket(broadcast.links(), {
      kind: 'forward',
      delivery: {
        routes: [{ key: 'room:test', kind: 'text' }],
        payload: '{"text":"hello"}',
        info: { seq: 1, timestamp: Date.now() },
      },
      members: ['telefunc-shard-weur-0', 'telefunc-shard-weur-1'],
    })

    expect(deliveredTo.sort()).toEqual(['telefunc-shard-weur-0', 'telefunc-shard-weur-1'])
  })
})

describe.runIf(hasNodeSqlite)("cloudflare broadcast through a key's authority", () => {
  it('authority forwards once to each populated bucket relay', async () => {
    const authority = createAuthority()
    const relays: string[] = []
    const broadcast: CloudflareBroadcast = createBroadcast(
      createBasicNamespace({
        onForward(id) {
          relays.push(id.name)
          return Promise.resolve(null)
        },
      }),
    )
    for (const bucket of ['weur', 'apac', 'eeur'] as const) {
      connectServer(authority, `telefunc-shard-${bucket}-0`, bucket)
    }
    await broadcast.publishToSubscribers(authority, broadcast.links(), {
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

  it('a member that unsubscribes disconnects a second later, so the next publish forwards to no relay', async () => {
    vi.useFakeTimers()
    onTestFinished(() => void vi.useRealTimers())
    const authority = createAuthority()
    const relays: string[] = []
    const broadcast = createBroadcast(
      createBasicNamespace({
        onForward(id) {
          relays.push(id.name)
          return Promise.resolve(null)
        },
        onServer: async (_call, apply) => apply(authority),
      }),
    )
    const member = broadcast.member('telefunc-shard-weur-0', broadcast.links())
    member.bucket = 'weur'
    member.url = 'https://telefunc.test/_telefunc'
    const attempt = member.openSubscription({ key: 'room:test', kind: 'text' }, { deliver() {} })
    const ready = Promise.withResolvers<void>()
    attempt.onStateChange((state) => {
      if (state === 'ready') ready.resolve()
    })
    await ready.promise
    const publish = (payload: string) => {
      const request: BroadcastPublishRequest = { key: 'room:test', kind: 'text', payload }
      return broadcast.publishToSubscribers(authority, broadcast.links(), request)
    }

    await publish('"first"')
    expect(relays).toEqual(['telefunc:broadcast:weur:0'])

    await attempt.unsubscribe()
    await vi.advanceTimersByTimeAsync(1_000)
    await publish('"second"')
    expect(relays).toEqual(['telefunc:broadcast:weur:0'])
  })

  describe('where a member Durable Object refuses a delivery its relay hands on', () => {
    function refusing() {
      vi.spyOn(console, 'error').mockImplementation(() => {})
      onTestFinished(() => void vi.restoreAllMocks())
      const authority = createAuthority()
      // As the member throws it: its link marks it remote, as Workers RPC marks an error
      // thrown across it.
      const refused = new Error('The member Durable Object refused the delivery')
      const broadcast: CloudflareBroadcast = createBroadcast(
        createBasicNamespace({
          onPublish: (_id, request) => broadcast.publishToSubscribers(authority, broadcast.links(), request),
          // An answer returned across Workers RPC is a copy: an error in it keeps its cause and loses its own properties.
          onForward: async (_id, request) =>
            structuredClone(await broadcast.forwardToBucket(broadcast.links(), request)),
          onDeliver: (id) => (id.name === 'telefunc-shard-weur-1' ? Promise.reject(refused) : Promise.resolve(0)),
        }),
      )
      connectServer(authority, 'telefunc-shard-weur-0', 'weur')
      connectServer(authority, 'telefunc-shard-weur-1', 'weur')
      return { authority, broadcast }
    }

    it("a delivery its sender is owed rejects with the member's error as cause", async () => {
      const { authority, broadcast } = refusing()
      const forwarding = broadcast
        .regions(broadcast.links(), () => {})
        .forward(
          'room:test',
          {
            routes: [{ key: 'room:test', kind: 'text' }],
            payload: '"hello"',
            info: { seq: 1, timestamp: 1 },
            owed: true,
          },
          authority.servers.takersOf(['text']),
        )
      await expect(forwarding).rejects.toMatchObject({
        message: "Cloudflare Broadcast delivery of 'room:test' lost to 1/2 Durable Objects",
        cause: { message: 'The member Durable Object refused the delivery', remote: true },
      })
    })

    it('a publish resolves, and the connection of that member alone is given up, so it connects again and gets it', async () => {
      const { authority, broadcast } = refusing()
      await broadcast.publish({ key: 'room:test', kind: 'text' }, '"hello"')
      expect(authority.servers.takersOf(['text']).map(({ member }) => member)).toEqual(['telefunc-shard-weur-0'])
    })
  })

  it('serializes authority dispatch without blocking later publishes on remote delivery completion', async () => {
    const authority = createAuthority()
    const relayPublishes: string[] = []
    const firstRemotePublish = Promise.withResolvers<ForwardLoss | null>()
    const broadcast = createBroadcast(
      createBasicNamespace({
        onForward(id, { delivery: { payload: text } }) {
          relayPublishes.push(`${id.name}:${text}`)
          if (id.name.includes(':broadcast:apac:') && text === '{"text":"first"}') return firstRemotePublish.promise
          return Promise.resolve(null)
        },
      }),
    )
    for (const bucket of ['weur', 'apac'] as const) {
      connectServer(authority, `telefunc-shard-${bucket}-0`, bucket)
    }
    const links = broadcast.links()
    const firstPublish = broadcast.publishToSubscribers(authority, links, {
      key: 'room:test',
      kind: 'text',
      payload: '{"text":"first"}',
    })
    await flushMicrotasks(8)
    const secondPublish = broadcast.publishToSubscribers(authority, links, {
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
    /** Forwards `x` deliveries through one relay link, the relay holding its answer to
     *  seq 2: what it took, in order. */
    async function forwardBehindHeld(
      send: (forward: (seq: number, kind: 'text' | 'binary', lossy: boolean) => unknown) => unknown[],
    ) {
      const reached = Promise.withResolvers<void>()
      const held = Promise.withResolvers<null>()
      const taken: string[] = []
      const broadcast = createBroadcast(
        createBasicNamespace({
          onForward(_id, { delivery: { payload, info } }) {
            let kind = 'binary'
            if (typeof payload === 'string') kind = 'text'
            taken.push(`${info.seq}:${kind}`)
            if (info.seq !== 2) return Promise.resolve(null)
            reached.resolve()
            return held.promise
          },
        }),
      )
      const regions = broadcast.regions(broadcast.links(), () => {})
      const forward = (seq: number, kind: 'text' | 'binary', lossy: boolean) => {
        let payload: BroadcastDelivery['payload']
        if (kind === 'text') payload = '"m"'
        else payload = new Uint8Array([seq])
        const delivery: BroadcastDelivery = {
          routes: [{ key: 'x', kind }],
          payload,
          info: { seq, timestamp: seq },
        }
        if (lossy) delivery.lossy = true
        return regions.forward('x', delivery, [{ member: 's', bucket: 'weur' }])
      }
      await forward(1, 'text', true)
      const second = forward(2, 'text', true)
      await reached.promise
      // Past the time an answer may take, the relay counts as behind.
      await new Promise((resolve) => setTimeout(resolve, 250))
      const rest = send(forward)
      // Past a blip, the waiting lossy frames of one route coalesce.
      await new Promise((resolve) => setTimeout(resolve, 60))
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
})

// What a subscriber's `ready` says: the REAL ServerBroadcast on the REAL
// CloudflareBroadcast, each session's member connecting to the key's authority, whose calls
// this test answers from a real one, refusing or holding them where a case asks.
describe.runIf(hasNodeSqlite)("a subscriber's `ready` on Cloudflare", () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    return disposeBackend()
  })

  /** A session's Durable Object. */
  type Session = { member: CloudflareBroadcastMember; mux: ChannelMux }

  const REFUSAL = 'connection refused: 429 Too Many Requests'

  /** A Worker whose sessions subscribe through its CloudflareBroadcast. The key's authority takes what reaches it unless
   *  `refuse` or `fail` is set, and a call then rejects with REFUSAL or with `fail`; `held`, where set when a server
   *  calls, holds that call's answer until it settles. While `loses` is set, its relays lose what they get, untold. */
  function worker(scale?: number) {
    const authority = createAuthority()
    const state: {
      refuse: boolean
      fail?: Error
      held?: Promise<void>
      waitForDelivery?: () => Promise<void>
      /** Why no publish reaches the authority. */
      away?: Error
      run: number
      loses: boolean
    } = { refuse: false, run: 1, loses: false }
    /** What the sessions asked of the authority. */
    const calls: ServerCall[] = []
    const outgoing = new Map<string, Links>()
    /** The Durable Object's one pool of outgoing links. */
    const linksOf = ({ name }: { name: string }) => getOrCreate(outgoing, name, () => broadcast.links())
    const namespace = createBasicNamespace({
      run: () => state.run,
      async onServer(call, apply) {
        const { refuse, held, fail } = state
        calls.push(call)
        if (refuse || fail !== undefined) {
          await held
          throw fail ?? new Error(REFUSAL)
        }
        // The authority applies the calls one stub carries in the order they come, whenever its answer reaches the member.
        const answer = apply(authority)
        await held
        return answer
      },
      async onPublish(id, request) {
        if (state.away !== undefined) throw state.away
        return await broadcast.publishToSubscribers(authority, linksOf(id), request)
      },
      async onForward(id, request) {
        if (state.loses) return null
        return await broadcast.forwardToBucket(linksOf(id), request)
      },
      // Each member Durable Object takes deliveries in its own session.
      async onDeliver(id, request) {
        if (state.waitForDelivery) await state.waitForDelivery()
        const session = byName.get(id.name)
        if (session === undefined) return 0
        delivering.in = id.name
        try {
          return session.mux.runInHost(() => session.member.deliver(request))
        } finally {
          delivering.in = null
        }
      },
    })
    const byName = new Map<string, Session>()
    /** The member Durable Object a delivery runs in now. */
    const delivering: { in: string | null } = { in: null }
    const broadcast = createBroadcast(namespace, scale)
    installBackend(() => broadcast, [crypto.randomUUID()])
    const session = (name: string): Session => {
      const member = broadcast.member(name, broadcast.links())
      member.bucket = 'weur'
      member.url = 'https://telefunc.test/_telefunc'
      const session = { member, mux: cloudflareSession(member) }
      byName.set(name, session)
      return session
    }
    const dropConnections = () =>
      authority.servers.reconnect(
        authority.servers.takersOf(['text']).map(({ member }) => member),
        false,
      )
    const sessions = { first: session('telefunc-shard-weur-0'), second: session('telefunc-shard-weur-1') }
    return {
      state,
      calls,
      connects: () => calls.filter(({ op }) => op === 'connect').length,
      /** The Durable Objects that take the key's text. */
      takers: () => authority.servers.takersOf(['text']).map(({ member }) => member),
      /** The authority's end of every connection is gone, as when its Durable Object is reset. */
      dropConnections,
      /** The key's Durable Object starts again, with nothing in its memory. */
      restart: () => {
        state.run++
        outgoing.clear()
        authority.kept = new KeptMessages()
        dropConnections()
      },
      inObject: <T>(run: () => T, session = sessions.first) => session.mux.runInHost(run),
      sessions,
      session,
      delivering,
      /** A sender's delivery of `routes` to the named member DOs, through the relays, as
       *  Room's fanout sends it. */
      forward: (routes: BroadcastRoute[], members: string[], owed: boolean) =>
        broadcast
          .regions(broadcast.links(), () => {})
          .forward(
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
      const { mux } = w.sessions.first
      const returning = new Request('https://telefunc.test/_telefunc?session=page', { method: 'POST' })
      const call = new Request('https://telefunc.test/_telefunc?session=page', { method: 'POST' })
      // Both reached the session's Durable Object, whose `fetch` runs them in it.
      return w.inObject(() => {
        const broadcast = new ServerBroadcast<string>({ key: 'room:test' })
        mux.registerChannel(broadcast._end, returning)
        const inEffect = mux.applyCallWants(call, [{ channel: broadcast.id, version: 1, text: true, binary: false }])
        return { broadcast, inEffect }
      })
    }

    it("a page's subscription its call brings before its first attach is the Durable Object's that the call reached", async () => {
      const w = worker()
      const { broadcast, inEffect } = brought(w)
      await inEffect
      expect({ closed: broadcast.isClosed, members: w.takers() }).toEqual({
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

  // Another Durable Object's publish reaches this one only where the key's authority has its connection.
  it("a subscriber's `ready` resolves once its Durable Object is connected to the key's authority", async () => {
    const { state, inObject, takers } = worker()
    const stored = Promise.withResolvers<void>()
    state.held = stored.promise
    const remove = inObject(() => Broadcast.subscribe('room:test', () => {}))
    let ready = false
    void remove.opened.then(() => (ready = true))
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(ready).toBe(false)
    stored.resolve()
    await vi.waitFor(() => expect(ready).toBe(true))
    expect(takers()).toEqual(['telefunc-shard-weur-0'])
    remove()
  })

  it("a subscriber stays connected to the key's authority for as long as it is subscribed, and asks nothing more of it", async () => {
    vi.useFakeTimers()
    const { inObject, takers, calls } = worker()
    const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
    await vi.advanceTimersByTimeAsync(0)
    await subscriber.opened
    await vi.advanceTimersByTimeAsync(3_600_000)
    expect({ takers: takers(), calls: calls.map(({ op }) => op) }).toEqual({
      takers: ['telefunc-shard-weur-0'],
      calls: ['connect'],
    })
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
      sessions.first.member['receive'](route, { deliver: ({ payload }) => void taken.push(payload) })
      await expect(forward([route], [first, second], true)).rejects.toThrow('lost to 1/2')
      expect(taken).toEqual(['frame'])
    })

    it('counts a forwarded delivery as taken after its receiver was released', async () => {
      const { forward, sessions, state } = worker()
      const { member } = sessions.first
      const received = vi.fn()
      const release = member['receive'](route, { deliver: received })
      const forwarded = Promise.withResolvers<void>()
      const deliver = Promise.withResolvers<void>()
      state.waitForDelivery = () => {
        forwarded.resolve()
        return deliver.promise
      }
      const delivery = forward([route], [first], true)
      await forwarded.promise
      release()
      deliver.resolve()
      await expect(delivery).resolves.toBeUndefined()
      expect(received).not.toHaveBeenCalled()

      member['receive'](route, { deliver: received })
      release()
      await expect(forward([route], [first], true)).resolves.toBeUndefined()
      expect(received).toHaveBeenCalledOnce()
    })

    it('forgets a thousand retired receivers after 90 s without scheduling any timers', () => {
      vi.useFakeTimers()
      const member = worker().sessions.first.member
      const delivery = { routes: [route], payload: 'frame', owed: true as const, info: { seq: 1, timestamp: 0 } }
      member['receive'](route, { deliver() {} })()
      for (let index = 1; index < 1_000; index++) {
        member['receive']({ key: String(index), kind: 'text' }, { deliver() {} })()
      }
      expect(vi.getTimerCount()).toBe(0)
      vi.advanceTimersByTime(89_999)
      expect(member.deliver(delivery)).toBe(0)
      expect(member['receivers'].size).toBe(1_000)
      vi.advanceTimersByTime(1)
      expect(member.deliver(delivery)).toBe(1)
      expect(member['receivers'].size).toBe(0)
    })

    it('that is a publish, owed no receiver, resolves where a Durable Object has none', async () => {
      const { forward } = worker()
      await expect(forward([route], [first], false)).resolves.toBeUndefined()
    })
  })

  // A page that subscribes and then announces itself, as a chat's "joined", hears its own announcement.
  it('a publish the Durable Object makes right after it subscribes reaches the authority after its connection', async () => {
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

  // The second publish is made at each turn while the first is on its way out behind the connection.
  it('two publishes the Durable Object makes while it connects reach the authority in call order', async () => {
    const receipts: number[][] = []
    for (let turns = 0; turns < 10; turns++) {
      const { state, inObject } = worker()
      const connected = Promise.withResolvers<void>()
      state.held = connected.promise
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const first = inObject(() => Broadcast.publish('room:test', 'first'))
      connected.resolve()
      await flushMicrotasks(turns)
      const second = inObject(() => Broadcast.publish('room:test', 'second'))
      receipts.push((await Promise.all([first, second])).map(({ seq }) => seq))
      subscriber()
      disposeBackend()
    }
    expect(receipts).toEqual(Array.from({ length: 10 }, () => [1, 2]))
  })

  it("a subscriber's `ready`, which comes after a publish the key's authority never answers, resolves", async () => {
    const { inObject } = worker()
    vi.spyOn(CloudflareBroadcast.prototype, 'publishToSubscribers').mockReturnValue(new Promise(() => {}))
    void Promise.resolve(inObject(() => Broadcast.publish('room:test', 'hello'))).catch(() => {})
    const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
    expect(await outcome(subscriber.opened)).toBe('resolved')
    subscriber()
  })

  it("a Durable Object's text and binary subscriptions to one key, made at once, share one connection", async () => {
    const { calls, inObject } = worker()
    const [text, binary] = inObject(() => [
      Broadcast.subscribe('room:test', () => {}),
      Broadcast.subscribeBinary('room:test', () => {}),
    ])
    await Promise.all([text.opened, binary.opened])
    expect(calls.map(({ op }) => op)).toEqual(['connect', 'take'])
    text()
    binary()
  })

  it('a connection that ends as it opens is followed by another', async () => {
    vi.useFakeTimers()
    const { state, inObject, dropConnections, takers } = worker()
    const answered = Promise.withResolvers<void>()
    state.held = answered.promise
    const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
    await vi.advanceTimersByTimeAsync(0)
    dropConnections()
    state.held = undefined
    answered.resolve()
    await vi.advanceTimersByTimeAsync(1_000)
    expect(takers()).toEqual(['telefunc-shard-weur-0'])
    subscriber()
  })

  it('the subscribers to a key whose Durable Object restarts right after they published hear again within a second', async () => {
    vi.useFakeTimers()
    const { state, inObject, dropConnections } = worker()
    const heard: unknown[] = []
    const [text, binary] = inObject(() => [
      Broadcast.subscribe('room:test', (message) => heard.push(message)),
      Broadcast.subscribeBinary('room:test', (bytes) => heard.push(bytes)),
    ])
    await vi.advanceTimersByTimeAsync(0)
    await inObject(() => Broadcast.publish('room:test', 'before'))
    state.run++
    dropConnections()
    await vi.advanceTimersByTimeAsync(1_000)
    await inObject(() => Broadcast.publish('room:test', 'text'))
    await inObject(() => Broadcast.publishBinary('room:test', new Uint8Array([1])))
    expect(heard).toEqual(['before', 'text', new Uint8Array([1])])
    text()
    binary()
  })

  it('connections open six at a time, and each has 10 s from when it is sent', async () => {
    vi.useFakeTimers()
    const links = createBroadcast().links()
    let opening = 0
    let most = 0
    const open = async () => {
      most = Math.max(most, ++opening)
      await new Promise((resolve) => setTimeout(resolve, 4_000))
      opening--
    }
    const opened = Array.from({ length: 24 }, (_, i) => links.openFirst({ name: `key-${i}` }, open, () => {}))
    const outcomes = Promise.allSettled(opened)
    await vi.advanceTimersByTimeAsync(16_000)
    expect((await outcomes).filter(({ status }) => status === 'rejected')).toEqual([])
    expect(most).toBe(6)
  })

  // A connection the authority refuses is a subscription that failed, as a refused one is on any other backend.
  describe("where the key's authority refuses the connection", () => {
    it("a subscriber's `ready` rejects with the authority's error, the subscriber is removed, and a later one of the same Durable Object connects again", async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, connects, inObject, takers } = worker()
      state.refuse = true
      const first = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const firstOpened = outcome(first.opened)
      await vi.advanceTimersByTimeAsync(0)
      expect(await firstOpened).toBe(REFUSAL)
      expect(connects()).toBe(1)
      state.refuse = false
      const second = inObject(() => Broadcast.subscribe('room:test', () => {}))
      const secondOpened = outcome(second.opened)
      await vi.advanceTimersByTimeAsync(0)
      expect(await secondOpened).toBe('resolved')
      first()
      second()
      await vi.advanceTimersByTimeAsync(60_000)
      expect({ takers: takers(), connects: connects(), timers: vi.getTimerCount() }).toEqual({
        takers: [],
        connects: 2,
        timers: 0,
      })
    })

    // Cloudflare marks a transient failure `.retryable`, and one it says not to retry `.overloaded`. Neither appeared on
    // any error local workerd raised, so these errors are made here.
    const transient = (overloaded: boolean, message = 'Durable Object is overloaded or reset') =>
      Object.assign(new Error(message), { retryable: true, overloaded })

    /** What the subscriber's `ready` settled with (`'resolved'`, the cause of its rejection, or `'pending'`), when each
     *  connection reached the authority in ms after it subscribed, and the bugs reported, `ms` after it subscribed:
     *  the n-th write fails with `failures[n]`, while one is left, and the subscriber is removed at `removeAt`. */
    async function firstRegistration(failures: Error[], { ms = 2_000, random = 1, removeAt = Infinity } = {}) {
      vi.useFakeTimers()
      vi.spyOn(Math, 'random').mockReturnValue(random)
      vi.spyOn(console, 'error').mockImplementation(() => {})
      bugs.length = 0
      // A test may make more than one.
      disposeBackend()
      const { state, connects, inObject } = worker()
      const startedAt = Date.now()
      const writtenAt: number[] = []
      const written = () => {
        while (writtenAt.length < connects()) writtenAt.push(Date.now() - startedAt)
        state.fail = failures[connects()]
      }
      state.fail = failures[0]
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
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

    it("a connection that fails as retryable twice is tried again after the waits the backoff draws, and the subscriber's `ready` resolves once it is open", async () => {
      const failures = [transient(false, 'first'), transient(false, 'second')]
      expect({
        1: await firstRegistration(failures, { random: 1 }),
        0.5: await firstRegistration(failures, { random: 0.5 }),
      }).toEqual({
        1: { ready: 'resolved', writtenAt: [0, 100, 300], bugs: [] },
        0.5: { ready: 'resolved', writtenAt: [0, 50, 150], bugs: [] },
      })
    })

    it("a connection that fails as retryable 3 times rejects the subscriber's `ready` with the last error, reports it once, and is not tried again", async () => {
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

    it("a connection that fails as overloaded, at once or once tried again, rejects the subscriber's `ready` with that error, and is not tried again", async () => {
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
    it("a connection that fails as retryable 10 seconds in rejects the subscriber's `ready` with that error, and is not tried again", async () => {
      vi.useFakeTimers()
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, connects, inObject } = worker()
      const failed = transient(false)
      state.held = new Promise((resolve) => setTimeout(resolve, 9_999))
      state.fail = failed
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      let ready: unknown = 'pending'
      subscriber.opened.catch((err: unknown) => (ready = err instanceof Error ? err.cause : err))
      await vi.advanceTimersByTimeAsync(0)
      state.held = undefined
      await vi.advanceTimersByTimeAsync(12_000)
      expect(connects()).toBe(1)
      expect(ready).toBe(failed)
      subscriber()
    })

    it('a subscriber removed while its connection waits 50 ms to be tried again leaves it untried', async () => {
      const waiting = await firstRegistration([transient(false)], { ms: 60, random: 0.5 })
      const removed = await firstRegistration([transient(false)], { random: 0.5, removeAt: 25 })
      expect({ waiting: waiting.writtenAt, removed: removed.writtenAt }).toEqual({ waiting: [0, 50], removed: [0] })
    })

    it("a connection the key's authority never answers rejects the subscriber's `ready` within 10 s", async () => {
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

    /** A subscriber whose connection is gone for `ms`, while another Durable Object publishes `published`. */
    async function heardAfterCut(ms: number, published: string[]) {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const heard: string[] = []
      const { state, inObject, sessions, dropConnections } = worker()
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      await subscriber.opened
      const publish = async (text: string) => {
        await inObject(() => Broadcast.publish('room:test', text), sessions.second)
        await vi.advanceTimersByTimeAsync(0)
      }
      await publish('before')
      state.refuse = true
      dropConnections()
      for (const text of published) await publish(text)
      await vi.advanceTimersByTimeAsync(ms)
      state.refuse = false
      await vi.advanceTimersByTimeAsync(10_000)
      await publish('after')
      subscriber()
      const lost = reported.mock.calls.filter(([text]) => String(text).startsWith('Broadcast delivery of'))
      return { heard, lost: lost.length }
    }

    it('a subscriber whose connection ended gets what was published meanwhile once it is connected again, each once and in order', async () => {
      expect(await heardAfterCut(3_000, ['first', 'second'])).toEqual({
        heard: ['before', 'first', 'second', 'after'],
        lost: 0,
      })
    })

    it('a subscriber whose connection was gone for longer than `reconnectTimeout` is told once that messages are gone', async () => {
      expect(await heardAfterCut(60_000, [])).toEqual({ heard: ['before', 'after'], lost: 1 })
    })

    /** A subscriber whose messages `lost` are lost on their way while its connection stays, `ms` before the next one. */
    async function heardAfterLoss(lost: string[], ms: number) {
      vi.useFakeTimers()
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const heard: string[] = []
      const { state, inObject, calls } = worker()
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      const publish = (text: string) => inObject(() => Broadcast.publish('room:test', text))
      await publish('before')
      state.loses = true
      for (const text of lost) await publish(text)
      state.loses = false
      for (let left = ms; left > 0; left -= 10_000) {
        await inObject(() => Broadcast.publishBinary('room:test', new Uint8Array([1])))
        await vi.advanceTimersByTimeAsync(10_000)
      }
      for (const text of ['next', 'last']) await publish(text)
      await vi.advanceTimersByTimeAsync(0)
      subscriber()
      const told = reported.mock.calls.filter(([text]) => String(text).startsWith('Broadcast delivery of'))
      return { heard, told: told.length, calls: calls.map(({ op }) => op) }
    }

    it('messages lost on their way to a connected subscriber arrive with the next one, in order, for one call', async () => {
      expect(await heardAfterLoss(['first', 'second'], 0)).toEqual({
        heard: ['before', 'first', 'second', 'next', 'last'],
        told: 0,
        calls: ['connect', 'take'],
      })
    })

    it("a message lost on its way that the key's authority no longer knows of is told once as gone", async () => {
      expect(await heardAfterLoss(['first'], 300_000)).toEqual({
        heard: ['before', 'next', 'last'],
        told: 1,
        calls: ['connect', 'take'],
      })
    })

    it('a server that takes nothing any more holds up a publish for 2 s, and gets what it missed as it connects again', async () => {
      vi.useFakeTimers()
      const heard: string[] = []
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject, sessions } = worker(1)
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      state.waitForDelivery = () => new Promise(() => {})
      const answered: string[] = []
      const publish = async (text: string) => {
        await inObject(() => Broadcast.publish('room:test', text), sessions.second)
        answered.push(text)
      }
      void publish('one')
      void publish('two')
      await vi.advanceTimersByTimeAsync(1_900)
      const before = [...answered]
      state.waitForDelivery = undefined
      await vi.advanceTimersByTimeAsync(1_000)
      subscriber()
      expect({ before, answered, heard }).toEqual({ before: [], answered: ['one', 'two'], heard: ['one', 'two'] })
    })

    it("publishes wait in order while the key's Durable Object can't be reached, up to `reconnectTimeout`", async () => {
      vi.useFakeTimers()
      const heard: string[] = []
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject, sessions } = worker(1)
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      const away = Object.assign(new Error('Network connection lost.'), { retryable: true })
      const publish = (text: string) =>
        outcome(inObject(async () => await Broadcast.publish('room:test', text), sessions.second))
      state.away = away
      const first = Promise.all([publish('one'), publish('two')])
      await vi.advanceTimersByTimeAsync(50_000)
      state.away = undefined
      await vi.advanceTimersByTimeAsync(5_000)
      expect({ first: await first, heard }).toEqual({ first: ['resolved', 'resolved'], heard: ['one', 'two'] })
      state.away = away
      const late = publish('three')
      await vi.advanceTimersByTimeAsync(63_000)
      state.away = undefined
      subscriber()
      const why = "BackendError: Telefunc can't reach the Durable Object 'telefunc:broadcast:authority:room:test'"
      expect({ late: await late, heard }).toEqual({ late: why, heard: ['one', 'two'] })
    })

    it('a message that comes only after the Durable Object that sent it restarted is heard, and none is heard twice', async () => {
      vi.useFakeTimers()
      const heard: string[] = []
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      // One session per region: no relay in between that keeps the late one ahead.
      const { state, inObject, sessions, restart, dropConnections } = worker(1)
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      const publish = async (text: string, from = sessions.first) => {
        void inObject(() => Broadcast.publish('room:test', text), from)
        await vi.advanceTimersByTimeAsync(500)
      }
      await publish('one')
      const arrives = Promise.withResolvers<void>()
      state.waitForDelivery = () => arrives.promise
      await publish('late', sessions.second)
      state.waitForDelivery = undefined
      restart()
      await vi.advanceTimersByTimeAsync(500)
      await publish('two')
      arrives.resolve()
      await vi.advanceTimersByTimeAsync(0)
      dropConnections()
      await vi.advanceTimersByTimeAsync(1_000)
      await publish('three')
      subscriber()
      expect({ heard, reported: reported.mock.calls }).toEqual({ heard: ['one', 'two', 'late', 'three'], reported: [] })
    })

    it('a message lost on its way as its Durable Object restarts is told as gone where a later one of it comes', async () => {
      vi.useFakeTimers()
      const heard: string[] = []
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const { state, inObject, sessions, session, restart } = worker(1)
      const subscriber = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await vi.advanceTimersByTimeAsync(0)
      const publish = async (text: string, from = sessions.first) => {
        void inObject(() => Broadcast.publish('room:test', text), from)
        await vi.advanceTimersByTimeAsync(0)
      }
      await publish('one')
      state.waitForDelivery = () => new Promise(() => {})
      await publish('lost', session('telefunc-shard-weur-2'))
      const arrives = Promise.withResolvers<void>()
      state.waitForDelivery = () => arrives.promise
      await publish('late', sessions.second)
      state.waitForDelivery = undefined
      restart()
      arrives.resolve()
      await vi.advanceTimersByTimeAsync(1_000)
      await publish('two')
      subscriber()
      const told = reported.mock.calls.filter(([text]) => String(text).startsWith('Broadcast delivery of'))
      expect({ heard, told: told.length }).toEqual({ heard: ['one', 'late', 'two'], told: 1 })
    })

    it('a connection that ends 10 s after it opened is open again 100 ms later', async () => {
      vi.useFakeTimers()
      vi.spyOn(Math, 'random').mockReturnValue(1)
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const { inObject, dropConnections, takers } = worker()
      const subscriber = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(9_950)
      dropConnections()
      await vi.advanceTimersByTimeAsync(100)
      expect(takers()).toEqual(['telefunc-shard-weur-0'])
      subscriber()
    })

    // A page that navigates away and back.
    it('a subscriber that leaves and comes back within a second finds its connection open, and hears nothing sent meanwhile', async () => {
      vi.useFakeTimers()
      const { inObject, calls } = worker()
      const left = inObject(() => Broadcast.subscribe('room:test', () => {}))
      await vi.advanceTimersByTimeAsync(0)
      await left.opened
      left()
      await inObject(() => Broadcast.publish('room:test', 'meanwhile'))
      await vi.advanceTimersByTimeAsync(900)
      const heard: string[] = []
      const back = inObject(() => Broadcast.subscribe<string>('room:test', (text) => heard.push(text)))
      await back.opened
      await vi.advanceTimersByTimeAsync(60_000)
      await inObject(() => Broadcast.publish('room:test', 'after'))
      expect({ calls: calls.map(({ op }) => op), heard }).toEqual({ calls: ['connect'], heard: ['after'] })
      back()
    })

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

    expect({ deliveredIn: deliveredIn.sort(), members: w.takers().sort() }).toEqual({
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
})

describe("a Durable Object's delivery to a receiver that throws, ahead of another route's receiver", () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('is reported, and the route after it and the deliveries after it still arrive', () => {
    const reports: unknown[] = []
    vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(error))
    const unanswered = createBasicNamespace({ onServer: () => new Promise(() => {}) })
    const broadcast = createBroadcast(unanswered)
    const member = broadcast.member('telefunc-shard-weur-0', broadcast.links())
    member.bucket = 'weur'
    member.url = 'https://telefunc.test/_telefunc'
    const throwing: BroadcastRoute = { key: 'room:throwing', kind: 'text' }
    const healthyRoute: BroadcastRoute = { key: 'room:healthy', kind: 'text' }
    const thrower: unknown[] = []
    const healthy: unknown[] = []
    member.openSubscription(throwing, {
      deliver(payload) {
        thrower.push(payload)
        throw new Error('Test: a receiver throws')
      },
    })
    member.openSubscription(healthyRoute, { deliver: (payload) => void healthy.push(payload) })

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
