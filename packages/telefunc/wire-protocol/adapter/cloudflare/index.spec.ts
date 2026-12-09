import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest'
import { Links, type Frame } from './Links.js'
import type { HttpResponse } from '../../../node/server/runTelefunc.js'

const mocks = vi.hoisted(() => {
  const crosswsAdapter = {
    handleDurableInit: vi.fn(),
    handleDurableUpgrade: vi.fn(),
    handleDurableMessage: vi.fn(),
    handleDurableClose: vi.fn(),
  }

  class MockCloudflareBroadcastAuthorityState {
    readonly state: DurableObjectState

    constructor(state: DurableObjectState) {
      this.state = state
      mocks.authorityInstances.push(this)
    }
  }

  class MockCloudflareBroadcast {
    readonly options: unknown
    readonly publishToSubscribers = vi.fn()
    readonly links = () =>
      new Links(() => {
        throw new Error('Unexpected outgoing link')
      })
    readonly members: Array<{ id: string; locate: Mock; deliver: Mock }> = []
    readonly member = vi.fn((id: string) => {
      const member = { id, locate: vi.fn(), deliver: vi.fn() }
      this.members.push(member)
      return member
    })
    constructor(options: unknown) {
      this.options = options
      mocks.transportInstances.push(this)
    }
  }

  /** A JSON answer of Telefunc's `serve()`, as far as the adapter reads it. */
  function jsonResponse(): Pick<HttpResponse, 'statusCode' | 'headers' | 'getReadableWebStream'> {
    return {
      statusCode: 200,
      headers: [['content-type', 'application/json']],
      getReadableWebStream() {
        return new ReadableStream()
      },
    }
  }

  return {
    crosswsAdapter,
    crosswsFactory: vi.fn(() => crosswsAdapter),
    setAdapterLimits: vi.fn(),
    getServerConfig: vi.fn(() => ({ channel: { transports: ['ws'] } })),
    jsonResponse,
    telefuncMock: vi.fn(async () => jsonResponse()),
    transportInstances: new Array<MockCloudflareBroadcast>(),
    authorityInstances: new Array<MockCloudflareBroadcastAuthorityState>(),
    MockCloudflareBroadcastAuthorityState,
    MockCloudflareBroadcast,
  }
})

vi.mock('cloudflare:workers', () => ({
  RpcTarget: class {},
  DurableObject: class {
    protected readonly ctx: DurableObjectState
    protected readonly env: Cloudflare.Env

    constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
      this.ctx = ctx
      this.env = env
    }
  },
}))

vi.mock('crossws/adapters/cloudflare', () => ({
  default: mocks.crosswsFactory,
}))

vi.mock('../../channel/server/ws.js', () => ({
  getTelefuncChannelOptions: vi.fn(() => ({ hooks: {} })),
}))

vi.mock('../../../node/server/serverConfig.js', () => ({
  config: {},
  getServerConfig: mocks.getServerConfig,
  onBroadcastTransportChange: () => {},
  setAdapterLimits: mocks.setAdapterLimits,
}))

vi.mock('../../../node/server/telefunc.js', () => ({
  serveDurableObject: mocks.telefuncMock,
}))

vi.mock('../../../node/server/runTelefunc/loadTelefuncFilesUsingVite.js', () => ({
  applyViteBuildConfig: vi.fn(async () => {}),
  preloadBundledEntry: vi.fn(async () => {}),
}))

vi.mock('./CloudflareBroadcastAuthorityState.js', () => ({
  CloudflareBroadcastAuthorityState: mocks.MockCloudflareBroadcastAuthorityState,
}))

vi.mock('./CloudflareBroadcast.js', () => ({
  CloudflareBroadcast: mocks.MockCloudflareBroadcast,
}))

import { Telefunc } from '../../../serve/cloudflare.js'
import { resolveSessionRoutingTarget } from './routing.js'
import { disposeBackend } from '../../backend/install.js'
import { assert } from '../../../utils/assert.js'
import { durableObjectState, webSocket } from '../../test/cloudflareRuntime.js'
import { GcRegistry } from '../../../utils/GcRegistry.js'

function createBinding() {
  const fetch = vi.fn(async (request: Request) => new Response(request.headers.get('x-telefunc-shard') ?? 'missing'))
  const get = vi.fn((id: { name: string }, options?: { locationHint: string }) => {
    void id
    void options
    return { fetch }
  })
  const idFromName = vi.fn((name: string) => ({
    name,
    equals(other: { name: string }) {
      return other.name === name
    },
  }))
  const jurisdiction = vi.fn(() => binding)
  const binding = { get, idFromName, jurisdiction }
  /** The Worker's env, whose `TelefuncDurableObject` is the binding. */
  const bindings = { TelefuncDurableObject: binding }
  const env: Cloudflare.Env = bindings
  return { binding, env, get, fetch, idFromName, jurisdiction }
}

beforeEach(() => {
  mocks.crosswsFactory.mockClear()
  mocks.crosswsAdapter.handleDurableInit.mockReset()
  mocks.crosswsAdapter.handleDurableUpgrade.mockReset()
  mocks.crosswsAdapter.handleDurableMessage.mockReset()
  mocks.crosswsAdapter.handleDurableClose.mockReset()
  mocks.setAdapterLimits.mockClear()
  mocks.getServerConfig.mockReset()
  mocks.getServerConfig.mockReturnValue({ channel: { transports: ['ws'] } })
  mocks.telefuncMock.mockClear()
  mocks.telefuncMock.mockResolvedValue(mocks.jsonResponse())
  mocks.transportInstances.length = 0
  mocks.authorityInstances.length = 0
})

afterEach(() => disposeBackend())

describe('cloudflare adapter entrypoint', () => {
  it('routes by the home its page names and forwards routing headers', async () => {
    const { env, get, fetch } = createBinding()
    const tf = new Telefunc()
    const request = new Request('https://telefunc.test/_telefunc?session=my-token&home=oc', {
      headers: { 'x-telefunc-request': 'txt' },
    })

    await tf.serve({
      request,
      env,
    })

    expect(mocks.transportInstances).toHaveLength(1)
    expect(get).toHaveBeenCalledWith(expect.objectContaining({ name: 'telefunc-shard-oc-0' }), { locationHint: 'oc' })
    expect(fetch).toHaveBeenCalledTimes(1)

    const [forwarded] = fetch.mock.calls
    assert(forwarded !== undefined)
    const [forwardedRequest] = forwarded
    expect(forwardedRequest.headers.get('x-telefunc-shard')).toBe('telefunc-shard-oc-0')
    expect(forwardedRequest.headers.get('x-telefunc-broadcast-bucket')).toBe('oc')
  })

  it('returns undefined for non-telefunc traffic, on any path', async () => {
    const tf = new Telefunc()

    for (const request of [
      new Request('https://telefunc.test/other'),
      new Request('https://telefunc.test/_telefunc', { method: 'POST' }),
      new Request('https://telefunc.test/_telefunc?_telefunc=txt', { headers: { upgrade: 'websocket' } }),
    ]) {
      await expect(tf.serve({ request, env: {} })).resolves.toBeUndefined()
    }
  })

  it('asserts when binding is missing for telefunc traffic', async () => {
    const tf = new Telefunc()

    await expect(
      tf.serve({
        request: new Request('https://telefunc.test/_telefunc', { headers: { 'x-telefunc-request': 'txt' } }),
        env: {},
      }),
    ).rejects.toThrow('Missing Cloudflare Durable Object binding')
  })

  it('returns 400 for websocket upgrades when websocket transport is disabled', async () => {
    const { env } = createBinding()
    mocks.getServerConfig.mockReturnValue({ channel: { transports: [] } })
    const tf = new Telefunc()
    const request = new Request('https://telefunc.test/_telefunc?_telefunc=ws', { headers: { upgrade: 'websocket' } })

    const response = await tf.serve({
      request,
      env,
    })

    expect(response?.status).toBe(400)
  })

  it('applies jurisdiction wrapping before binding lookups', async () => {
    const { env, jurisdiction } = createBinding()
    const tf = new Telefunc({ jurisdiction: 'eu' })

    await tf.serve({
      request: new Request('https://telefunc.test/_telefunc', { headers: { 'x-telefunc-request': 'txt' } }),
      env,
    })

    expect(jurisdiction).toHaveBeenCalledWith('eu')
  })

  it('shares the backend between an omitted locationFallback and its default', () => {
    new Telefunc()
    new Telefunc({ locationFallback: 'weur' })

    expect(mocks.transportInstances).toHaveLength(1)
  })

  it('rejects an unsupported fallback when Telefunc is constructed', () => {
    // JavaScript config can pass a location Cloudflare knows but Telefunc does not route to.
    const locationFallback = 'sam' as 'weur'
    expect(() => new Telefunc({ locationFallback })).toThrow(/locationFallback must be one of/)
  })

  it('refuses a second install whose locationFallback differs', () => {
    new Telefunc()

    expect(() => new Telefunc({ locationFallback: 'enam' })).toThrow('Install one backend per process')
  })

  it('calls the context callback on a channel request', async () => {
    const { env } = createBinding()
    const context = vi.fn(async () => ({ userId: 'user-1' }))
    const DurableClass = new Telefunc({ context }).TelefuncDurableObject
    const instance = new DurableClass(durableObjectState('telefunc-shard-weur-1'), env) as InstanceType<
      typeof DurableClass
    > & { fetch(request: Request): Promise<Response> }
    const request = new Request('https://telefunc.test/_telefunc', {
      method: 'POST',
      headers: { 'x-telefunc-request': 'sse' },
    })

    await instance.fetch(request)

    expect(context).toHaveBeenCalledExactlyOnceWith(request, env)
    expect(mocks.telefuncMock).toHaveBeenCalledWith({ request, context: { userId: 'user-1' } }, expect.any(GcRegistry))
  })

  it('wires the durable object runtime and delegates fetch, websocket, and broadcast methods', async () => {
    const { binding, env } = createBinding()
    const tf = new Telefunc({ context: vi.fn(async () => ({ userId: 'user-1' })) })
    const DurableClass = tf.TelefuncDurableObject
    const ctx = durableObjectState('telefunc-shard-weur-1')
    // The class's public type is a `DurableObject`, which names none of the methods Cloudflare calls on it.
    const instance = new DurableClass(ctx, env) as InstanceType<typeof DurableClass> & {
      fetch(request: Request): Promise<Response>
      webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void
      webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean): void
      telefuncLink(): { take(frames: Frame[]): unknown }
    }

    expect(mocks.crosswsAdapter.handleDurableInit).not.toHaveBeenCalled()
    expect(mocks.authorityInstances).toHaveLength(0)

    mocks.crosswsAdapter.handleDurableUpgrade.mockResolvedValue(new Response('upgrade'))
    const upgradeResponse = await instance.fetch(
      new Request('https://telefunc.test/_telefunc', { headers: { upgrade: 'websocket' } }),
    )
    expect(upgradeResponse).toBeInstanceOf(Response)
    expect(mocks.crosswsAdapter.handleDurableInit).toHaveBeenCalledWith(instance, ctx, {
      TelefuncDurableObject: binding,
    })
    expect(mocks.crosswsAdapter.handleDurableUpgrade).toHaveBeenCalled()

    const response = await instance.fetch(
      new Request('https://telefunc.test/_telefunc', {
        headers: { 'x-telefunc-shard': 'telefunc-shard-weur-1', 'x-telefunc-broadcast-bucket': 'weur' },
      }),
    )
    expect(mocks.telefuncMock).toHaveBeenCalledWith(
      { request: expect.any(Request), context: { userId: 'user-1' } },
      expect.any(GcRegistry),
    )
    expect(response.headers.get('x-telefunc-home')).toBe('weur')
    const [transport] = mocks.transportInstances
    const [member] = transport?.members ?? []
    assert(member !== undefined)
    expect(member.locate).toHaveBeenCalledWith('weur')

    instance.webSocketMessage(webSocket(vi.fn()), 'payload')
    expect(mocks.crosswsAdapter.handleDurableMessage).toHaveBeenCalledWith(instance, expect.anything(), 'payload')

    const closing = vi.fn()
    instance.webSocketClose(webSocket(closing), 1000, 'done', true)
    expect(closing).toHaveBeenCalledWith(1000, 'done')
    expect(mocks.crosswsAdapter.handleDurableClose).toHaveBeenCalledWith(
      instance,
      expect.anything(),
      1000,
      'done',
      true,
    )

    const publish = { key: 'room:test', kind: 'text' as const, payload: '{"text":"hello"}' }
    instance.telefuncLink().take([{ kind: 'publish', request: publish }])
    expect(mocks.transportInstances[0]?.publishToSubscribers).toHaveBeenCalledWith(
      mocks.authorityInstances[0],
      expect.any(Links),
      publish,
    )

    const delivery = {
      routes: [{ key: 'room:test', kind: 'text' as const }],
      payload: '{"text":"hello"}',
      info: { seq: 1, timestamp: Date.now() },
    }
    instance.telefuncLink().take([{ kind: 'deliver', delivery }])
    expect(member.deliver).toHaveBeenCalledWith(delivery)
  })
})
