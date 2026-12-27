import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Links } from './Links.js'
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
    readonly links = () =>
      new Links({
        peer: () => {
          throw new Error('Unexpected outgoing link')
        },
      })
    readonly members: Array<{ id: string; bucket: string | null }> = []
    readonly member = vi.fn((id: string) => {
      const member = { id, bucket: null }
      this.members.push(member)
      return member
    })
    constructor(options: unknown) {
      this.options = options
      mocks.transportInstances.push(this)
    }
  }

  /** What the Worker exports, by name. */
  const workerExports: Record<string, unknown> = {}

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
    workerExports,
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
  exports: mocks.workerExports,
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
import { disposeBackend } from '../../backend/install.js'
import { assert } from '../../../utils/assert.js'
import { durableObjectState, webSocket } from '../../test/cloudflareRuntime.js'
import { GcRegistry } from '../../../utils/GcRegistry.js'

/** Exports a `TelefuncDurableObject` from the Worker. */
function exportDurableObject() {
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
  const jurisdiction = vi.fn(() => namespace)
  const namespace = { get, idFromName, jurisdiction }
  mocks.workerExports.TelefuncDurableObject = namespace
  return { get, fetch, jurisdiction }
}

beforeEach(() => {
  delete mocks.workerExports.TelefuncDurableObject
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
    const { get, fetch } = exportDurableObject()
    const tf = new Telefunc()
    const request = new Request('https://telefunc.test/_telefunc?session=my-token&home=oc', {
      headers: { 'x-telefunc-request': 'txt' },
    })

    await tf.serve({
      request,
      env: {},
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

  it('asserts when the Worker does not export the class for telefunc traffic', async () => {
    const tf = new Telefunc()

    await expect(
      tf.serve({
        request: new Request('https://telefunc.test/_telefunc', { headers: { 'x-telefunc-request': 'txt' } }),
        env: {},
      }),
    ).rejects.toThrow('Cloudflare doesn\'t know the Durable Object "TelefuncDurableObject"')
  })

  it('returns 400 for websocket upgrades when websocket transport is disabled', async () => {
    exportDurableObject()
    mocks.getServerConfig.mockReturnValue({ channel: { transports: [] } })
    const tf = new Telefunc()
    const request = new Request('https://telefunc.test/_telefunc?_telefunc=ws', { headers: { upgrade: 'websocket' } })

    const response = await tf.serve({
      request,
      env: {},
    })

    expect(response?.status).toBe(400)
  })

  it('applies the jurisdiction to the exported Durable Object', async () => {
    const { jurisdiction } = exportDurableObject()
    const tf = new Telefunc({ jurisdiction: 'eu' })

    await tf.serve({
      request: new Request('https://telefunc.test/_telefunc', { headers: { 'x-telefunc-request': 'txt' } }),
      env: {},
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

  it('wires the durable object runtime and delegates fetch and websocket methods', async () => {
    const env: Cloudflare.Env = {}
    const tf = new Telefunc({ context: vi.fn(async () => ({ userId: 'user-1' })) })
    const DurableClass = tf.TelefuncDurableObject
    const ctx = durableObjectState('telefunc-shard-weur-1')
    // The class's public type is a `DurableObject`, which names none of the methods Cloudflare calls on it.
    const instance = new DurableClass(ctx, env) as InstanceType<typeof DurableClass> & {
      fetch(request: Request): Promise<Response>
      webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void
      webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean): void
    }

    expect(mocks.crosswsAdapter.handleDurableInit).not.toHaveBeenCalled()
    expect(mocks.authorityInstances).toHaveLength(0)

    mocks.crosswsAdapter.handleDurableUpgrade.mockResolvedValue(new Response('upgrade'))
    const upgradeResponse = await instance.fetch(
      new Request('https://telefunc.test/_telefunc', { headers: { upgrade: 'websocket' } }),
    )
    expect(upgradeResponse).toBeInstanceOf(Response)
    expect(mocks.crosswsAdapter.handleDurableInit).toHaveBeenCalledWith(instance, ctx, env)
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
    expect(member.bucket).toBe('weur')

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
  })
})
