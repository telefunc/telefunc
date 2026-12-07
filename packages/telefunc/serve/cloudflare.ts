/// <reference types="@cloudflare/workers-types" />

export { Telefunc }
export type { CloudflareOptions }

import { DurableObject } from 'cloudflare:workers'
import crossws from 'crossws/adapters/cloudflare'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { getServerConfig, setAdapterLimits } from '../node/server/serverConfig.js'
import { serveDurableObject } from '../node/server/telefunc.js'
import { configReady } from '../node/server/runTelefunc/viteCatalog.js'
import { registerAsyncStorage } from '../node/server/context/context.js'
import { configureTelefunctions, type Telefunctions } from '../node/server/runTelefunc/valueCatalog.js'
import { GcRegistry } from '../utils/GcRegistry.js'
import type { Client } from '../client/createClient.js'
import { isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { installBroadcastAdapter } from '../wire-protocol/broadcast/broadcastAdapter.js'
import {
  CloudflareBroadcastAuthorityState,
  CloudflareBroadcastTransport,
} from '../wire-protocol/adapter/cloudflare/broadcast.js'
import type { BroadcastDeliverRequest, BroadcastPublishRequest } from '../wire-protocol/adapter/cloudflare/broadcast.js'
import {
  TELEFUNC_BROADCAST_BUCKET_HEADER,
  TELEFUNC_SHARD_HEADER,
  assertLocationFallbackIsScaled,
  readForwardedTarget,
  resolveSessionRoutingTarget,
} from '../wire-protocol/adapter/cloudflare/routing.js'
import { assertUsage } from '../utils/assert.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import type { CloudflareScale } from '../wire-protocol/adapter/cloudflare/routing.js'
import { CHANNEL_TRANSPORT, SESSION_HOME_HEADER, STATUS_CODE_WIRE_VERSION } from '../wire-protocol/constants.js'
import { REQUEST_KIND, getRequestKind, namesWireVersion } from '../wire-protocol/wire/requestKind.js'
import { STATUS_CODE_MALFORMED_REQUEST } from '../shared/constants.js'
import { REQUEST_KIND_REFUSAL, WIRE_VERSION_REFUSAL, refusalContentType } from '../wire-protocol/refusal.js'
import { closeOnDurableError, echoClientClose } from '../workarounds/crosswsCloudflare.js'

// A subscription finds its Durable Object through AsyncLocalStorage, which a compatibility flag enables. A Worker without
// it still serves telefunctions and channels; a Broadcast subscribed on the server asks for the flag (broadcast.ts). The
// specifier is a variable so that the bundler leaves the import to the runtime, and doesn't warn a Worker without the
// flag about it.
const asyncHooksModule = 'node:async_hooks'
const asyncHooks: typeof import('node:async_hooks') | null = await import(/* @vite-ignore */ asyncHooksModule).catch(
  () => null,
)
// Lets `provideTelefuncContext(context, fn)` reach code that runs after an `await`.
if (asyncHooks?.AsyncLocalStorage) registerAsyncStorage(asyncHooks.AsyncLocalStorage)

/** A Durable Object takes a WebSocket message of 32 MiB at most. */
const DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES = 32 * 1024 * 1024
/** An isolate has 128 MB, heap included, and is replaced past it, with the channels it holds. A channel holds this and its
 *  credit window, as much again: half an isolate at most, where the usual default would pass it with one channel. */
const DURABLE_OBJECT_MAX_MEMORY = 64 * 1024 * 1024

type CloudflareOptions<T extends Telefunctions<T> = Telefunctions> = {
  bindingName?: string
  kvBindingName?: string
  instanceName?: string
  context?: (request: Request, env: Cloudflare.Env) => TelefuncNamespace.Context | Promise<TelefuncNamespace.Context>
  scale?: CloudflareScale
  locationFallback?: DurableObjectLocationHint
  jurisdiction?: DurableObjectJurisdiction
  /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
  telefunctions?: T
  /** A client that can call these telefunctions directly on the server. */
  client?: Client<NoInfer<T>>
}

type ServeInput = {
  request: Request
  env: Cloudflare.Env
}

interface TelefuncServe {
  serve(input: ServeInput): Promise<Response | undefined>
  TelefuncDurableObject: new (ctx: DurableObjectState, env: Cloudflare.Env) => DurableObject
}

interface Telefunc<T extends Telefunctions<T> = Telefunctions> extends TelefuncServe {}
class Telefunc<T extends Telefunctions<T> = Telefunctions> {
  constructor(options?: CloudflareOptions<T>) {
    return telefunc(options)
  }
}

function telefunc<T extends Telefunctions<T>>(options: CloudflareOptions<T> = {}): TelefuncServe {
  setAdapterLimits({ maxFrameBytes: DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES, maxMemory: DURABLE_OBJECT_MAX_MEMORY })
  const bindingName = options?.bindingName ?? 'TelefuncDurableObject'
  const kvBindingName = options?.kvBindingName ?? 'TelefuncKV'
  const baseInstanceName = options?.instanceName ?? 'telefunc'
  const scale = options?.scale
  const locationFallback = options?.locationFallback ?? 'weur'
  assertLocationFallbackIsScaled(scale, locationFallback)
  const jurisdiction = options?.jurisdiction
  configureTelefunctions(options)
  const { telefunctions } = options

  const crosswsAdapter = crossws({
    bindingName,
    instanceName: baseInstanceName,
    ...getTelefuncChannelOptions({ bufferedAmount: () => undefined, copiesOnSend: true }),
  })
  // Factory runs only on first install. Bundler quirks can evaluate the user's entry twice in the same isolate;
  // we want every evaluation to share one transport instance.
  const broadcast = installBroadcastAdapter(
    () =>
      new CloudflareBroadcastTransport({
        baseInstanceName,
        scale,
        runningObject: asyncHooks && new asyncHooks.AsyncLocalStorage<string>(),
      }),
  )

  function getBinding(env: Cloudflare.Env): DurableObjectNamespace | undefined {
    const baseBinding = (env as Record<string, DurableObjectNamespace | undefined>)[bindingName]
    return baseBinding && jurisdiction ? baseBinding.jurisdiction(jurisdiction) : baseBinding
  }

  function getKVBinding(env: Cloudflare.Env): KVNamespace | undefined {
    return (env as Record<string, KVNamespace | undefined>)[kvBindingName]
  }

  const getContext = options?.context

  const TelefuncDurableObject = class extends DurableObject {
    private readonly authorityState: CloudflareBroadcastAuthorityState
    private readonly instanceName: string
    /** Its own: a cleanup can do I/O only for the Durable Object that registered it. */
    private readonly gcRegistry = new GcRegistry()

    constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
      super(ctx, env)
      const { name } = ctx.id
      assertUsage(name, 'Telefunc needs `ctx.id.name` in its Durable Objects: update wrangler.')
      this.instanceName = name
      const binding = getBinding(env)
      assertUsage(binding, `Missing Cloudflare Durable Object binding "${bindingName}" in Durable Object constructor.`)
      broadcast.attachBinding(binding, bindingName)
      const kv = getKVBinding(env)
      if (kv) broadcast.attachKV(kv)
      this.authorityState = new CloudflareBroadcastAuthorityState(ctx)
      crosswsAdapter.handleDurableInit(this, ctx, env)
    }

    // App code runs in every entry but the constructor and `telefuncBroadcastPublish`: each runs it as this object's.
    async fetch(request: Request) {
      return broadcast.runInObject(this.instanceName, async () => {
        broadcast.attachRequest(request, this.instanceName)
        const target = readForwardedTarget(request)
        if (target) broadcast.attachIsolateInfo(target.locationBucket)
        if (isWebSocketUpgrade(request)) {
          // This object may run in another isolate than the Worker that forwarded the request.
          if (!(await configReady())) return new Response(null, { status: 500 })
          // crossws accepts it for hibernation, yet this object never hibernates while one is open, and is billed for
          // that time: its channels live in memory, and each wire's ping deadline is a timer (`armPingDeadline`).
          return crosswsAdapter.handleDurableUpgrade(this, request)
        }
        const context = getContext ? await getContext(request, this.env) : undefined
        const httpRequest = context ? { request, context, telefunctions } : { request, telefunctions }
        const httpResponse = await serveDurableObject(httpRequest, this.gcRegistry)
        // The page names it from then on, so it reaches this Durable Object from any region.
        return toResponse(httpResponse, target ? [[SESSION_HOME_HEADER, target.locationBucket]] : undefined)
      })
    }

    webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
      return broadcast.runInObject(this.instanceName, () => crosswsAdapter.handleDurableMessage(this, ws, message))
    }

    webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean) {
      echoClientClose(ws, code, reason, wasClean)
      return broadcast.runInObject(this.instanceName, () =>
        crosswsAdapter.handleDurableClose(this, ws, code, reason, wasClean),
      )
    }

    webSocketError(ws: WebSocket) {
      return broadcast.runInObject(this.instanceName, () => closeOnDurableError(crosswsAdapter, this, ws))
    }

    telefuncBroadcastPublish(request: BroadcastPublishRequest) {
      return broadcast.publishToSubscribers(this.authorityState, request)
    }

    telefuncBroadcastDeliver(request: BroadcastDeliverRequest) {
      broadcast.runInObject(this.instanceName, () => broadcast.deliverToLocal(request))
    }
  }

  return {
    async serve({ request, env }: ServeInput): Promise<Response | undefined> {
      if (!isTelefuncRequest(request)) return undefined
      const ready = await configReady()
      const config = getServerConfig()

      const binding = getBinding(env)
      assertUsage(binding, `Missing Cloudflare Durable Object binding "${bindingName}". Add it to your wrangler.jsonc.`)

      const isWebSocketRequest = isWebSocketUpgrade(request)
      // A failed build entry leaves `config.channel` at its defaults; HTTP calls still answer per telefunction.
      if (isWebSocketRequest && !ready) return new Response(null, { status: 500 })
      if (isWebSocketRequest && !config.channel.transports.includes(CHANNEL_TRANSPORT.WS)) {
        return new Response(null, { status: 400 })
      }
      // Reject before forwarding: a Durable Object that answers without reading the forwarded body fails the request.
      const requestKind = isWebSocketRequest ? null : getRequestKind(request)
      if (requestKind === REQUEST_KIND.INVALID) {
        return new Response(REQUEST_KIND_REFUSAL.reason, {
          status: STATUS_CODE_MALFORMED_REQUEST,
          headers: { 'Content-Type': refusalContentType(REQUEST_KIND_REFUSAL) },
        })
      }
      if (requestKind === REQUEST_KIND.SSE && !namesWireVersion(request)) {
        return new Response(WIRE_VERSION_REFUSAL.reason, {
          status: STATUS_CODE_WIRE_VERSION,
          headers: { 'Content-Type': refusalContentType(WIRE_VERSION_REFUSAL) },
        })
      }

      const kv = getKVBinding(env)
      assertUsage(kv, `Missing Cloudflare KV namespace binding "${kvBindingName}". Add it to your wrangler.jsonc.`)
      // A Fetch `Request` has an absolute URL without credentials.
      const { searchParams } = new URL(request.url)
      const token = searchParams.get('session') || crypto.randomUUID()
      // No lookup and nothing shared: each request names the home its session's responses gave its page.
      const { sessionInstanceName, locationBucket } = resolveSessionRoutingTarget(
        baseInstanceName,
        scale,
        request,
        locationFallback,
        token,
        searchParams.get('home'),
      )

      const forwardedHeaders = new Headers(request.headers as Headers)
      forwardedHeaders.set(TELEFUNC_SHARD_HEADER, sessionInstanceName)
      forwardedHeaders.set(TELEFUNC_BROADCAST_BUCKET_HEADER, locationBucket)
      const forwardedRequest = new Request(request, { headers: forwardedHeaders })

      return binding
        .get(binding.idFromName(sessionInstanceName), { locationHint: locationBucket })
        .fetch(forwardedRequest)
    },
    TelefuncDurableObject,
  }
}
