/// <reference types="@cloudflare/workers-types" />

export { Telefunc }
export type { CloudflareOptions }

import { DurableObject, env as workerEnv } from 'cloudflare:workers'
import { installAsyncContext } from '../node/server/context/async.js'
import crossws from 'crossws/adapters/cloudflare'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { ChannelMux } from '../wire-protocol/channel/server/ChannelMux.js'
import { setAdapterLimits } from '../node/server/serverConfig.js'
import { serveDurableObject } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { GcRegistry } from '../utils/GcRegistry.js'
import { prepareWebSocketUpgrade, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { preloadBundledEntry } from '../node/server/runTelefunc/loadTelefuncFilesUsingVite.js'
import { installBackend } from '../wire-protocol/backend/install.js'
import { CloudflareBroadcastAuthorityState } from '../wire-protocol/adapter/cloudflare/CloudflareBroadcastAuthorityState.js'
import {
  CloudflareBroadcast,
  BROADCAST_LEASE_EXTENSION,
} from '../wire-protocol/adapter/cloudflare/CloudflareBroadcast.js'
import { LinkEnd } from '../wire-protocol/adapter/cloudflare/LinkEnd.js'
import type { Links } from '../wire-protocol/adapter/cloudflare/Links.js'
import type { BroadcastLeaseMethods } from '../wire-protocol/adapter/cloudflare/broadcastRpc.js'
import {
  TELEFUNC_BROADCAST_BUCKET_HEADER,
  TELEFUNC_SHARD_HEADER,
  assertLocationFallbackIsScaled,
  readForwardedTarget,
  resolveSessionRoutingTarget,
} from '../wire-protocol/adapter/cloudflare/routing.js'
import { assertUsage } from '../utils/assert.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import type { CloudflareScale, LocationBucket } from '../wire-protocol/adapter/cloudflare/routing.js'
import { SESSION_HOME_HEADER, STATUS_CODE_WIRE_VERSION } from '../wire-protocol/constants.js'
import { CloudflareBackend } from '../wire-protocol/adapter/cloudflare/CloudflareBackend.js'
import { uploadLossCloseGrace } from '../wire-protocol/adapter/cloudflare/uploadLossCloseGrace.js'
import {
  getCloudflareExtension,
  type CloudflareExtensionDurableObject,
  type CloudflareExtensionMethods,
} from '../wire-protocol/adapter/cloudflare/extensions.js'
import {
  servesRequest,
  cloudflareSession,
  withCloudflareSession,
  type CloudflareSession,
} from '../wire-protocol/adapter/cloudflare/session.js'
import type { TelefuncDurableObjectNamespace } from '../wire-protocol/adapter/cloudflare/namespace.js'
import { REQUEST_KIND, getRequestKind, namesWireVersion } from '../wire-protocol/wire/requestKind.js'
import { STATUS_CODE_MALFORMED_REQUEST } from '../shared/constants.js'
import { REQUEST_KIND_REFUSAL, WIRE_VERSION_REFUSAL, refusalContentType } from '../wire-protocol/refusal.js'
import { closeOnDurableError, echoClientClose } from '../workarounds/crosswsCloudflare.js'

// A subscription finds its session through AsyncLocalStorage, which a compatibility flag enables. A Worker without it
// still serves telefunctions and channels; Broadcast and Room ask for the flag (session.ts). The specifier is a
// variable so that the bundler leaves the import to the runtime, and doesn't warn a Worker without the flag about it.
const asyncHooksModule = 'node:async_hooks'
const asyncHooks: typeof import('node:async_hooks') | null = await import(/* @vite-ignore */ asyncHooksModule).catch(
  () => null,
)
if (asyncHooks) installAsyncContext(asyncHooks.AsyncLocalStorage)

// At Worker start, so that the server entry (the build's config, the extensions' server entries) runs before the first
// request and before a Durable Object's first call, which may be an alarm()
await preloadBundledEntry()

/** The extension a Durable Object belongs to, kept in its storage so that its alarm() finds the extension after an
 *  eviction. */
const EXTENSION_STORAGE_KEY = 'telefunc:extension'

/** A Durable Object takes a WebSocket message of 32 MiB at most. */
const DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES = 32 * 1024 * 1024
/** An isolate has 128 MB, heap included, and is replaced past it, with the channels it holds. A channel holds this and its
 *  credit window, as much again: half an isolate at most, where the usual default would pass it with one channel. */
const DURABLE_OBJECT_MAX_MEMORY = 64 * 1024 * 1024

type CloudflareOptions<T extends Telefunctions<T> = Telefunctions> = {
  bindingName?: string
  instanceName?: string
  context?: (request: Request, env: Cloudflare.Env) => TelefuncNamespace.Context | Promise<TelefuncNamespace.Context>
  scale?: CloudflareScale
  locationFallback?: LocationBucket
  jurisdiction?: DurableObjectJurisdiction
  /** Telefunctions to serve besides the `.telefunc.js` files: a call that names no file runs one of them. */
  telefunctions?: T
  /** A `createClient()` client whose calls run `telefunctions` in this process, see https://telefunc.com/createClient#server-side-rendering */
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

function telefunc<T extends Telefunctions<T>>(options?: CloudflareOptions<T>): TelefuncServe {
  setAdapterLimits({ maxFrameBytes: DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES, maxMemory: DURABLE_OBJECT_MAX_MEMORY })
  const bindingName = options?.bindingName ?? 'TelefuncDurableObject'
  const baseInstanceName = options?.instanceName ?? 'telefunc'
  const scale = options?.scale
  const locationFallback = options?.locationFallback ?? 'weur'
  assertLocationFallbackIsScaled(scale, locationFallback)
  const jurisdiction = options?.jurisdiction
  const telefunctions = options?.telefunctions
  bindTelefunctions({ telefunctions, client: options?.client })

  const crosswsAdapter = crossws({
    bindingName,
    instanceName: baseInstanceName,
    ...getTelefuncChannelOptions({
      bufferedAmount: () => undefined,
      copiesOnSend: true,
      // A Durable Object bills each incoming WebSocket message as a twentieth of a request.
      cloudflareUplinks: {
        wireHome: (request) => readForwardedTarget(request)?.locationBucket,
        ...uploadLossCloseGrace(),
      },
    }),
  })
  function telefuncNamespace(env: Cloudflare.Env): TelefuncDurableObjectNamespace {
    // The binding is named at runtime, by `bindingName`, and the app's `Env` has no index signature: no type reaches it.
    const namespace = (env as Record<string, TelefuncDurableObjectNamespace | undefined>)[bindingName]
    assertUsage(namespace, `Missing Cloudflare Durable Object binding "${bindingName}". Add it to your wrangler.jsonc.`)
    return jurisdiction ? namespace.jurisdiction(jurisdiction) : namespace
  }
  const cloudflareBackend = installBackend(
    () =>
      new CloudflareBackend({
        planeKit: { getNamespace: () => telefuncNamespace(workerEnv), locationFallback },
        broadcast: new CloudflareBroadcast({
          baseInstanceName,
          scale,
          locationFallback,
          getNamespace: () => telefuncNamespace(workerEnv),
        }),
      }),
    [
      'cloudflare',
      bindingName,
      baseInstanceName,
      JSON.stringify(scale ?? null),
      locationFallback,
      jurisdiction ?? null,
    ],
  )
  const broadcast = cloudflareBackend.broadcast

  const getContext = options?.context

  // One class for every role; an instance's name decides which: a session shard, a Broadcast key authority or
  // relay, or an extension's `durableObject`.
  const TelefuncDurableObject = class extends DurableObject<Cloudflare.Env> {
    private authorityState: CloudflareBroadcastAuthorityState | undefined
    private readonly links: Links
    private readonly leases: BroadcastLeaseMethods = {
      telefuncBroadcastGrant: (member) => this.authority().grant(member),
      telefuncBroadcastHold: (request) => this.authority().hold(request),
      telefuncBroadcastRenew: async (request) => this.authority().renew(request),
      telefuncBroadcastRelease: (request) => this.authority().release(request),
    }
    private session: CloudflareSession | undefined
    // An own field, not a method: Workers RPC lets any stub call a method on a Durable Object's prototype.
    private readonly extensionDurableObject: (name: string) => CloudflareExtensionDurableObject
    /** The extension this Durable Object's storage is known to hold. */
    private storedExtension: string | undefined
    /** Its own: a cleanup can do I/O only for the Durable Object that registered it. */
    private readonly gcRegistry = new GcRegistry()

    constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
      super(ctx, env)
      this.links = broadcast.links((task) => ctx.waitUntil(task))
      this.extensionDurableObject = extensionDurableObjects(ctx, env, this.links)
    }

    private getSession = (): CloudflareSession => {
      if (this.session === undefined) {
        const id = this.ctx.id.toString()
        this.session = cloudflareSession(broadcast.member(id, this.links), new ChannelMux({ hostId: id }))
        crosswsAdapter.handleDurableInit(this, this.ctx, this.env)
      }
      return this.session
    }

    private authority = (): CloudflareBroadcastAuthorityState =>
      (this.authorityState ??= new CloudflareBroadcastAuthorityState(this.ctx))

    async fetch(request: Request) {
      const session = this.getSession()
      servesRequest(session, request)
      return withCloudflareSession(session, async () => {
        const target = readForwardedTarget(request)
        if (target) session.broadcast.locate(target.locationBucket)
        if (isWebSocketUpgrade(request)) {
          // This object may run in another isolate than the Worker that forwarded the request.
          const refusal = await prepareWebSocketUpgrade()
          if (refusal !== null) return new Response(null, { status: refusal })
          // crossws accepts it for hibernation, yet this object never hibernates while one is open, and is billed for
          // that time: its channels live in memory, and each wire's ping deadline is a timer (`armPingDeadline`).
          return crosswsAdapter.handleDurableUpgrade(this, request)
        }
        const context = getContext ? await getContext(request, this.env) : undefined
        const response = await serveDurableObject({ request, context, telefunctions }, this.gcRegistry)
        // The page names it from then on, so it reaches this Durable Object from any region.
        return toResponse(response, target ? [[SESSION_HOME_HEADER, target.locationBucket]] : undefined)
      })
    }

    webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
      return withCloudflareSession(this.getSession(), () => crosswsAdapter.handleDurableMessage(this, ws, message))
    }

    webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean) {
      echoClientClose(ws, code, reason, wasClean)
      return withCloudflareSession(this.getSession(), () =>
        crosswsAdapter.handleDurableClose(this, ws, code, reason, wasClean),
      )
    }

    webSocketError(ws: WebSocket) {
      return withCloudflareSession(this.getSession(), () => closeOnDurableError(crosswsAdapter, this, ws))
    }

    telefuncLink(): LinkEnd {
      return new LinkEnd((frame) => {
        switch (frame.kind) {
          case 'publish':
            return broadcast.publishToSubscribers(this.authority(), this.links, frame.request)
          case 'forward':
            return broadcast.forwardToBucket(this.links, frame.request)
          case 'deliver': {
            const session = this.getSession()
            return withCloudflareSession(session, () => session.broadcast.deliver(frame.delivery))
          }
          case 'call':
            return this.telefuncDurableObjectCall(frame.extension, frame.method, frame.args)
        }
      })
    }

    /** The RPC method every extension's `durableObject` is called through. */
    async telefuncDurableObjectCall(name: string, method: string, args: unknown[]): Promise<unknown> {
      if (name === BROADCAST_LEASE_EXTENSION) return durableObjectMethod(this.leases, name, method)(args)
      const storedName = this.storedExtension ?? this.ctx.storage.kv.get<string>(EXTENSION_STORAGE_KEY)
      assertUsage(storedName === undefined || storedName === name, `This Durable Object belongs to ${storedName}`)
      const call = durableObjectMethod(this.extensionDurableObject(name).methods, name, method)
      if (storedName === undefined) this.ctx.storage.kv.put(EXTENSION_STORAGE_KEY, name)
      this.storedExtension = name
      return call(args)
    }

    /** An extension's `durableObject` schedules its alarms; a Broadcast key's authority, which belongs to no extension,
     *  its sweep. */
    async alarm(): Promise<void> {
      const name = this.storedExtension ?? this.ctx.storage.kv.get<string>(EXTENSION_STORAGE_KEY)
      if (name === undefined) return this.authority().alarm()
      this.storedExtension = name
      await this.extensionDurableObject(name).alarm?.()
    }
  }

  /** Each extension's `durableObject` is built once, synchronously, so that concurrent first calls share it. */
  function extensionDurableObjects(ctx: DurableObjectState, env: Cloudflare.Env, links: Links) {
    const built = new Map<string, CloudflareExtensionDurableObject>()
    return (name: string): CloudflareExtensionDurableObject => {
      const durableObject = built.get(name)
      if (durableObject) return durableObject
      const extension = getCloudflareExtension(name)
      assertUsage(
        extension?.durableObject,
        `The Cloudflare extension ${name} isn't registered: is it installed, and does your worker's build use ` +
          `Telefunc's Vite plugin?`,
      )
      const regions = broadcast.regions(links)
      const getNamespace = () => telefuncNamespace(env)
      const created = extension.durableObject(ctx, { regions, getNamespace, links })
      built.set(name, created)
      return created
    }
  }

  return {
    async serve({ request, env }: ServeInput): Promise<Response | undefined> {
      // A Fetch `Request` has an absolute URL without credentials.
      const url = new URL(request.url)
      if (!isTelefuncRequest(request)) return undefined

      const binding = telefuncNamespace(env)

      const isWebSocketRequest = isWebSocketUpgrade(request)
      if (isWebSocketRequest) {
        const refusal = await prepareWebSocketUpgrade()
        if (refusal !== null) return new Response(null, { status: refusal })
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

      // No lookup and nothing shared: each request names the home its session's responses gave its page.
      const { sessionInstanceName, locationBucket } = resolveSessionRoutingTarget(
        baseInstanceName,
        scale,
        request,
        locationFallback,
        url.searchParams.get('session') || crypto.randomUUID(),
        url.searchParams.get('home'),
      )

      const forwardedHeaders = new Headers(request.headers)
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

/** An own method only: an inherited one such as `toString()` isn't served. */
function durableObjectMethod(methods: CloudflareExtensionMethods, name: string, method: string) {
  const call = Object.hasOwn(methods, method) ? methods[method] : undefined
  assertUsage(call, `The Cloudflare extension ${name} serves no Durable Object method ${method}()`)
  return (args: unknown[]) => Reflect.apply(call, methods, args)
}
