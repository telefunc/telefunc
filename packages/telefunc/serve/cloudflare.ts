/// <reference types="@cloudflare/workers-types" />

export { Telefunc }
export type { CloudflareOptions }

import { DurableObject, env as workerEnv } from 'cloudflare:workers'
import { installAsyncContext } from '../node/server/context/async.js'
import crossws from 'crossws/adapters/cloudflare'
import type { Peer } from 'crossws'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { ChannelMux, getChannelMux, type SessionHold } from '../wire-protocol/channel/server/ChannelMux.js'
import { handleSseChannelRequest } from '../wire-protocol/channel/server/sse.js'
import { getServerConfig, getTelefuncUrl, setAdapterLimits } from '../node/server/serverConfig.js'
import { serve } from '../node/server/telefunc.js'
import { createHttpResponse } from '../node/server/runTelefunc.js'
import { preloadServerProductionEntry } from '../node/server/runTelefunc/loadTelefuncFilesUsingVite.js'
import { handleTelefunctionBug } from '../node/server/runTelefunc/validateTelefunctionError.js'
import { installBackend } from '../wire-protocol/backend/install.js'
import { CloudflareBroadcastAuthorityState } from '../wire-protocol/adapter/cloudflare/CloudflareBroadcastAuthorityState.js'
import {
  CloudflareBroadcast,
  BROADCAST_LEASE_EXTENSION,
} from '../wire-protocol/adapter/cloudflare/CloudflareBroadcast.js'
import { LinkEnd, type Links } from '../wire-protocol/adapter/cloudflare/links.js'
import type { BroadcastLeaseMethods } from '../wire-protocol/adapter/cloudflare/broadcastRpc.js'
import {
  TELEFUNC_BROADCAST_BUCKET_HEADER,
  TELEFUNC_SHARD_HEADER,
  assertLocationFallbackIsScaled,
  readForwardedTarget,
  resolveSessionRoutingTarget,
} from '../wire-protocol/adapter/cloudflare/routing.js'
import { assertUsage } from '../utils/assert.js'
import { unrefTimer } from '../utils/unrefTimer.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import type { CloudflareScale, LocationBucket } from '../wire-protocol/adapter/cloudflare/routing.js'
import {
  CHANNEL_TRANSPORT,
  SESSION_HOME_HEADER,
  STATUS_CODE_WIRE_VERSION,
  UPLOAD_LOSS_CLOSE_GRACE_MS,
  WS_CLOSE_PAGE_LEFT,
} from '../wire-protocol/constants.js'
import { CloudflareBackend } from '../wire-protocol/adapter/cloudflare/CloudflareBackend.js'
import {
  getCloudflareExtension,
  type CloudflareExtensionDurableObject,
} from '../wire-protocol/adapter/cloudflare/extensions.js'
import {
  servesRequest,
  cloudflareSession,
  withCloudflareSession,
  type CloudflareSession,
} from '../wire-protocol/adapter/cloudflare/session.js'
import type { TelefuncDurableObjectNamespace } from '../wire-protocol/adapter/cloudflare/namespace.js'
import { isWebSocketUpgrade, toResponse } from './shared.js'
import { readRequestUrl } from '../utils/getUrlPathname.js'
import { REQUEST_KIND, getRequestKind, namesWireVersion } from '../wire-protocol/wire/requestKind.js'
import {
  STATUS_BODY_INTERNAL_SERVER_ERROR,
  STATUS_CODE_INTERNAL_SERVER_ERROR,
  STATUS_CODE_MALFORMED_REQUEST,
} from '../shared/constants.js'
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
await preloadServerProductionEntry()

/** The extension a Durable Object belongs to, kept in its storage so that its alarm() finds the extension after an
 *  eviction. */
const EXTENSION_STORAGE_KEY = 'telefunc:extension'

/** A Durable Object takes a WebSocket message of 32 MiB at most. */
const DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES = 32 * 1024 * 1024
/** An isolate has 128 MB, heap included, and is replaced past it, with the channels it holds. A channel holds this and its
 *  credit window, as much again: half an isolate at most, where the usual default would pass it with one channel. */
const DURABLE_OBJECT_MAX_MEMORY = 64 * 1024 * 1024

type CloudflareOptions = {
  bindingName?: string
  instanceName?: string
  context?: (request: Request, env: Cloudflare.Env) => TelefuncNamespace.Context | Promise<TelefuncNamespace.Context>
  scale?: CloudflareScale
  locationFallback?: LocationBucket
  jurisdiction?: DurableObjectJurisdiction
}

type ServeInput = {
  request: Request
  env: Cloudflare.Env
}

interface TelefuncServe {
  serve(input: ServeInput): Promise<Response | undefined>
  TelefuncDurableObject: new (ctx: DurableObjectState, env: Cloudflare.Env) => DurableObject
}

interface Telefunc extends TelefuncServe {}
class Telefunc {
  constructor(options?: CloudflareOptions) {
    return telefunc(options)
  }
}

function telefunc(options?: CloudflareOptions): TelefuncServe {
  setAdapterLimits({ maxFrameBytes: DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES, maxMemory: DURABLE_OBJECT_MAX_MEMORY })
  const bindingName = options?.bindingName ?? 'TelefuncDurableObject'
  const baseInstanceName = options?.instanceName ?? 'telefunc'
  const scale = options?.scale
  const locationFallback = options?.locationFallback ?? 'weur'
  assertLocationFallbackIsScaled(scale, locationFallback)
  const jurisdiction = options?.jurisdiction

  const deferredCloses = new Map<
    Peer,
    {
      held: SessionHold | null
      timer: ReturnType<typeof setTimeout>
      deadlineAt: number
    }
  >()
  const crosswsAdapter = crossws({
    bindingName,
    instanceName: baseInstanceName,
    ...getTelefuncChannelOptions({
      bufferedAmount: () => undefined,
      copiesOnSend: true,
      // A Durable Object bills each incoming WebSocket message as a twentieth of a request.
      cloudflareUplinks: {
        wireHome: (request) => readForwardedTarget(request)?.locationBucket,
        onUploadLoss(peer, held, terminate) {
          const graceMs = Math.min(UPLOAD_LOSS_CLOSE_GRACE_MS, getChannelMux().reconnectTimeout)
          const deadlineAt = Date.now() + graceMs
          const timer = unrefTimer(
            setTimeout(() => {
              deferredCloses.delete(peer)
              terminate(peer)
            }, graceMs),
          )
          deferredCloses.set(peer, { held, timer, deadlineAt })
        },
        onClose(peer, details) {
          const mux = getChannelMux()
          const pageLeft = details?.code === WS_CLOSE_PAGE_LEFT
          const deferred = deferredCloses.get(peer)
          if (deferred !== undefined) {
            if (pageLeft || details?.wasClean === true) {
              clearTimeout(deferred.timer)
              deferredCloses.delete(peer)
              if (pageLeft && deferred.held !== null && Date.now() < deferred.deadlineAt) mux.endSession(deferred.held)
            }
            return
          }
          if (pageLeft) {
            mux.onWireClosed(peer, 'pageLeft', details?.reason)
            return
          }
          const usedUploads = mux.usedStreamingUploads(peer)
          const deadlineAt =
            usedUploads && details?.wasClean === false
              ? Date.now() + Math.min(UPLOAD_LOSS_CLOSE_GRACE_MS, mux.reconnectTimeout)
              : 0
          const held = mux.onWireClosed(peer, 'transient')
          const remainingMs = deadlineAt - Date.now()
          if (held !== undefined && remainingMs > 0) {
            const timer = unrefTimer(setTimeout(() => deferredCloses.delete(peer), remainingMs))
            deferredCloses.set(peer, { held, timer, deadlineAt })
          }
        },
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
          // crossws accepts it for hibernation, yet this object never hibernates while one is open, and is billed for
          // that time: its channels live in memory, and each wire's ping deadline is a timer (`armPingDeadline`).
          return crosswsAdapter.handleDurableUpgrade(this, request)
        }
        // The page names it from then on, so it reaches this Durable Object from any region.
        const extraHeaders: [string, string][] | undefined = target
          ? [[SESSION_HOME_HEADER, target.locationBucket]]
          : undefined
        if (getRequestKind(request, getTelefuncUrl()) === REQUEST_KIND.SSE) {
          try {
            const sse = await handleSseChannelRequest(request, undefined, request.signal)
            if (sse.drained) return new Response(null, { status: 204, headers: extraHeaders })
            return toResponse(createHttpResponse(sse), extraHeaders)
          } catch (err) {
            handleTelefunctionBug(err)
            const headers = new Headers(extraHeaders)
            headers.set('Content-Type', 'text/plain')
            return new Response(STATUS_BODY_INTERNAL_SERVER_ERROR, {
              status: STATUS_CODE_INTERNAL_SERVER_ERROR,
              headers,
            })
          }
        }
        const context = getContext ? await getContext(request, this.env) : undefined
        const response = await serve(context ? { request, context } : { request })
        return toResponse(response, extraHeaders)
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
      const broadcastLease = name === BROADCAST_LEASE_EXTENSION
      const storedName = broadcastLease
        ? undefined
        : (this.storedExtension ?? this.ctx.storage.kv.get<string>(EXTENSION_STORAGE_KEY))
      assertUsage(storedName === undefined || storedName === name, `This Durable Object belongs to ${storedName}`)
      const methods = broadcastLease ? this.leases : this.extensionDurableObject(name).methods
      const table: Readonly<Record<string, (...args: never[]) => Promise<unknown>>> = methods
      const call = Object.hasOwn(table, method) ? table[method] : undefined
      assertUsage(call, `The Cloudflare extension ${name} serves no Durable Object method ${method}()`)
      if (!broadcastLease && this.storedExtension === undefined) {
        if (storedName === undefined) this.ctx.storage.kv.put(EXTENSION_STORAGE_KEY, name)
        this.storedExtension = name
      }
      return Reflect.apply(call, methods, args)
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
      const url = readRequestUrl(request.url)
      if (url?.pathname !== getTelefuncUrl()) return undefined
      const config = getServerConfig()

      const binding = telefuncNamespace(env)

      const isWebSocketRequest = isWebSocketUpgrade(request)
      if (isWebSocketRequest && !config.channel.transports.includes(CHANNEL_TRANSPORT.WS)) {
        return new Response(null, { status: 400 })
      }
      // Reject before forwarding: a Durable Object that answers without reading the forwarded body fails the request.
      const requestKind = isWebSocketRequest ? null : getRequestKind(request, config.telefuncUrl)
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
