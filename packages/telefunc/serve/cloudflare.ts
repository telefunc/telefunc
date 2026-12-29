/// <reference types="@cloudflare/workers-types" />

export { Telefunc }
export type { CloudflareOptions }

import { DurableObject, exports as workerExports } from 'cloudflare:workers'
import crossws from 'crossws/adapters/cloudflare'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import type { ChannelMux } from '../wire-protocol/channel/server/ChannelMux.js'
import { getBroadcastConfig, setAdapterLimits } from '../node/server/serverConfig.js'
import { serveDurableObject } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { GcRegistry } from '../utils/GcRegistry.js'
import { prepareWebSocketUpgrade, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { preloadBundledEntry } from '../node/server/runTelefunc/loadTelefuncFilesUsingVite.js'
import { installBackend } from '../wire-protocol/backend/install.js'
import {
  CloudflareBroadcast,
  PLACE_HEADER,
  SCOPE_REFUSED_STATUS,
  SERVER_HELLO_HEADER,
} from '../wire-protocol/adapter/cloudflare/CloudflareBroadcast.js'
import {
  ConnectedServers,
  SERVER_LEFT,
  SERVER_TAG,
  type ServerHello,
} from '../wire-protocol/adapter/cloudflare/ConnectedServers.js'
import {
  SERVERS_EXTENSION,
  type ServerMethods,
  type TakenScopes,
} from '../wire-protocol/adapter/cloudflare/ServerConnection.js'
import { KeptMessages, type Place } from '../wire-protocol/adapter/cloudflare/KeptMessages.js'
import { sessionOf } from '../wire-protocol/adapter/cloudflare/serverNames.js'
import { SequenceBlocks } from '../wire-protocol/adapter/cloudflare/SequenceBlocks.js'
import { LinkEnd } from '../wire-protocol/adapter/cloudflare/LinkEnd.js'
import type { TelefuncBroadcastStub } from '../wire-protocol/adapter/cloudflare/linkProtocol.js'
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
import {
  getCloudflareExtension,
  type CloudflareExtensionDurableObject,
  type ServerEnd,
} from '../wire-protocol/adapter/cloudflare/extensions.js'
import { cloudflareSession } from '../wire-protocol/adapter/cloudflare/session.js'
import {
  REQUEST_KIND,
  getRequestKind,
  isChannelRequestKind,
  namesWireVersion,
} from '../wire-protocol/wire/requestKind.js'
import { STATUS_CODE_MALFORMED_REQUEST } from '../shared/constants.js'
import { REQUEST_KIND_REFUSAL, WIRE_VERSION_REFUSAL, refusalContentType } from '../wire-protocol/refusal.js'
import { closeOnDurableError, echoClientClose } from '../workarounds/crosswsCloudflare.js'

// At Worker start, so that the server entry (the build's config, the
// extensions' server entries) runs before the first request and before a
// Durable Object's first call, which may be an alarm()
await preloadBundledEntry()

/** The extension a Durable Object belongs to, kept in its storage so that its alarm()
 *  finds the extension after an eviction. */
const EXTENSION_STORAGE_KEY = 'telefunc:extension'

/** A Durable Object takes a WebSocket message of 32 MiB at most. */
const DURABLE_OBJECT_MAX_RECEIVED_MESSAGE_BYTES = 32 * 1024 * 1024
/** An isolate has 128 MB, heap included, and is replaced past it, with the channels it holds. A channel holds this and its
 *  credit window, as much again: half an isolate at most, where the usual default would pass it with one channel. */
const DURABLE_OBJECT_MAX_MEMORY = 64 * 1024 * 1024

/** How often an object looks whether a server it waits for is back. */
const SERVER_BACK_CHECK_MS = 1_000

type CloudflareOptions<T extends Telefunctions<T> = Telefunctions> = {
  className?: string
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

/** The Telefunc Durable Object's namespace, typed by the RPC methods its roles call on one another. */
type TelefuncDurableObjectNamespace = {
  idFromName(name: string): DurableObjectId
  idFromString(id: string): DurableObjectId
  get(
    id: DurableObjectId,
    options?: DurableObjectNamespaceGetDurableObjectOptions,
  ): DurableObjectStub & TelefuncBroadcastStub
  jurisdiction(jurisdiction: DurableObjectJurisdiction): TelefuncDurableObjectNamespace
}

type ServeInput = {
  request: Request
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
  const className = options?.className ?? 'TelefuncDurableObject'
  const baseInstanceName = options?.instanceName ?? 'telefunc'
  const scale = options?.scale
  const locationFallback = options?.locationFallback ?? 'weur'
  assertLocationFallbackIsScaled(scale, locationFallback)
  const jurisdiction = options?.jurisdiction
  const telefunctions = options?.telefunctions
  bindTelefunctions({ telefunctions, client: options?.client })

  const crosswsAdapter = crossws(getTelefuncChannelOptions({ bufferedAmount: () => undefined, copiesOnSend: true }))
  function telefuncNamespace(): TelefuncDurableObjectNamespace {
    // `className` is a runtime value: no type of the Worker's exports reaches it.
    const namespaces: Partial<Record<string, TelefuncDurableObjectNamespace>> = workerExports
    const namespace = namespaces[className]
    // An exported class that the Worker's settings don't declare is there too, without a namespace's methods.
    assertUsage(
      namespace?.idFromName,
      `Cloudflare doesn't know the Durable Object "${className}": export it from your Worker, ` +
        `and declare it in your Worker's settings. See https://telefunc.com/stream/cloudflare`,
    )
    if (!jurisdiction) return namespace
    return namespace.jurisdiction(jurisdiction)
  }
  const broadcast = installBackend(
    () =>
      new CloudflareBroadcast({
        baseInstanceName,
        scale,
        locationFallback,
        getNamespace: telefuncNamespace,
      }),
    ['cloudflare', className, baseInstanceName, JSON.stringify(scale ?? null), locationFallback, jurisdiction ?? null],
  )

  const getContext = options?.context

  // One class for every role; an instance's name decides which: a session shard, a
  // Broadcast key authority or relay, or an extension's `durableObject`.
  const TelefuncDurableObject = class extends DurableObject<Cloudflare.Env> {
    /** Where servers take messages from this object: those with a connection open to it. */
    private connectedServers: ConnectedServers | undefined
    /** Where it is a Broadcast key's authority: the key's `seq`. */
    private keySequences: SequenceBlocks | undefined
    /** Its last messages, for the servers that miss them. */
    private readonly kept = new KeptMessages()
    private readonly links = broadcast.links((task) => this.ctx.waitUntil(task))
    private readonly serverMethods: ServerMethods = {
      take: async (connection, scopes, after) => this.takeScopes(connection, scopes, after),
      release: async (connection, scopes) => this.servers().release(connection, scopes),
      isHere: async (server) => server === this.member.hostKey,
    }
    private readonly member = broadcast.member(this.ctx.id.toString(), this.links)
    private session: ChannelMux | undefined
    /** The extension this Durable Object's storage is known to hold. */
    private storedExtension: string | undefined
    private extension: { name: string; durableObject: CloudflareExtensionDurableObject } | undefined
    /** Its own: a cleanup can do I/O only for the Durable Object that registered it. */
    private readonly gcRegistry = new GcRegistry()

    // Own fields, not methods: Workers RPC lets any stub call a method on a Durable Object's prototype.
    private getSession = (): ChannelMux => {
      if (this.session === undefined) {
        this.session = cloudflareSession(this.member)
        crosswsAdapter.handleDurableInit(this, this.ctx, this.env)
      }
      return this.session
    }

    private servers = (): ConnectedServers => (this.connectedServers ??= new ConnectedServers(this.ctx))

    private sequences = (): SequenceBlocks => (this.keySequences ??= new SequenceBlocks(this.ctx.storage.sql))

    private getStoredExtension = (): string | undefined =>
      (this.storedExtension ??= this.ctx.storage.kv.get<string>(EXTENSION_STORAGE_KEY))

    /** The `durableObject` of the extension `name`, built synchronously, so that concurrent first calls share it. */
    private getExtensionDurableObject = (name: string): CloudflareExtensionDurableObject => {
      if (this.extension?.name === name) return this.extension.durableObject
      const extension = getCloudflareExtension(name)
      assertUsage(
        extension?.durableObject,
        `The Cloudflare extension ${name} isn't registered: is it installed, and does your worker's build use ` +
          `Telefunc's Vite plugin?`,
      )
      const { links } = this
      const durableObject = extension.durableObject(this.ctx, {
        servers: this.servers(),
        kept: this.kept,
        isHere: (server) => broadcast.isHere(links, server),
        regions: broadcast.regions(links, this.giveUpConnections),
        links,
      })
      this.extension = { name, durableObject }
      return durableObject
    }

    /** As `getExtensionDurableObject()`, for the extension this Durable Object belongs to from then on. */
    private claimedBy = (name: string): CloudflareExtensionDurableObject => {
      const storedName = this.getStoredExtension()
      assertUsage(storedName === undefined || storedName === name, `This Durable Object belongs to ${storedName}`)
      const durableObject = this.getExtensionDurableObject(name)
      if (storedName === undefined) {
        this.ctx.storage.kv.put(EXTENSION_STORAGE_KEY, name)
        this.storedExtension = name
      }
      return durableObject
    }

    /** A server opens its connection. */
    private connectServer = (hello: ServerHello): Response => {
      let durableObject: CloudflareExtensionDurableObject | undefined
      if (hello.extension !== null) durableObject = this.claimedBy(hello.extension)
      if (hello.scope !== null && durableObject?.hasScope?.(hello.scope) === false) {
        return new Response(null, { status: SCOPE_REFUSED_STATUS })
      }
      const { 0: theirs, 1: ours } = new WebSocketPair()
      const replaced = this.servers().open(ours, hello, this.kept.place.at)
      if (replaced !== null) this.serverEnded(replaced, 'gone')
      const headers = { [PLACE_HEADER]: JSON.stringify(this.kept.place) }
      return new Response(null, { status: 101, headers, webSocket: theirs })
    }

    /** In one turn, so all that comes after what it answers reaches the server on the scopes. */
    private takeScopes = (connection: string, scopes: string[], after: Map<string, Place>): TakenScopes | null => {
      if (!this.servers().has(connection)) return null
      const refused: string[] = []
      const name = this.getStoredExtension()
      if (name !== undefined) {
        const durableObject = this.getExtensionDurableObject(name)
        refused.push(...scopes.filter((scope) => durableObject.hasScope?.(scope) === false))
      }
      const missed = this.kept.missed(sessionOf(connection), after)
      const taken = scopes.filter((scope) => !refused.includes(scope))
      if (!missed.more) this.servers().take(connection, taken)
      return { ...missed, refused }
    }

    private giveUpConnections = (sessions: string[], place: Place | undefined): void => {
      let lacking = sessions
      if (place !== undefined) {
        lacking = this.servers().openedBefore(sessions, place.at)
        this.kept.refused(lacking, place)
      }
      for (const server of this.servers().reconnect(lacking)) this.connectionBroke(server)
    }

    /** That doesn't tell that the server is gone, so its object is asked. */
    private connectionBroke = (server: string): void => {
      this.ctx.waitUntil(this.awaitServer(server))
    }

    /** One that is there connects again by itself, for what it misses meanwhile. This object
     *  would forget that as it falls asleep, so it stays awake until then. */
    private awaitServer = async (server: string): Promise<void> => {
      const until = Date.now() + getBroadcastConfig().reconnectTimeout
      try {
        if (!(await broadcast.isHere(this.links, server))) return this.serverEnded(server, 'gone')
      } catch (error) {
        // Its leases lapse, or the next run of this object asks again.
        console.error(error)
        return
      }
      while (!this.servers().hasServer(server) && Date.now() < until) {
        await new Promise((resolve) => setTimeout(resolve, SERVER_BACK_CHECK_MS))
      }
    }

    private serverEnded = (server: string, end: ServerEnd): void => {
      const name = this.getStoredExtension()
      if (name === undefined) return
      const ending = this.getExtensionDurableObject(name).serverEnded?.(server, end)
      if (ending !== undefined) this.ctx.waitUntil(ending)
    }

    private isServerSocket = (ws: WebSocket): boolean => this.ctx.getTags(ws).includes(SERVER_TAG)

    private serverSocketClosed = (ws: WebSocket, code: number): void => {
      const server = this.servers().closed(ws)
      if (server === null) return
      if (code === SERVER_LEFT) this.serverEnded(server, 'left')
      else this.connectionBroke(server)
    }

    async fetch(request: Request) {
      const hello = request.headers.get(SERVER_HELLO_HEADER)
      if (hello !== null) return this.connectServer(JSON.parse(decodeURIComponent(hello)))
      return this.getSession().runInHost(async () => {
        const target = readForwardedTarget(request)
        if (target) this.member.bucket = target.locationBucket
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
        if (!target) return toResponse(response)
        return toResponse(response, [[SESSION_HOME_HEADER, target.locationBucket]])
      })
    }

    webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
      return this.getSession().runInHost(() => crosswsAdapter.handleDurableMessage(this, ws, message))
    }

    webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean) {
      echoClientClose(ws, code, reason, wasClean)
      if (this.isServerSocket(ws)) return this.serverSocketClosed(ws, code)
      return this.getSession().runInHost(() => crosswsAdapter.handleDurableClose(this, ws, code, reason, wasClean))
    }

    webSocketError(ws: WebSocket) {
      if (this.isServerSocket(ws)) return this.serverSocketClosed(ws, 1006)
      return this.getSession().runInHost(() => closeOnDurableError(crosswsAdapter, this, ws))
    }

    telefuncLink(): LinkEnd {
      return new LinkEnd((frame) => {
        switch (frame.kind) {
          case 'publish':
            return broadcast.publishToSubscribers(
              {
                sequences: this.sequences(),
                servers: this.servers(),
                kept: this.kept,
                giveUp: this.giveUpConnections,
              },
              this.links,
              frame.request,
            )
          case 'forward':
            return broadcast.forwardToBucket(this.links, frame)
          case 'deliver':
            return this.getSession().runInHost(() => this.member.deliver(frame.delivery))
          case 'call':
            return this.telefuncDurableObjectCall(frame.extension, frame.method, frame.args)
        }
      })
    }

    /** The RPC method every extension's `durableObject` is called through. */
    async telefuncDurableObjectCall(name: string, method: string, args: unknown[]): Promise<unknown> {
      if (name === SERVERS_EXTENSION) return durableObjectMethod(this.serverMethods, name, method)(args)
      return durableObjectMethod(this.claimedBy(name).methods, name, method)(args)
    }

    /** An extension's `durableObject` schedules its alarms. */
    async alarm(): Promise<void> {
      const name = this.getStoredExtension()
      if (name !== undefined) await this.getExtensionDurableObject(name).alarm?.()
    }
  }

  return {
    async serve({ request }: ServeInput): Promise<Response | undefined> {
      // A Fetch `Request` has an absolute URL without credentials.
      const url = new URL(request.url)
      if (!isTelefuncRequest(request)) return undefined

      const namespace = telefuncNamespace()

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
      if (requestKind !== null && isChannelRequestKind(requestKind) && !namesWireVersion(request)) {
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
      forwardedHeaders.delete(SERVER_HELLO_HEADER)
      const forwardedRequest = new Request(request, { headers: forwardedHeaders })

      return namespace
        .get(namespace.idFromName(sessionInstanceName), { locationHint: locationBucket })
        .fetch(forwardedRequest)
    },
    TelefuncDurableObject,
  }
}

/** An own method only: an inherited one such as `toString()` isn't served. */
function durableObjectMethod(methods: CloudflareExtensionDurableObject['methods'], name: string, method: string) {
  let call: (typeof methods)[string] | undefined
  if (Object.hasOwn(methods, method)) call = methods[method]
  assertUsage(call, `The Cloudflare extension ${name} serves no Durable Object method ${method}()`)
  return (args: unknown[]): Promise<unknown> => Reflect.apply(call, methods, args)
}
