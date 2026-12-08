export {
  registerCloudflareExtension,
  serveCloudflarePlane,
  getCloudflareExtension,
  getCloudflareExtensionPlanes,
  currentCloudflareMember,
  currentCloudflareHostKey,
  extensionStub,
  CLOUDFLARE_BUCKETS,
}
export type {
  BroadcastDelivery,
  CloudflareExtension,
  CloudflareExtensionDurableObject,
  CloudflareExtensionKit,
  CloudflareExtensionMethods,
  CloudflareLinks,
  CloudflareMember,
  CloudflarePlaneKit,
  CloudflareRegions,
  TelefuncExtensionNamespace,
  TelefuncExtensionStub,
}

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assertUsage } from '../../../utils/assert.js'
import { isAsyncMode } from '../../../node/server/context/context.js'
import { servePlane } from '../../backend/driver.js'
import type {
  BackendReceiver,
  BroadcastPayload,
  BroadcastRoute,
  PlaneKey,
  PlaneOf,
  PlaneServer,
} from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { currentCloudflareSession } from './session.js'
import { DEFAULT_BROADCAST_BUCKETS } from './routing.js'
import type { Links } from './Links.js'
import type { DurableStorage } from './sqlStorage.js'

// The types name no Cloudflare global, so that telefunc/__internal type-checks without @cloudflare/workers-types.

/** The Telefunc Durable Object binding, as an extension calls it. */
type TelefuncExtensionNamespace = {
  idFromName(name: string): unknown
  idFromString(id: string): unknown
  /** `locationHint` places the Durable Object near a bucket on its first `get()`. */
  get(id: unknown, options?: { locationHint?: string }): TelefuncExtensionStub
}

/** The methods of a Telefunc Durable Object that extensions call. */
type TelefuncExtensionStub = {
  /** Calls `method` of the extension's `durableObject` on this Durable Object, which then belongs to that extension. */
  telefuncDurableObjectCall(name: string, method: string, args: unknown[]): Promise<unknown>
}

/** A sequenced payload for the subscribers of `routes` on each member DO it reaches. `owed`: its sender awaits every
 *  receiver, so a member DO that has none for a route it wasn't released from counts it lost. `lossy`: a newer one of
 *  its first route replaces it while both wait. */
type BroadcastDelivery = {
  routes: BroadcastRoute[]
  payload: BroadcastPayload
  info: OrderingInfo
  owed?: true
  lossy?: true
}

/** The buckets a Durable Object can be placed in, by `locationHint`. */
const CLOUDFLARE_BUCKETS: readonly string[] = DEFAULT_BROADCAST_BUCKETS

/** Broadcast's regions, as an extension's Durable Object sends through them. */
type CloudflareRegions = {
  /** Sends to session DOs through relays where needed; a relay waits for its members only for owed deliveries. */
  forward(
    key: string,
    delivery: BroadcastDelivery,
    members: Iterable<{ member: string; bucket: string }>,
  ): Promise<void>
}

type CloudflareLinks = {
  call: Links['call']
  pausedFor(target: string): number
}

/** What an extension's Durable Object gets from Telefunc. */
type CloudflareExtensionKit = {
  /** Sends through Broadcast's regions from this Durable Object. */
  regions: CloudflareRegions
  links: CloudflareLinks
  /** The Telefunc Durable Object namespace, for calls to other Durable Objects. */
  getNamespace: () => TelefuncExtensionNamespace
}

/** What an extension's backend plane gets from Telefunc. */
type CloudflarePlaneKit = {
  /** Reads the Telefunc Durable Object namespace of the Worker's current env. */
  getNamespace: () => TelefuncExtensionNamespace
  /** The bucket of a call that has no session's bucket to go by: the `locationFallback` option. */
  locationFallback: string
}

/** The Broadcast member of a session Durable Object, as an extension's code running in it uses it. */
type CloudflareMember = {
  readonly links: CloudflareLinks
  /** The bucket the session was placed in, from the request that reached it; null before one did. */
  readonly bucket: string | null
  /** This incarnation of the session DO, as a driver's `hostKey()`. */
  readonly hostKey: string
  /** Takes `route`'s deliveries for `receiver` with no presence at a key authority, for a sender that keeps its own
   *  list of receivers; returns what stops them. */
  subscribeLocal(route: BroadcastRoute, receiver: BackendReceiver): () => void
}

/** The methods an extension's Durable Object serves, by name, which are all a call can reach of it. */
type CloudflareExtensionMethods = Readonly<Record<string, (...args: never[]) => Promise<unknown>>>

/** An extension's part of a Durable Object: its methods and its alarm. */
type CloudflareExtensionDurableObject = {
  methods: CloudflareExtensionMethods
  alarm?(): Promise<void>
}

/** The extension `name`'s `methods` of the Durable Object `stub` reaches, as the extension's `Methods` declares them,
 *  each called through the object's `telefuncDurableObjectCall()`. */
function extensionStub<Methods extends CloudflareExtensionMethods>(
  stub: TelefuncExtensionStub,
  name: string,
  methods: readonly (keyof Methods & string)[],
): Methods {
  const call =
    (method: string) =>
    (...args: unknown[]) =>
      stub.telefuncDurableObjectCall(name, method, args)
  const called: CloudflareExtensionMethods = Object.fromEntries(methods.map((method) => [method, call(method)]))
  // The one place an extension's declared methods meet the Durable Object's untyped call, as a Broadcast's declared `T`
  // meets its parsed payload (`ServerBroadcast`'s delivery).
  return called as Methods
}

type CloudflareExtension = {
  name: string
  /** Builds the extension's part of a Durable Object, once, on its first `telefuncDurableObjectCall()`; `ctx` holds the
   *  Durable Object's storage. Its `alarm()` gets the Durable Object's alarms. */
  durableObject?: (
    ctx: { storage: DurableStorage; waitUntil(promise: Promise<unknown>): void },
    kit: CloudflareExtensionKit,
  ) => CloudflareExtensionDurableObject
  /** The backend planes the Cloudflare backend serves for the extension; `serveCloudflarePlane()` makes each. */
  planes?: readonly CloudflarePlane[]
}

/** Marks a plane `serveCloudflarePlane()` made. */
const servedCloudflarePlane: unique symbol = Symbol('servedCloudflarePlane')

/** How the Cloudflare backend builds one of an extension's planes, from Cloudflare's kit. Only `serveCloudflarePlane()`
 *  makes one, so an entry in `planes` was checked against its key. */
type CloudflarePlane = {
  readonly key: PlaneKey
  build(kit: CloudflarePlaneKit): unknown
  readonly [servedCloudflarePlane]: true
}

const globalObject = getGlobalObject<{ extensions: Map<string, CloudflareExtension> }>('extensions.ts', () => ({
  extensions: new Map(),
}))

/** Registering a name again replaces its extension, as a module re-evaluated in dev does. */
function registerCloudflareExtension(extension: CloudflareExtension): void {
  globalObject.extensions.set(extension.name, extension)
}

/** An extension's entry in `planes`: `build` makes, from Cloudflare's kit, the driver the plane `key` names. The key
 *  alone types the entry, so a driver that lacks one of its methods doesn't compile. */
function serveCloudflarePlane<Key extends PlaneKey>(
  key: Key,
  build: (kit: CloudflarePlaneKit) => PlaneOf<Key>['driver'],
): CloudflarePlane {
  return { key, build, [servedCloudflarePlane]: true }
}

function getCloudflareExtension(name: string): CloudflareExtension | undefined {
  return globalObject.extensions.get(name)
}

/** The Broadcast member of the session Durable Object whose call this is, undefined outside one. */
function currentCloudflareMember(): CloudflareMember | undefined {
  return currentCloudflareSession()?.broadcast
}

/** A Cloudflare driver's `hostKey()`: core asks it at each subscribe, which a session Durable Object must make, as the
 *  subscription delivers to that session. */
function currentCloudflareHostKey(): string {
  const member = currentCloudflareMember()
  assertUsage(
    member !== undefined || isAsyncMode(),
    // spellcheck-ignore  nodejs_als is Cloudflare's AsyncLocalStorage compatibility flag
    'Server code that subscribes on Cloudflare finds its session through AsyncLocalStorage: add "nodejs_als" to the ' +
      'compatibility_flags of your wrangler.jsonc',
  )
  assertUsage(
    member !== undefined,
    'A Cloudflare subscription delivers to a Telefunc session: subscribe from a telefunction or a channel handler, ' +
      'not from outside a request.',
  )
  return member.hostKey
}

function getCloudflareExtensionPlanes(kit: CloudflarePlaneKit): PlaneServer[] {
  return [...globalObject.extensions.values()].flatMap(({ planes = [] }) =>
    // serveCloudflarePlane() checked each against its key
    planes.map(({ key, build }) => servePlane(key, () => build(kit))),
  )
}
