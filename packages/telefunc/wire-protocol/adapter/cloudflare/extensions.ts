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
  CloudflareExtensionDurableObject,
  CloudflareExtensionKit,
  CloudflareMember,
  CloudflarePlaneKit,
  CloudflareRegions,
  MemberPlacement,
  ServerEnd,
  TelefuncExtensionNamespace,
}

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assertUsage } from '../../../utils/assert.js'
import { servePlane } from '../../backend/driver.js'
import type { PlaneKey, PlaneOf, PlaneServer } from '../../backend/driver.js'
import { currentBroadcastMember } from './session.js'
import { DEFAULT_BROADCAST_BUCKETS } from './routing.js'
import type { Links, LinkTarget } from './Links.js'
import type { ConnectedServers } from './ConnectedServers.js'
import type { KeptMessages } from './KeptMessages.js'
import type { ServerConnection } from './ServerConnection.js'
import type { BroadcastDelivery, TelefuncExtensionStub } from './linkProtocol.js'
import type { DurableStorage } from './sqlStorage.js'

// The types name no Cloudflare global, so that telefunc/__internal
// type-checks without @cloudflare/workers-types.

/** The Telefunc Durable Object's namespace, as an extension calls it. */
type TelefuncExtensionNamespace = {
  idFromName(name: string): unknown
  /** `locationHint` places the Durable Object near a bucket on its first `get()`. */
  get(id: unknown, options?: { locationHint?: string }): TelefuncExtensionStub
}

/** The buckets a Durable Object can be placed in, by `locationHint`. */
const CLOUDFLARE_BUCKETS: readonly string[] = DEFAULT_BROADCAST_BUCKETS

/** A member DO, by id, and the bucket its session was placed in, as it was stored or
 *  sent: `forward()` checks each bucket once. */
type MemberPlacement = { member: string; bucket: string }

/** Broadcast's regions, as an extension's Durable Object sends through them. */
type CloudflareRegions = {
  /** A relay waits for its members to take owed or kept deliveries. */
  forward(key: string, delivery: BroadcastDelivery, members: Iterable<MemberPlacement>): Promise<void>
}

type CloudflareLinks = {
  call: Links['call']
  nextMessageId: Links['nextMessageId']
}

/** What an extension's Durable Object gets from Telefunc. */
type CloudflareExtensionKit = {
  /** The servers with a connection open to this Durable Object, and what each takes. */
  servers: Pick<ConnectedServers, 'hasConnection' | 'hasServer' | 'take' | 'takersOf' | 'follow'>
  /** The messages this Durable Object keeps for the servers that miss them. */
  kept: Pick<KeptMessages, 'keep' | 'forget'>
  /** Asks a server's session Durable Object whether it still is that run: false starts another. */
  isHere(server: string): Promise<boolean>
  /** Sends through Broadcast's regions from this Durable Object. */
  regions: CloudflareRegions
  links: CloudflareLinks
}

/** What an extension's backend plane gets from Telefunc. */
type CloudflarePlaneKit = {
  /** Reads the Telefunc Durable Object namespace of the Worker's current env. */
  getNamespace: () => TelefuncExtensionNamespace
  /** The bucket of a call that has no session's bucket to go by: the `locationFallback` option. */
  locationFallback: string
  /** Links for one call outside a session, which closes them. */
  openLinks: () => CloudflareLinks & Pick<Links, 'close'>
}

/** The Broadcast member of a session Durable Object, as an extension's
 *  code running in it uses it. */
type CloudflareMember = {
  readonly links: CloudflareLinks
  /** The bucket the session was placed in, from the request that reached it; null before
   *  one did. */
  readonly bucket: string | null
  /** This server, one run of the session DO, as a driver's `hostKey()`. */
  readonly hostKey: string
  /** This server's one connection to `target`, a Durable Object of the extension. */
  connectionTo(target: LinkTarget, extension: string): Pick<ServerConnection, 'subscribe' | 'attemptOf' | 'runTaking'>
}

/** The methods an extension's Durable Object serves, by name, which are
 *  all a call can reach of it. */
type CloudflareExtensionMethods = Readonly<Record<string, (...args: never[]) => Promise<unknown>>>

/** Why a server is no longer connected: it `left`, as it takes nothing more, it is `gone`,
 *  as its session DO is another run, or its connection `broke`, which tells neither. */
type ServerEnd = 'left' | 'gone' | 'broke'

/** An extension's part of a Durable Object: its methods, its alarm, and what it has to say
 *  of the servers that connect to it. */
type CloudflareExtensionDurableObject = {
  methods: CloudflareExtensionMethods
  /** Whether anything more comes on `scope`: a server can't take one that ended. */
  hasScope?(scope: string): boolean
  /** The server's connection here ended. One that `broke` didn't come back in time, or
   *  couldn't be asked whether it still runs. */
  serverEnded?(server: string, end: ServerEnd): Promise<void>
  alarm?(): Promise<void>
}

/** The extension `name`'s `methods` of the Durable Object `stub` reaches,
 *  as the extension's `Methods` declares them, each called through the
 *  object's `telefuncDurableObjectCall()`. */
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
  // The one place an extension's declared methods meet the Durable
  // Object's untyped call, as a Broadcast's declared `T` meets its parsed
  // payload (`ServerBroadcast`'s delivery).
  return called as Methods
}

type CloudflareExtension = {
  name: string
  migrations: readonly string[]
  /** Builds the extension's part of a Durable Object, once, on its first
   *  `telefuncDurableObjectCall()`; `ctx` holds the Durable Object's storage. Its
   *  `alarm()` gets the Durable Object's alarms. */
  durableObject?: (
    ctx: { storage: DurableStorage; waitUntil(promise: Promise<unknown>): void },
    kit: CloudflareExtensionKit,
  ) => CloudflareExtensionDurableObject
  /** The backend planes the Cloudflare backend serves for the extension;
   *  `serveCloudflarePlane()` makes each. */
  planes?: readonly CloudflarePlane[]
}

/** Marks a plane `serveCloudflarePlane()` made. */
const servedCloudflarePlane: unique symbol = Symbol('servedCloudflarePlane')

/** How the Cloudflare backend builds one of an extension's planes, from
 *  Cloudflare's kit. Only `serveCloudflarePlane()` makes one, so an entry in
 *  `planes` was checked against its key. */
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

/** An extension's entry in `planes`: `build` makes, from Cloudflare's kit, the
 *  driver the plane `key` names. The key alone types the entry, so a driver that
 *  lacks one of its methods doesn't compile. */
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
  return currentBroadcastMember()
}

/** A Cloudflare driver's `hostKey()`: core asks it at each subscribe, which a session
 *  Durable Object must make, as the subscription delivers to that session. */
function currentCloudflareHostKey(): string {
  const member = currentCloudflareMember()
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
