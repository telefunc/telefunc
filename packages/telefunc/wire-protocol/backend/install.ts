export {
  installBackend,
  configureBroadcastTransport,
  getBroadcastPlane,
  transportBroadcastPlane,
  followBroadcastPlane,
  unfollowBroadcastPlane,
  backendPlane,
  disposeBackend,
}
export type { PlaneDefinition }
import { onBroadcastTransportChange } from '../../node/server/serverConfig.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import type { BroadcastDriver, PlaneKey, SubscriptionDriver } from './driver.js'
import { BroadcastPlane } from './BroadcastPlane.js'
import { TransportBroadcastDriver, type BroadcastTransport } from './TransportBroadcastDriver.js'
import { MemoryBackend } from './MemoryBackend.js'
import { assertUsage } from '../../utils/assert.js'
import { getOrCreate } from '../../utils/getOrCreate.js'

type Installed = {
  readonly backend: BroadcastDriver
  readonly key: readonly unknown[]
  /** The memory backend a process falls back to when it installed none. */
  readonly fallback: boolean
  /** The planes built so far, by extension key. */
  readonly planes: Map<symbol, BackendPlane>
}

/** An extension's supervised plane; `disposeBackend()` stops it. */
type BackendPlane = { dispose(): void }

type PlaneDriver = SubscriptionDriver<never>

/** An extension's plane, which `backendPlane()` builds once per installed backend. */
type PlaneDefinition<Kit, Driver extends PlaneDriver, Plane extends BackendPlane> = {
  readonly name: string
  /** The key a backend serves it under in `planes`. */
  readonly key: PlaneKey<string, Kit, Driver>
  /** What the extension gives a backend's `planes` entry to build its driver with. */
  readonly kit: Kit
  /** The driver of a process that installed no backend. */
  memoryDriver(): Driver
  /** The plane over `driver`. */
  create(driver: Driver): Plane
}

/** A consumer of the Broadcast plane that moves to the plane a transport replaces it with. */
type BroadcastPlaneFollower = { planeReplaced(): void }

const state = getGlobalObject<{
  installed: Installed | null
  /** The public broadcast-only override: Broadcast goes through it instead of the installed backend. */
  transport?: BroadcastTransport
  /** Built on first Broadcast use, from the transport or else the installed backend; `null` again once either
   *  changes. */
  broadcast: BroadcastPlane | null
  planeFollowers: Set<BroadcastPlaneFollower>
}>('wire-protocol/backend/install.ts', () => ({ installed: null, broadcast: null, planeFollowers: new Set() }))

const FALLBACK_KEY = [Symbol.for('telefunc.memoryBackend')]

onBroadcastTransportChange(configureBroadcastTransport)

/** Installs the process's one backend and returns it. Re-evaluating an entry with the same `key` returns the installed
 *  one; the key names the factory's configuration, so that backend is the one the factory would build. */
function installBackend<B extends BroadcastDriver>(factory: () => B, key: readonly unknown[]): B {
  const installed = state.installed
  if (installed === null) {
    const backend = factory()
    install(backend, key, false)
    return backend
  }
  // The same key names the same factory configuration, so the installed backend is the `B` it built.
  if (sameKey(installed.key, key)) return installed.backend as B
  assertUsage(
    !installed.fallback,
    'Install the backend (for example with installRedis()) before its first use: an earlier use already started ' +
      'the in-memory backend',
  )
  assertUsage(false, 'Install one backend per process: a different backend is already installed')
}

/** Installs the public broadcast-only override without displacing the full backend's other planes. */
function configureBroadcastTransport(transport: BroadcastTransport): void {
  if (state.transport === transport) return
  state.transport = transport
  const retired = state.broadcast
  state.broadcast = null
  // Live subscriptions move to the new plane before the retired ones stop.
  for (const follower of [...state.planeFollowers]) follower.planeReplaced()
  retired?.dispose()
}

/** Has `follower.planeReplaced()` called, once the new plane is in effect, each time a transport replaces the plane. */
function followBroadcastPlane(follower: BroadcastPlaneFollower): void {
  state.planeFollowers.add(follower)
}

function unfollowBroadcastPlane(follower: BroadcastPlaneFollower): void {
  state.planeFollowers.delete(follower)
}

function getBroadcastPlane(): BroadcastPlane {
  if (state.broadcast) return state.broadcast
  const { transport } = state
  const driver = transport ? new TransportBroadcastDriver({ transport }) : currentBackend().backend
  return (state.broadcast = new BroadcastPlane({ driver, isCurrent: (plane) => state.broadcast === plane }))
}

/** Broadcast on `transport` alone, apart from the installed one: an add-on's messages on a transport the app gives it. */
function transportBroadcastPlane(transport: BroadcastTransport): BroadcastPlane {
  // No transport replaces it.
  return new BroadcastPlane({ driver: new TransportBroadcastDriver({ transport }), isCurrent: () => true })
}

/** The installed backend's `plane`, built on first use. */
function backendPlane<Kit, Driver extends PlaneDriver, Plane extends BackendPlane>(
  plane: PlaneDefinition<Kit, Driver, Plane>,
): Plane {
  assertUsage(
    !(state.transport && (state.installed?.fallback ?? true)),
    `config.broadcast.transport configures Broadcast only. To use ${plane.name}, install the Redis backend with \`installRedis()\` or use the Cloudflare adapter.`,
  )
  const installed = currentBackend()
  // `planes` holds each plane under its own key, a type a `Map` can't tie to its key.
  return getOrCreate(installed.planes, plane.key, () => {
    let driver: Driver
    if (installed.fallback) driver = plane.memoryDriver()
    else {
      const server = installed.backend.planes?.find(({ key }) => key === plane.key)
      assertUsage(
        server,
        `The installed backend doesn't support ${plane.name}. Use a backend that supports it, such as \`installRedis()\` or the Cloudflare adapter.`,
      )
      // servePlane() or serveCloudflarePlane() typed the entry by its key, which is plane.key
      driver = (server.build as (kit: Kit) => Driver)(plane.kit)
    }
    return plane.create(driver)
  }) as Plane
}

/** For tests: forgets the backend, the transport override and the plane's followers, and stops their subscriptions. */
function disposeBackend(): void {
  const installed = state.installed
  const broadcast = state.broadcast
  state.installed = null
  state.broadcast = null
  delete state.transport
  state.planeFollowers.clear()
  broadcast?.dispose()
  for (const plane of installed?.planes.values() ?? []) plane.dispose()
}

function install(backend: BroadcastDriver, key: readonly unknown[], fallback: boolean): Installed {
  const installed: Installed = {
    backend,
    key,
    fallback,
    planes: new Map(),
  }
  state.installed = installed
  return installed
}

function currentBackend(): Installed {
  return state.installed ?? install(new MemoryBackend(), FALLBACK_KEY, true)
}

function sameKey(a: readonly unknown[], b: readonly unknown[]): boolean {
  return a.length === b.length && a.every((value, i) => Object.is(value, b[i]))
}
