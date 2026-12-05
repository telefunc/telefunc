/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcastTransport, CloudflareBroadcastAuthorityState }
export type { BroadcastDeliverRequest, BroadcastPublishRequest, TelefuncBroadcastStub }

import { PUBLISH_HOLD_BYTES } from '../../constants.js'
import { KNOWN_BROADCAST_BUCKETS, getBucketCoordinatorScale, getDeterministicKeyBucketIndex } from './routing.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { assert, assertUsage, assertWarning } from '../../../utils/assert.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { toError } from '../../../utils/toError.js'
import { Fifo } from '../../../utils/Fifo.js'
import { OrderedStubs } from './OrderedStubs.js'
import { Outcome } from '../../channel/channel.js'
import { channelMemory } from '../../channel/server/channelMemory.js'
import type {
  BroadcastBinaryOnMessage,
  BroadcastDelivery,
  BroadcastOnMessage,
  BroadcastPublishResult,
  BroadcastAdapter,
  Listening,
} from '../../broadcast/broadcastAdapter.js'
import type { AsyncLocalStorage } from 'node:async_hooks'
import type { WirePublishInfo } from '../../wire/publishInfo.js'
import type { CloudflareScale, LocationBucket } from './routing.js'

const PRESENCE_TTL_SECONDS = 90
const PRESENCE_REFRESH_INTERVAL_MS = 30_000

/** Unwrap Cloudflare DO RPC proxy into a plain object.
 *  RPC properties are lazy stubs that must be awaited to resolve their values. */
async function unwrapRpcResult(rpc: Promise<BroadcastPublishResult>): Promise<BroadcastPublishResult> {
  const r = await rpc
  const [seq, timestamp, meta] = await Promise.all([r.seq, r.timestamp, r.meta])
  return { seq, timestamp, ...(meta ? { meta } : undefined) }
}

type BroadcastPublishRequest = {
  key: string
  locationBucket: LocationBucket
  forwarded?: boolean
  doNames?: string[]
  info?: WirePublishInfo
  serialized?: string
  binaryData?: Uint8Array
}

type BroadcastDeliverRequest = {
  key: string
  /** The Durable Object it goes to: it delivers to its own subscribers only. */
  doName: string
  info: WirePublishInfo
  serialized?: string
  binaryData?: Uint8Array
}

type TelefuncBroadcastStub = DurableObjectStub & {
  telefuncBroadcastPublish(request: BroadcastPublishRequest): Promise<BroadcastPublishResult>
  telefuncBroadcastDeliver(request: BroadcastDeliverRequest): Promise<void>
}

type PendingBucketPublish = {
  resolve: (ack: BroadcastPublishResult) => void
  reject: (err: Error) => void
}

type BufferedPublish = {
  send: () => Promise<BroadcastPublishResult>
  bytes: number
  pending: PendingBucketPublish
}

/** KV takes one write a second per key, so a write it refuses is expected. Whether KV took it. */
async function warnRefusedWrite(write: Promise<void>, warning: string): Promise<boolean> {
  try {
    await write
    return true
  } catch (err) {
    assertWarning(false, `${warning} (${String(err)})`, { onlyOnce: false })
    return false
  }
}

/**
 * Hard-capped ring buffer for bucket publishes that arrive before the source bucket setup finishes.
 * This bounds cold-path memory while preserving a contiguous FIFO suffix of pending publishes.
 * Payload-agnostic — each entry carries its own send function (works for both text and binary).
 */
class CloudflareBucketPublishBuffer {
  private readonly entries = new Fifo<BufferedPublish>()
  private totalBytes = 0
  private readonly maxBytes: number
  private isFlushing = false

  constructor(maxBytes: number) {
    assert(maxBytes > 0, 'Cloudflare bucket publish buffer size must be > 0.')
    this.maxBytes = maxBytes
  }

  /** A caller can reuse a binary buffer after publishing, so copy it once admitted. */
  push(
    data: string | Uint8Array,
    send: (data: string | Uint8Array) => Promise<BroadcastPublishResult>,
  ): Promise<BroadcastPublishResult> {
    const bytes = channelMemory.heldFrameBytes(typeof data === 'string' ? utf8ByteLength(data) : data.byteLength)
    return new Promise((resolve, reject) => {
      const pending = { resolve, reject }
      if (!this.admit(bytes, pending)) return
      let held = data
      if (typeof data !== 'string') held = new Uint8Array(data)
      this.entries.push({ send: () => send(held), bytes, pending })
      this.totalBytes += bytes
      this.evict()
    })
  }

  get flushing(): boolean {
    return this.isFlushing
  }

  async flush(): Promise<void> {
    if (this.isFlushing) return
    this.isFlushing = true
    try {
      // Each leaves before its send: eviction and clear() are for what still waits, and its send holds its bytes.
      for (let entry = this.entries.shift(); entry !== undefined; entry = this.entries.shift()) {
        this.totalBytes -= entry.bytes
        try {
          const ack = await entry.send()
          entry.pending.resolve(ack)
        } catch (err) {
          entry.pending.reject(toError(err))
        }
      }
    } finally {
      this.isFlushing = false
    }
  }

  clear(): void {
    for (let entry = this.entries.shift(); entry !== undefined; entry = this.entries.shift()) {
      entry.pending.reject(new Error('Keyed publish was dropped from the Cloudflare bucket buffer'))
    }
    this.totalBytes = 0
  }

  /** Whether an entry of `bytes` fits; one that can't clears the buffer and rejects `pending`. */
  private admit(bytes: number, pending: PendingBucketPublish): boolean {
    if (bytes <= this.maxBytes) return true
    pending.reject(new Error('Keyed publish exceeded the Cloudflare bucket buffer limit during cold-path setup'))
    this.clear()
    return false
  }

  private evict(): void {
    while (this.totalBytes > this.maxBytes) {
      const entry = this.entries.shift()
      // `totalBytes` counts the entries that wait.
      assert(entry !== undefined)
      entry.pending.reject(
        new Error('Keyed publish was evicted from the Cloudflare bucket buffer before bucket setup completed'),
      )
      this.totalBytes -= entry.bytes
    }
  }
}

/** A Durable Object with subscribers on a key here, and its presence. */
type OwnerPresence = {
  subscribers: number
  /** On this owner's Durable Object, whose eviction would stop a shared timer. */
  readonly refreshTimer: ReturnType<typeof setInterval>
  /** Set while KV hasn't written the presence: being written, its subscribers are in effect once it is; refused, they
   *  never are, nor any it gets until a refresh writes it or it has none left. */
  unwritten: Outcome | undefined
}

class MemberBucketState {
  readonly pendingPublishes = new CloudflareBucketPublishBuffer(PUBLISH_HOLD_BYTES)
  /** Presences being written: publishes from here wait for them, so their own subscribers get them. */
  setupsInFlight = 0
  /** Each Durable Object with subscribers on the key here: each has a presence of its own. */
  readonly owners = new Map<string, OwnerPresence>()
}

// ---------------------------------------------------------------------------
// CloudflareBroadcastAuthorityState — wraps DurableObjectState for seq counters
// and authority bucket persistence. One per DO instance, passed to publishToSubscribers.
// ---------------------------------------------------------------------------

class CloudflareBroadcastAuthorityState {
  readonly broadcastCalls = new OrderedStubs<TelefuncBroadcastStub>()
  private readonly state: DurableObjectState
  private authorityPublishChain: Promise<void> = Promise.resolve()
  private readonly keySeqCache = new Map<string, number>()
  private readonly authorityBucketCache = new Map<string, LocationBucket>()

  constructor(state: DurableObjectState) {
    this.state = state
  }

  async getNextKeySeq(key: string): Promise<number> {
    const cachedSeq = this.keySeqCache.get(key)
    const currentSeq = cachedSeq ?? (await this.state.storage.get<number>(`broadcast:${key}:sequence`)) ?? 0
    const nextSeq = currentSeq + 1
    this.keySeqCache.set(key, nextSeq)
    await this.state.storage.put(`broadcast:${key}:sequence`, nextSeq)
    return nextSeq
  }

  async runInAuthorityChain<T>(fn: () => Promise<T>): Promise<T> {
    const previous = this.authorityPublishChain
    const { promise, resolve } = createDeferred()
    this.authorityPublishChain = promise
    await previous
    try {
      return await fn()
    } finally {
      resolve()
    }
  }

  async getOrInitAuthorityBucket(key: string, preferredBucket: LocationBucket): Promise<LocationBucket> {
    const cachedBucket = this.authorityBucketCache.get(key)
    if (cachedBucket) return cachedBucket

    const storageKey = `broadcast:${key}:authority-bucket`
    const stored = await this.state.storage.get<LocationBucket>(storageKey)
    const authorityBucket = stored ?? preferredBucket
    if (stored === undefined) await this.state.storage.put(storageKey, authorityBucket)
    this.authorityBucketCache.set(key, authorityBucket)
    return authorityBucket
  }
}

// ---------------------------------------------------------------------------
// CloudflareBroadcastTransport — per-isolate broadcast transport.
//
// A single CloudflareBroadcastTransport instance exists per worker isolate.
// Multiple Durable Object instances in the same isolate share this transport.
//
// State stored here:
//   - textSubs/binarySubs: local subscriber callbacks by key, each with the DO that owns it
//   - memberStates: per key, the presences of the DOs with subscribers here and the publishes waiting on them
//   - requestOwners: each request a DO received, with its name
//   - locationBucket: set once on first attachIsolateInfo call
// The DO whose code runs is kept in `runningObject` (`runInObject`).
// ---------------------------------------------------------------------------

class CloudflareBroadcastTransport implements BroadcastAdapter {
  private readonly baseInstanceName: string
  private readonly scale: CloudflareScale | undefined
  private bindingName: string | null = null
  private binding: DurableObjectNamespace | null = null
  private kv: KVNamespace | null = null
  private locationBucket: LocationBucket | null = null
  private readonly memberStates = new Map<string, MemberBucketState>()
  /** Each presence's KV write or delete under way, by its key and owner: the next one waits for it. */
  private readonly presenceOperations = new Map<string, Promise<void>>()
  /** Each subscriber with the Durable Object whose context may write to its page. */
  private readonly textSubs = new Map<string, Map<BroadcastOnMessage, string>>()
  private readonly binarySubs = new Map<string, Map<BroadcastBinaryOnMessage, string>>()
  /** Each request a Durable Object received, with its name: a wire it opens is that Durable Object's. */
  private readonly requestOwners = new WeakMap<Request, string>()
  /** Each Durable Object's publishes to each key's authority, which reach it in the order it made them. */
  private readonly authorityCalls = new OrderedStubs<TelefuncBroadcastStub>()
  /** Where it isn't known whose code runs (`runInObject`), the stub to each key's authority of this synchronous run, which
   *  is one Durable Object's: its publishes in one run stay in order. Later runs may be another's, so they get their own. */
  private readonly authorityStubsOfThisRun = new Map<string, TelefuncBroadcastStub>()
  /** The Durable Object whose code runs (`runInObject`); null on a Worker without AsyncLocalStorage. */
  private readonly runningObject: AsyncLocalStorage<string> | null

  constructor({
    baseInstanceName,
    scale,
    runningObject = null,
  }: {
    baseInstanceName: string
    scale?: CloudflareScale
    runningObject?: AsyncLocalStorage<string> | null
  }) {
    this.baseInstanceName = baseInstanceName
    this.scale = scale
    this.runningObject = runningObject
  }

  attachBinding(binding: DurableObjectNamespace, bindingName: string): void {
    this.binding = binding
    this.bindingName = bindingName
  }

  attachKV(kv: KVNamespace): void {
    this.kv = kv
  }

  attachRequest(request: Request, doName: string): void {
    this.requestOwners.set(request, doName)
  }

  /** Runs `run` as the Durable Object `doName`'s code: what it subscribes with no page's wire is `doName`'s. Without
   *  AsyncLocalStorage no scope survives an await, so nothing is kept. */
  runInObject<T>(doName: string, run: () => T): T {
    return this.runningObject ? this.runningObject.run(doName, run) : run()
  }

  attachIsolateInfo(locationBucket: LocationBucket): void {
    assert(
      KNOWN_BROADCAST_BUCKETS.has(locationBucket),
      `attachIsolateInfo received invalid locationBucket "${locationBucket}".`,
    )
    this.locationBucket ??= locationBucket
  }

  // --- KV presence ---

  private requireKV(): KVNamespace {
    assert(this.kv, 'Cloudflare KV binding is not attached. Broadcast requires a KV namespace.')
    return this.kv
  }

  private requireLocationBucket(): LocationBucket {
    assert(this.locationBucket, 'Expected attachIsolateInfo() to be called before subscribe/publish.')
    return this.locationBucket
  }

  private getPresenceKey(key: string, owner: string): string {
    return `tfps:${encodeURIComponent(key)}:${this.locationBucket}:${owner}`
  }

  private getPresencePrefix(key: string): string {
    return `tfps:${encodeURIComponent(key)}:`
  }

  /** Writes `owner`'s presence again; once KV takes it, a refusal of that presence is no longer its subscribers'
   *  outcome. One its owner got after leaving and coming back meanwhile is a presence the write didn't make. */
  private async refreshPresence(key: string, owner: string, presence: OwnerPresence): Promise<void> {
    const { unwritten } = presence
    const wrote = await this.warnRefusedPresence(key, this.writePresence(key, owner))
    if (wrote && unwritten?.failure && presence.unwritten === unwritten) presence.unwritten = undefined
  }

  private writePresence(key: string, owner: string): Promise<void> {
    return this.inPresenceOrder(key, owner, (kv, presenceKey) =>
      kv.put(presenceKey, owner, { expirationTtl: PRESENCE_TTL_SECONDS }),
    )
  }

  /** Runs `operation` on `owner`'s presence once every write and delete asked of it before has settled, so they go to
   *  KV in the order asked: the delete of an owner that left after a write still under way, and the write of one that
   *  came back after a delete still under way, which its subscribers' `opened` so waits for. An operation that throws at
   *  once fails as one KV refuses does. */
  private inPresenceOrder(
    key: string,
    owner: string,
    operation: (kv: KVNamespace, presenceKey: string) => Promise<void>,
  ): Promise<void> {
    // Its KV name is formed in the operation too: `encodeURIComponent` throws on a key with a lone surrogate.
    const presence = JSON.stringify([key, owner])
    const previous = this.presenceOperations.get(presence)
    const run = async () => {
      await previous?.catch(() => {})
      try {
        await operation(this.requireKV(), this.getPresenceKey(key, owner))
      } finally {
        // A later operation may already own this presence's tail.
        if (this.presenceOperations.get(presence) === done) this.presenceOperations.delete(presence)
      }
    }
    const done = run()
    this.presenceOperations.set(presence, done)
    return done
  }

  private warnRefusedPresence(key: string, write: Promise<void>): Promise<boolean> {
    return warnRefusedWrite(
      write,
      `KV refused to record that this Durable Object has subscribers to the Broadcast key ${JSON.stringify(key)}, so they may miss publishes made on other Durable Objects until a later write of that record succeeds`,
    )
  }

  private async deletePresence(key: string, owner: string): Promise<void> {
    await warnRefusedWrite(
      this.inPresenceOrder(key, owner, (kv, presenceKey) => kv.delete(presenceKey)),
      `KV refused to remove the record that this Durable Object has subscribers to the Broadcast key ${JSON.stringify(key)}, so publishes to that key may still reach this Durable Object until the record expires, ${PRESENCE_TTL_SECONDS} s after its last write`,
    )
  }

  private async listPresenceByBucket(key: string): Promise<Map<LocationBucket, string[]>> {
    const kv = this.requireKV()
    const prefix = this.getPresencePrefix(key)
    const result = new Map<LocationBucket, string[]>()
    let cursor: string | undefined

    do {
      const list = await kv.list({ prefix, cursor })
      for (const entry of list.keys) {
        const suffix = entry.name.slice(prefix.length)
        const sepIdx = suffix.indexOf(':')
        if (sepIdx === -1) continue
        const bucket = suffix.slice(0, sepIdx) as LocationBucket
        const doName = suffix.slice(sepIdx + 1)
        let doNames = result.get(bucket)
        if (!doNames) {
          doNames = []
          result.set(bucket, doNames)
        }
        doNames.push(doName)
      }
      cursor = list.list_complete ? undefined : list.cursor
    } while (cursor)

    return result
  }

  // --- Local subscriber tracking ---

  private hasLocalCallbacks(key: string): boolean {
    const text = this.textSubs.get(key)
    if (text && text.size > 0) return true
    const binary = this.binarySubs.get(key)
    return binary !== undefined && binary.size > 0
  }

  /** The Durable Object that may write to a subscriber's page: its wire's; else the one whose code subscribes, where
   *  the page will be, as a call and its page's wire reach one object. */
  ownerOf(wireRequest: Request | undefined): string {
    if (!wireRequest) return this.requireRunningObject()
    const owner = this.requestOwners.get(wireRequest)
    assert(owner, 'a wire opened by a request no Durable Object received')
    return owner
  }

  /** The Durable Object whose code runs (`runInObject`). */
  private requireRunningObject(): string {
    assertUsage(
      this.runningObject,
      'Broadcast on Cloudflare finds the Durable Object its server-side subscriber runs in through AsyncLocalStorage: ' +
        // spellcheck-ignore  nodejs_als is Cloudflare's AsyncLocalStorage compatibility flag
        'add "nodejs_als" to the compatibility_flags of your wrangler.jsonc',
    )
    const doName = this.runningObject.getStore()
    assertUsage(
      doName !== undefined,
      'Broadcast on Cloudflare subscribes on the server only in code a Durable Object runs: a telefunction, or a channel or broadcast callback',
    )
    return doName
  }

  /** Adds `onMessage` to `subsByKey` under `key`, with its owner's presence, which it is in effect once KV wrote, and
   *  never where KV refused it. */
  private addSubscriber<OnMessage>(
    subsByKey: Map<string, Map<OnMessage, string>>,
    key: string,
    onMessage: OnMessage,
    wireRequest: Request | undefined,
  ): Listening {
    this.requireLocationBucket()
    const owner = this.ownerOf(wireRequest)
    let subs = subsByKey.get(key)
    if (!subs) {
      subs = new Map()
      subsByKey.set(key, subs)
    }
    // A function subscribed again keeps its one entry and its one presence count, and either unsubscribe removes it.
    const entryOwner = subs.get(onMessage) ?? owner
    if (!subs.has(onMessage)) {
      subs.set(onMessage, owner)
      this.ensurePresence(key, owner)
    }
    const unsubscribe = () => {
      const current = subsByKey.get(key)
      const entryOwner = current?.get(onMessage)
      if (!current || entryOwner === undefined) return
      current.delete(onMessage)
      if (current.size === 0) subsByKey.delete(key)
      this.releasePresence(key, entryOwner)
    }
    // Its entry holds a presence count of its owner's, which `ensurePresence` set up.
    const member = this.memberStates.get(key)
    assert(member)
    const presence = member.owners.get(entryOwner)
    assert(presence)
    return { unsubscribe, opened: presence.unwritten }
  }

  // --- BroadcastAdapter interface ---

  subscribe(key: string, onMessage: BroadcastOnMessage, wireRequest?: Request): Listening {
    return this.addSubscriber(this.textSubs, key, onMessage, wireRequest)
  }

  subscribeBinary(key: string, onMessage: BroadcastBinaryOnMessage, wireRequest?: Request): Listening {
    return this.addSubscriber(this.binarySubs, key, onMessage, wireRequest)
  }

  publish(key: string, serialized: string): Promise<BroadcastPublishResult> {
    return this.publishValue(key, serialized)
  }

  publishBinary(key: string, data: Uint8Array): Promise<BroadcastPublishResult> {
    return this.publishValue(key, data)
  }

  private publishValue(key: string, data: string | Uint8Array): Promise<BroadcastPublishResult> {
    const member = this.memberStates.get(key)
    const locationBucket = this.requireLocationBucket()
    const send = (value: string | Uint8Array) => {
      const request: BroadcastPublishRequest = { key, locationBucket }
      if (typeof value === 'string') request.serialized = value
      else request.binaryData = value
      return unwrapRpcResult(this.callAuthority(key, locationBucket, (stub) => stub.telefuncBroadcastPublish(request)))
    }
    if (member && (member.setupsInFlight > 0 || member.pendingPublishes.flushing)) {
      return member.pendingPublishes.push(data, send)
    }
    return send(data)
  }

  /**
   * Fans out one keyed publish from either a key authority or a bucket coordinator.
   *
   * Non-forwarded: reads KV presence, sequences through authority, forwards to bucket coordinators.
   * Forwarded: delivers to listed DO names without reading KV again.
   */
  async publishToSubscribers(
    authorityState: CloudflareBroadcastAuthorityState,
    request: BroadcastPublishRequest,
  ): Promise<BroadcastPublishResult> {
    const { key, locationBucket, serialized, binaryData, forwarded = false } = request

    if (forwarded) {
      assert(request.info, 'Forwarded publish must include info')
      const info = request.info
      const doNames = request.doNames ?? []
      await Promise.all(
        doNames.map((doName) =>
          authorityState.broadcastCalls.call(
            doName,
            () => this.getBoundStub(doName),
            (stub) => stub.telefuncBroadcastDeliver({ key, doName, serialized, binaryData, info }),
          ),
        ),
      )
      return { seq: info.seq, timestamp: info.timestamp }
    }

    const [authorityBucket, seq, presenceByBucket] = await authorityState.runInAuthorityChain(() =>
      Promise.all([
        authorityState.getOrInitAuthorityBucket(key, locationBucket),
        authorityState.getNextKeySeq(key),
        this.listPresenceByBucket(key),
      ]),
    )

    const timestamp = Date.now()
    const info = { seq, timestamp }
    const activeBuckets = Array.from(presenceByBucket.keys())
    await Promise.all(
      Array.from(presenceByBucket, ([activeBucket, doNames]) => {
        const coordinator = this.getBucketCoordinatorName(key, activeBucket)
        return authorityState.broadcastCalls.call(
          coordinator,
          () => this.getBoundStub(coordinator, activeBucket),
          (stub) =>
            stub.telefuncBroadcastPublish({
              key,
              serialized,
              binaryData,
              forwarded: true,
              locationBucket: activeBucket,
              doNames,
              info,
            }),
        )
      }),
    )
    return { seq, timestamp, meta: { authorityBucket, fanoutBuckets: activeBuckets } }
  }

  /**
   * Delivers a publish to the subscribers here of the Durable Object `request.doName`, which the RPC went to.
   */
  deliverToLocal({ key, doName, serialized, binaryData, info }: BroadcastDeliverRequest): void {
    if (serialized !== undefined) deliverToOwned(this.textSubs.get(key), doName, serialized, info)
    if (binaryData !== undefined) deliverToOwned(this.binarySubs.get(key), doName, binaryData, info)
  }

  // --- Private ---

  private ensurePresence(key: string, owner: string): void {
    let memberState = this.memberStates.get(key)
    if (!memberState) {
      memberState = new MemberBucketState()
      this.memberStates.set(key, memberState)
    }
    const presence = memberState.owners.get(owner)
    if (presence) presence.subscribers++
    else void this.initializePresence(key, memberState, owner)
  }

  private releasePresence(key: string, owner: string): void {
    const memberState = this.memberStates.get(key)
    // Its subscriber was still there, so the key's state is too.
    assert(memberState)
    const presence = memberState.owners.get(owner)
    assert(presence)
    if (--presence.subscribers === 0) {
      clearInterval(presence.refreshTimer)
      memberState.owners.delete(owner)
      void this.deletePresence(key, owner)
    }
    this.teardownPresenceIfEmpty(key)
  }

  private teardownPresenceIfEmpty(key: string): void {
    if (this.hasLocalCallbacks(key)) return
    const memberState = this.memberStates.get(key)
    if (!memberState) return

    // The setup in flight tears it down once done, if no subscriber came meanwhile.
    if (memberState.setupsInFlight > 0 || memberState.pendingPublishes.flushing) return

    this.memberStates.delete(key)
  }

  private async initializePresence(key: string, memberState: MemberBucketState, owner: string): Promise<void> {
    memberState.setupsInFlight++
    const unwritten = new Outcome()
    const presence: OwnerPresence = {
      subscribers: 1,
      refreshTimer: setInterval(() => void this.refreshPresence(key, owner, presence), PRESENCE_REFRESH_INTERVAL_MS),
      unwritten,
    }
    memberState.owners.set(owner, presence)
    const written = this.writePresence(key, owner)
    void unwritten.follow(written)
    const wrote = await this.warnRefusedPresence(key, written)
    memberState.setupsInFlight--
    // A refused write stays its owner's outcome until the refresh below writes it.
    if (wrote && presence.unwritten === unwritten) presence.unwritten = undefined
    if (memberState.setupsInFlight > 0) return

    await memberState.pendingPublishes.flush()

    this.teardownPresenceIfEmpty(key)
  }

  private getBucketCoordinatorName(key: string, locationBucket: LocationBucket): string {
    const bucketShardCount = getBucketCoordinatorScale(this.scale, locationBucket)
    const bucketShardOrdinal = getDeterministicKeyBucketIndex(key, bucketShardCount)
    return `${this.baseInstanceName}:broadcast:${locationBucket}:${bucketShardOrdinal}`
  }

  /** Calls `key`'s authority. A Durable Object's calls share a stub while one is in flight, as all of a Durable Object's
   *  requests run in one I/O context, and Cloudflare delivers one stub's calls in call order. */
  private callAuthority<T>(
    key: string,
    locationHint: DurableObjectLocationHint,
    invoke: (stub: TelefuncBroadcastStub) => Promise<T>,
  ): Promise<T> {
    const open = () => this.getBoundStub(`${this.baseInstanceName}:broadcast:authority:${key}`, locationHint)
    const sender = this.runningObject?.getStore()
    if (sender === undefined) return invoke(this.authorityStubOfThisRun(key, open))
    return this.authorityCalls.call(JSON.stringify([sender, key]), open, invoke)
  }

  private authorityStubOfThisRun(key: string, open: () => TelefuncBroadcastStub): TelefuncBroadcastStub {
    let stub = this.authorityStubsOfThisRun.get(key)
    if (!stub) {
      if (this.authorityStubsOfThisRun.size === 0) queueMicrotask(() => this.authorityStubsOfThisRun.clear())
      stub = open()
      this.authorityStubsOfThisRun.set(key, stub)
    }
    return stub
  }

  private getBoundStub(instanceName: string, locationHint?: DurableObjectLocationHint): TelefuncBroadcastStub {
    assert(this.binding, `Missing Cloudflare Durable Object binding "${this.bindingName ?? 'unknown'}".`)
    return this.binding.get(
      this.binding.idFromName(instanceName),
      locationHint ? { locationHint } : undefined,
    ) as TelefuncBroadcastStub
  }
}

/** Calls each of `subs` the Durable Object `doName` owns with `payload`. */
function deliverToOwned<T>(
  subs: Map<(payload: T, info: WirePublishInfo, delivery?: BroadcastDelivery) => void, string> | undefined,
  doName: string,
  payload: T,
  info: WirePublishInfo,
): void {
  if (subs === undefined) return
  const delivery: BroadcastDelivery = { body: undefined }
  for (const [cb, owner] of subs) if (owner === doName) cb(payload, info, delivery)
}
