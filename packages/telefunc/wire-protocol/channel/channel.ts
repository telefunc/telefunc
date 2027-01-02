export {
  invokeChannelListener,
  invokeChannelListeners,
  stringifyValue,
  serializeBoundedAbortReason,
  unsubscribeOf,
  neverOpened,
  Outcome,
  LOSSY_WITH_ACK_TEXT,
}
export type {
  AbortReason,
  AbortReasonLimit,
  ChannelBase,
  ChannelShield,
  MessageSchema,
  ClientChannel,
  ChannelCloseCallback,
  ChannelCloseOptions,
  ChannelCloseResult,
  ChannelData,
  ChannelAck,
  ChannelPublishAck,
  ChannelPublishInfo,
  BroadcastPublishOptions,
  ChannelListener,
  ChannelBinaryListener,
  BroadcastListener,
  BroadcastBinaryListener,
  BroadcastListenerByKind,
  BroadcastListeners,
  Unsubscribe,
}

import type { TELEFUNC_SHIELDS } from '../../node/shared/transformer/shields/compiler/shieldKey.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { isObject } from '../../utils/isObject.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { toError } from '../../utils/toError.js'
import type { SchemaFor, ShieldArg } from '../../node/server/shield/schema/StandardSchema.js'
import { assertUsage } from '../../utils/assert.js'
import { isPromise } from '../../utils/isPromise.js'
import type { Listeners, Registration } from '../../utils/Listeners.js'
import { ChannelOverflowError } from './channelErrors.js'
import { createDeferred, type Deferred } from '../../utils/createDeferred.js'

type ChannelData<T> = [T] extends [never] ? never : T extends (data: infer D) => any ? D : T
type ChannelAck<T> = [T] extends [never] ? never : T extends (data: any) => infer R ? Awaited<R> : unknown

// Infer a field map directly from T, and check a function's schema against its message.
type MessageSchema<T> = (SchemaFor<T> | ShieldArg) & SchemaFor<ChannelData<T>>

/** Metadata delivered to broadcast subscribers alongside each message. */
type ChannelPublishInfo = {
  key: string
  /** Per-key counter: 1 more per publish while the key has a subscriber. A jump can mean
   *  missed messages. Orders text and binary publishes together for a key. The initial
   *  value depends on the backend. Redis failover can rewind it. */
  seq: number
  /** Server timestamp, Unix epoch milliseconds. */
  timestamp: number
}
type ChannelPublishAck = ChannelPublishInfo

/** The options of a broadcast's `publish()` and `publishBinary()`. */
type BroadcastPublishOptions = {
  /**
   * Where only the newest message matters: a client that keeps up gets every message, and
   * one that falls behind misses older queued messages to make room for newer ones, with
   * `info.seq` jumping over what it missed. Its channel closes with
   * `ChannelOverflowError` if even the newest message cannot fit. A message without it
   * reaches every client, after the lossy ones published on the key before it.
   *
   * https://telefunc.com/channel#lossy-broadcast
   *
   * @default false
   */
  lossy?: boolean
}

/** Invoke a fire-and-forget listener while routing both thrown and rejected failures.
 *  Returns what `handleError` returned for a synchronous throw only, which a caller can
 *  use to stop iterating; a rejection can't stop it. */
function invokeChannelListener<Args extends unknown[]>(
  listener: (...args: Args) => unknown,
  args: Args,
  handleError: (error: unknown) => boolean | void,
): boolean | void {
  try {
    const result = listener(...args)
    // Any thenable: an ORM's query runs only once `then()` or `catch()` is called on it.
    if (isPromise(result)) void result.catch(handleError)
  } catch (error) {
    return handleError(error)
  }
}

/** `call(listener, arg)` for each of `listeners` still registered, each failure routed as
 *  `invokeChannelListener` routes it. True where `handleError` returned true for a
 *  synchronous throw, which ends the walk. */
function invokeChannelListeners<L, A>(
  listeners: readonly Registration<L>[],
  call: (listener: L, arg: A) => unknown,
  arg: A,
  handleError: (error: unknown) => boolean | void,
): boolean {
  for (const { listener } of listeners) {
    if (listener === null) continue
    try {
      const result = call(listener, arg)
      if (isPromise(result)) void result.catch(handleError)
    } catch (error) {
      if (handleError(error)) return true
    }
  }
  return false
}

/** What `send(data, { lossy: true, ack: true })` throws, on either end. */
const LOSSY_WITH_ACK_TEXT =
  "`lossy` can't be combined with `ack: true`: a newer send may take this one's place, so it gets no answer. Send it without `lossy` to get its answer."

/** What `stringifyValue()` serializes: `send()` and `publish()`'s data, the answer of a listener or of a function that a
 *  telefunction returned, an abort reason. */
type ValueBy = 'send' | 'publish' | 'answer' | 'returned' | 'abort'
const REFUSED: Record<ValueBy, (which: string) => string> = {
  send: (which) =>
    `\`send()\` serializes its data as JSON, which turns ${which} into a plain object. Bytes go through \`sendBinary()\`, which takes a \`Uint8Array\`.`,
  publish: (which) =>
    `\`publish()\` serializes its data as JSON, which turns ${which} into a plain object. Bytes go through \`publishBinary()\`, which takes a \`Uint8Array\`.`,
  answer: (which) =>
    `A listener's answer is serialized as JSON, which turns ${which} into a plain object. Answer with a value JSON holds, or send the bytes with \`sendBinary()\` and answer with a reference to them.`,
  returned: (which) =>
    `A function that a telefunction returned can only answer with plain data, not with ${which}. A telefunction itself can return channels, streams, files, live results, and the like.`,
  abort: (which) =>
    `An abort reason is serialized as JSON, which turns ${which} into a plain object. Abort with a plain value, such as a string or a code.`,
}

/** Serializes channel data as JSON, inside `frame` when given, and refuses nested binary values during the same pass, and
 *  those that `isRefused` finds. */
function stringifyValue(
  value: unknown,
  by: ValueBy,
  frame: unknown = value,
  isRefused: (value: unknown) => boolean = () => false,
): string {
  return stringify(frame, {
    replacer(key, slot) {
      if (!isObjectOrFunction(slot)) return undefined
      if (!ArrayBuffer.isView(slot) && !isBytes(slot) && !isRefused(slot)) return undefined
      let name = toTag.call(slot).slice('[object '.length, -1)
      let at: string | null = null
      // Report the invalid bytes even if identifying their type or path throws.
      try {
        name = slot.constructor.name || name
        if (slot !== value) at = pathOf(value, this, key)
      } catch {}
      const refuse = REFUSED[by]
      if (slot === value) assertUsage(false, refuse(`this \`${name}\``))
      if (at === null) assertUsage(false, refuse(`a \`${name}\` in it`))
      assertUsage(false, refuse(`the \`${name}\` at \`${at}\``))
    },
  })
}

/** If the reason cannot be serialized, the channel aborts without it and reports the serialization error. */
function serializeAbortReason(reason: unknown): AbortReason {
  try {
    return { value: reason, serialized: stringifyValue(reason, 'abort'), refusal: null }
  } catch (error) {
    return { value: undefined, serialized: stringifyValue(undefined, 'abort'), refusal: { error } }
  }
}
type AbortReason = { value: unknown; serialized: string; refusal: { error: unknown } | null }

/** The most an end takes of an abort reason: `max` of what `bytesOf` counts for it, and what that limit is. */
type AbortReasonLimit = { max: number; bytesOf: (serialized: string) => number; what: string }

/** If the serialized reason exceeds the limit, both ends abort without it and the caller receives the refusal. */
function serializeBoundedAbortReason(value: unknown, limit: AbortReasonLimit): AbortReason {
  const reason = serializeAbortReason(value)
  const bytes = limit.bytesOf(reason.serialized)
  if (reason.refusal || bytes <= limit.max) return reason
  const error = new ChannelOverflowError(
    `abort(): the value is ${bytes} bytes, more than ${limit.what} (${limit.max} bytes), so the channel ended without it`,
  )
  return { value: undefined, serialized: serializeAbortReason(undefined).serialized, refusal: { error } }
}

const toTag = Object.prototype.toString
const BYTES_TAGS = new Set(['[object ArrayBuffer]', '[object SharedArrayBuffer]', '[object Blob]', '[object File]'])
/** Recognizes binary objects from any realm and skips the tag check for local plain objects and arrays. */
function isBytes(value: object): boolean {
  const proto = Object.getPrototypeOf(value)
  if (proto === Object.prototype || proto === Array.prototype) return false
  return BYTES_TAGS.has(toTag.call(value))
}

/** Finds a property path through data properties so formatting a refusal never invokes an app getter. */
function pathOf(value: unknown, holder: object, key: string): string | null {
  const seen = new Set<object>()
  const step = (path: string | undefined, at: object, key: string): string => {
    if (Array.isArray(at)) return `${path ?? ''}[${Number(key)}]`
    if (path === undefined) return key
    return `${path}.${key}`
  }
  const search = (at: unknown, path?: string): string | null => {
    if (!isObject(at) || seen.has(at)) return null
    seen.add(at)
    if (at === holder) return step(path, at, key)
    for (const k of Object.keys(at)) {
      const field = Object.getOwnPropertyDescriptor(at, k)
      if (!field || !Object.hasOwn(field, 'value')) continue
      const found = search(field.value, step(path, at, k))
      if (found !== null) return found
    }
    return null
  }
  return search(value)
}

type ChannelListenReturn<T> = [T] extends [never]
  ? void
  : T extends (data: any) => infer R
    ? Awaited<R> | void | Promise<Awaited<R> | void>
    : unknown | Promise<unknown> | void
type ChannelListener<T> = (data: ChannelData<T>) => ChannelListenReturn<T>
type ChannelBinaryListener = (data: Uint8Array) => unknown | Promise<unknown>
/** Callback for `Broadcast.subscribe()` — receives message data and publish info. */
type BroadcastListener<T> = (data: ChannelData<T>, info: ChannelPublishInfo) => ChannelListenReturn<T>
/** Callback for `Broadcast.subscribeBinary()` — receives raw binary data and publish info. */
type BroadcastBinaryListener = (data: Uint8Array, info: ChannelPublishInfo) => unknown | Promise<unknown>
type BroadcastListenerByKind<T> = { text: BroadcastListener<T>; binary: BroadcastBinaryListener }
/** A broadcast's local listeners, by kind. */
type BroadcastListeners<T> = { [K in keyof BroadcastListenerByKind<T>]: Listeners<BroadcastListenerByKind<T>[K]> }
/** Removes the listener, as aborting its `signal` does. `opened` resolves once the
 *  listener is in effect, at once for `listen()`, or once you remove it while its channel
 *  is open, and rejects where its channel closes before the subscription takes effect.
 *
 *  https://telefunc.com/channel#broadcastchannel-methods */
type Unsubscribe = (() => void) & { readonly opened: Promise<void> }
type ChannelCloseOptions = {
  timeout?: number
}
/** A graceful close resolves with `null`. All other closes resolve with their error.
 * https://telefunc.com/channel#errors
 */
type ChannelCloseResult = Error | null
/** Called once with `null` during a graceful close or with the error that ended the channel. Await `closed` for the final result.
 * https://telefunc.com/channel#channel-methods
 */
type ChannelCloseCallback = (err: Error | null) => void | Promise<void>

/** The channel surface both ends share: `TOut` is what this end sends, `TIn` what it receives, each a message type or a
 *  `(message) => answer` signature. */
type ChannelBase<TOut = unknown, TIn = unknown, TDefault extends boolean = false> = {
  readonly id: string
  readonly isClosed: boolean
  /** True from open until close, except while the other side can't be reached. */
  readonly isConnected: boolean
  readonly opened: Promise<void>
  /** Resolves with `null` after a graceful close or with the error that ended the channel.
   * https://telefunc.com/channel#errors
   */
  readonly closed: Promise<ChannelCloseResult>
  messages(options?: { signal?: AbortSignal }): AsyncIterableIterator<
    { type: 'text'; data: ChannelData<TIn> } | { type: 'binary'; data: Uint8Array }
  >
  /** Default send. Returns `Promise<ack>` when `TDefault = true`, otherwise `Promise<void>`.
   *  Serializes `data` as JSON: bytes go through `sendBinary()`. */
  send(data: ChannelData<TOut>): TDefault extends true ? Promise<ChannelAck<TOut>> : Promise<void>
  /** Per-send ack opt-in — always returns `Promise<ack>`. */
  send(data: ChannelData<TOut>, opts: { ack: true }): Promise<ChannelAck<TOut>>
  /** Per-send ack opt-out — always returns `Promise<void>`. */
  send(data: ChannelData<TOut>, opts: { ack: false }): Promise<void>
  /** A receiver that falls behind skips to the newest message. This send can reject with `ChannelOverflowError` and cannot request an acknowledgement.
   * https://telefunc.com/channel#channel-methods
   */
  send(data: ChannelData<TOut>, opts: { lossy: true; ack?: false }): Promise<void>
  sendBinary(data: Uint8Array): Promise<void>
  sendBinary(data: Uint8Array, opts: { ack: true }): Promise<unknown>
  sendBinary(data: Uint8Array, opts: { ack: false }): Promise<void>
  /** A receiver that falls behind skips to the newest binary message. This send can reject with `ChannelOverflowError` and cannot request an acknowledgement.
   * https://telefunc.com/channel#channel-methods
   */
  sendBinary(data: Uint8Array, opts: { lossy: true; ack?: false }): Promise<void>
  /** Listens for messages and optionally returns an acknowledgement to the sender. The returned function removes the listener.
   * https://telefunc.com/channel#channel-methods
   */
  listen(callback: ChannelListener<TIn>, options?: { signal?: AbortSignal }): Unsubscribe
  listenBinary(callback: ChannelBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe
  /** Registers a close callback and returns a function that removes it. A graceful close waits for the callback's promise within its timeout.
   * https://telefunc.com/channel#channel-methods
   */
  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void
  /** Called when the channel opens. Returns a function that removes the callback. */
  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** The other side became unreachable: the channel stays open, and what it sends waits.
   *  Returns a function that removes the callback. */
  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** The other side is back, and what waited is sent. Returns a function that removes the callback. */
  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** `isConnected` or `isClosed` changed. Returns a function that removes the callback.
   * https://telefunc.com/channel#reconnection
   */
  onChange(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** Closes gracefully, within `timeout` (5 s by default), and resolves with how the channel ended, as `closed` does. */
  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult>
  abort(): void
  abort(abortValue: unknown, message?: string): void
}

/** The message and the answer sent by the page (`data`, `ack`) and by the server (`serverMessage`, `serverAck`).
 * https://telefunc.com/channel#typescript
 */
type ChannelShield<ClientToServer, ServerToClient> = {
  readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<ClientToServer>
    ack: ChannelAck<ServerToClient>
    serverMessage: ChannelData<ServerToClient>
    serverAck: ChannelAck<ClientToServer>
  }
}

/** Client-side channel. `ClientToServer` = messages the client sends; `ServerToClient` = messages the client receives. */
type ClientChannel<ClientToServer = unknown, ServerToClient = unknown, TDefault extends boolean = false> = ChannelBase<
  ClientToServer,
  ServerToClient,
  TDefault
> &
  ChannelShield<ClientToServer, ServerToClient>

/** Records the first outcome of opening or removing a listener. */
class Outcome {
  private outcome: true | Error | undefined = undefined
  private waiting: Deferred<void> | undefined = undefined
  /** Settles as `until` does: followed only once `opened` is read. */
  private readonly until: Outcome | undefined

  constructor(until?: Outcome) {
    this.until = until
  }

  /** One that failed with `err`. */
  static failed(err: Error): Outcome {
    const outcome = new Outcome()
    outcome.settle(err)
    return outcome
  }

  /** The error it settled with, where it did. */
  get failure(): Error | undefined {
    return this.outcome === true ? undefined : this.outcome
  }

  settle(outcome: true | Error): void {
    if (this.outcome !== undefined) return
    this.outcome = outcome
    if (outcome === true) this.waiting?.resolve()
    else this.waiting?.reject(outcome)
  }

  get promise(): Promise<void> {
    if (this.outcome === true) return OPENED
    if (this.waiting === undefined) {
      this.waiting = createDeferred()
      // A failure nobody reads raises no unhandled rejection.
      this.waiting.promise.catch(() => {})
      if (this.outcome !== undefined) this.waiting.reject(this.outcome)
      else if (this.until) void this.follow(this.until.promise)
    }
    return this.waiting.promise
  }

  /** Settles as `promise` does: where a backend's `opened` is observed once, or a listener's once it is read. */
  async follow(promise: Promise<void>): Promise<void> {
    try {
      await promise
    } catch (err) {
      return this.settle(toError(err))
    }
    this.settle(true)
  }
}

/** What the `opened` of every listener in effect at once is. */
const OPENED = Promise.resolve()

/** `remove` with `opened`, read through a getter: in effect at once without `outcome`. */
function unsubscribeOf(remove: () => void, outcome?: Outcome): Unsubscribe {
  const opened = outcome ? () => outcome.promise : () => OPENED
  return Object.defineProperty(remove, 'opened', { get: opened, enumerable: true, configurable: true }) as Unsubscribe
}

/** The remover of a listener added once its channel ended, which registered nothing: its `opened` rejects with `err`. */
function neverOpened(err: Error): Unsubscribe {
  return unsubscribeOf(() => {}, Outcome.failed(err))
}
