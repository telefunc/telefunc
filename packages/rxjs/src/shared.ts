export {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  MSG,
  OBS_MSG,
  wireSourceSubject,
  wireProxySubject,
  wireSourceObservable,
  wireProxyObservable,
  swallowedErrors,
  markSwallowed,
  isRxSubject,
}
export type {
  ObservableMetadata,
  SubjectMetadata,
  ObservableContract,
  SubjectContract,
  SubjectMessage,
  ObservableMessage,
}

import type { TypeContract, ChannelBase, ShieldValidators } from 'telefunc'
import { Abort } from 'telefunc/client'
import { tetherTo, untether } from 'telefunc/__internal'
import { Observable, Subject, isObservable, type Observer, type Subscriber, type Subscription } from 'rxjs'
import { isObject } from './isObject.js'
import { assert } from './assert.js'

/** WeakSet of errors that `onUnhandledError` handlers may use to suppress
 *  telefunc-originated errors. Populated by markSwallowed() before any call
 *  to subject.error()/sub.error() in the wire layer. */
const swallowedErrors = new WeakSet<object>()
function markSwallowed(err: unknown) {
  assert(isObject(err))
  swallowedErrors.add(err)
}

const SERIALIZER_PREFIX_OBSERVABLE = '!TelefuncObservable:'
const SERIALIZER_PREFIX_SUBJECT = '!TelefuncSubject:'

// Not `instanceof Subject`: bundlers like Next.js can load two copies of `rxjs` in one process (rxjs's own `isObservable()` is duck-typed too)
function isRxSubject(value: unknown): value is Subject<unknown> {
  return isObservable(value) && typeof (value as Subject<unknown>).next === 'function'
}

type ObservableMetadata = {
  channelId: string
}

type SubjectMetadata = {
  channelId: string
}

type ObservableContract = TypeContract<Observable<unknown>, Observable<unknown>, ObservableMetadata>
type SubjectContract = TypeContract<Subject<unknown>, Subject<unknown>, SubjectMetadata>

// === Subject protocol ===

const MSG = {
  SUBSCRIBE: 's',
  UNSUBSCRIBE: 'u',
  NEXT: 'n',
  ERROR: 'e',
  COMPLETE: 'c',
} as const

type SubjectMessage =
  | { t: typeof MSG.SUBSCRIBE }
  | { t: typeof MSG.UNSUBSCRIBE }
  | { t: typeof MSG.NEXT; v: unknown }
  | { t: typeof MSG.ERROR }
  | { t: typeof MSG.COMPLETE }

// === Observable protocol ===

const OBS_MSG = {
  SUBSCRIBE: 's',
  UNSUBSCRIBE: 'u',
  NEXT: 'n',
  ERROR: 'e',
  COMPLETE: 'c',
} as const

type ObservableMessage =
  | { t: typeof OBS_MSG.SUBSCRIBE; id: number }
  | { t: typeof OBS_MSG.UNSUBSCRIBE; id: number }
  | { t: typeof OBS_MSG.NEXT; id: number; v: unknown }
  | { t: typeof OBS_MSG.ERROR; id: number }
  | { t: typeof OBS_MSG.COMPLETE; id: number }

// === Subject wiring ===

type SubjectChannel = ChannelBase<SubjectMessage, SubjectMessage>

/**
 * Wire the SOURCE Subject (replacer side — owns the original Subject).
 *
 * It gets what the remote side emits, and one subscription forwards its values while the remote side is subscribed.
 * On channel close, only that subscription ends: other channels can share the Subject, so whether an error ends it too
 * is up to the caller.
 */
function wireSourceSubject(subject: Subject<unknown>, channel: SubjectChannel, validators?: ShieldValidators) {
  /** From the call of `close()` on, nothing more comes in: neither a value nor a new subscription to forward to. */
  const wire: WireState = { closing: false, remoteSub: null }
  const receive = receiveInto(subject, channel, wire, validators)
  /** What came from the remote side, until the Subject emits it: that isn't sent back, but what the app answers is. */
  let received: SubjectMessage | null = null
  const takeEcho = (msg: SubjectMessage) => {
    if (!received || !isSame(received, msg)) return false
    received = null
    return true
  }

  channel.listen((msg) => {
    switch (msg.t) {
      case MSG.SUBSCRIBE:
        if (wire.closing || wire.remoteSub) break
        wire.remoteSub = subject.subscribe(sendTo(channel, takeEcho))
        break
      case MSG.UNSUBSCRIBE:
        stopForwarding(wire)
        break
      default:
        received = msg
        try {
          receive(msg)
        } finally {
          received = null
        }
    }
  })

  channel.onClose(() => stopForwarding(wire))

  return wireLifetime(channel, wire)
}

/** Wire the PROXY Subject (reviver side — stands for the Subject at the channel's other end). */
function wireProxySubject(channel: SubjectChannel, validators?: ShieldValidators) {
  /** From the call of `close()` on, a value that comes is dropped; an end, and the close's own, still reach the app. */
  const wire: WireState = { closing: false }
  const lifetime = wireLifetime(channel, wire)
  const subject = new ProxySubject(channel, wire, lifetime.close, validators)
  return { subject, ...lifetime }
}

/** Sends what the app emits, asks for the other end's values while the app is subscribed, and ends as the channel does. */
class ProxySubject extends Subject<unknown> {
  /** What the app emits, before its subscribers get it: what they emit in turn is sent after it. A send that throws is an
   *  unhandled rxjs error, as in any subscriber. */
  private readonly outgoing = new Subject<unknown>()
  private subscriberCount = 0
  /** Asks the other end for its values, or to stop. It keeps the channel out of the fields, which `close()` walks. */
  private readonly ask: (t: typeof MSG.SUBSCRIBE | typeof MSG.UNSUBSCRIBE) => void

  constructor(
    channel: SubjectChannel,
    wire: WireState,
    private readonly closeChannel: () => Promise<void>,
    validators?: ShieldValidators,
  ) {
    super()
    this.ask = (t) => {
      if (!channel.isClosed) channel.send({ t })
    }
    this.outgoing.subscribe(sendTo(channel))
    const incoming: Observer<unknown> = {
      next: (value) => super.next(value),
      error: (err) => {
        if (!this.closed) super.error(err)
      },
      complete: () => {
        if (!this.closed) super.complete()
      },
    }
    channel.listen(receiveInto(incoming, channel, wire, validators))
    channel.onClose((err) => end(incoming, err))
  }

  override next(value: unknown) {
    this.outgoing.next(value)
    super.next(value)
  }

  override error(err: unknown) {
    this.outgoing.error(err)
    super.error(err)
  }

  override complete() {
    this.outgoing.complete()
    super.complete()
  }

  override unsubscribe() {
    this.outgoing.unsubscribe()
    super.unsubscribe()
    void this.closeChannel()
  }

  // `pipe()` and `asObservable()` subscribe through it too
  override subscribe(
    observerOrNext?: Partial<Observer<unknown>> | ((value: unknown) => void) | null,
    error?: ((err: unknown) => void) | null,
    complete?: (() => void) | null,
  ): Subscription {
    let subscription: Subscription
    if (!observerOrNext || typeof observerOrNext === 'function') {
      subscription = super.subscribe(observerOrNext, error, complete)
    } else {
      subscription = super.subscribe(observerOrNext)
    }
    if (subscription.closed) return subscription

    this.subscriberCount++
    if (this.subscriberCount === 1) this.ask(MSG.SUBSCRIBE)
    const stop = () => {
      untether(subscription) // the app may keep it
      this.subscriberCount--
      if (this.subscriberCount === 0) this.ask(MSG.UNSUBSCRIBE)
    }
    tetherTo(stop, this)
    subscription.add(stop)
    return subscription
  }
}

/** Sends the other end what a Subject emits. `takeEcho`: whether it came from there, which holds once per message. */
function sendTo(channel: SubjectChannel, takeEcho = (_: SubjectMessage) => false): Observer<unknown> {
  return {
    next(v) {
      if (channel.isClosed || takeEcho({ t: MSG.NEXT, v })) return
      channel.send({ t: MSG.NEXT, v })
    },
    error(err) {
      if (channel.isClosed || takeEcho({ t: MSG.ERROR })) return
      if (err instanceof Abort) {
        channel.abort(err.abortValue, err.message)
        return
      }
      console.error('[telefunc:rxjs] Subject error:', err)
      channel.send({ t: MSG.ERROR })
      void channel.close()
    },
    complete() {
      if (channel.isClosed || takeEcho({ t: MSG.COMPLETE })) return
      channel.send({ t: MSG.COMPLETE })
      void channel.close()
    },
  }
}

function isSame(a: SubjectMessage, b: SubjectMessage): boolean {
  if (a.t === MSG.NEXT && b.t === MSG.NEXT) return Object.is(a.v, b.v)
  return a.t === b.t
}

/** Passes on to `target` what the other end emits. */
function receiveInto(
  target: Observer<unknown>,
  channel: SubjectChannel,
  wire: WireState,
  validators?: ShieldValidators,
) {
  // Only populated on the server side — see subjectReplacer/subjectReviver in server.ts.
  // Client side passes `undefined` since the server's emissions are trusted.
  const validateNext = validators?.get('next')
  return (msg: SubjectMessage) => {
    switch (msg.t) {
      case MSG.NEXT:
        // Shield fail = silent drop (validator auto-logs). We deliberately don't throw a
        // `ShieldValidationError` into the Subject here: the Subject may be shared across
        // subscribers and terminating it on one bad client value would be disproportionate.
        if (wire.closing || (validateNext && validateNext(msg.v) !== true)) break
        target.next(msg.v)
        break
      case MSG.ERROR:
        end(target, new Error('Internal error — see logs'))
        void channel.close()
        break
      case MSG.COMPLETE:
        target.complete()
        void channel.close()
        break
    }
  }
}

// === Observable wiring ===

/**
 * Wire the SOURCE Observable (replacer side — owns the original Observable).
 *
 * Listens for multiplexed subscription requests. Each OBS_MSG.SUBSCRIBE
 * creates a fresh observable.subscribe() — matching rxjs per-subscription semantics.
 */
function wireSourceObservable(
  observable: Observable<unknown>,
  channel: ChannelBase<ObservableMessage, ObservableMessage>,
) {
  const subscriptions = new Map<number, Subscription>()
  /** From the call of `close()` on, no value goes and no subscription starts. */
  const wire: WireState = { closing: false }

  const unsubAll = () => {
    for (const sub of subscriptions.values()) sub.unsubscribe()
    subscriptions.clear()
  }

  channel.listen((msg) => {
    switch (msg.t) {
      case OBS_MSG.SUBSCRIBE: {
        const id = msg.id
        if (wire.closing || subscriptions.has(id)) break
        const sub = observable.subscribe({
          next(v) {
            if (channel.isClosed) return
            channel.send({ t: OBS_MSG.NEXT, id, v })
          },
          error(v) {
            subscriptions.delete(id)
            if (channel.isClosed) return
            if (v instanceof Abort) {
              channel.abort(v.abortValue, v.message)
              return
            }
            console.error('[telefunc:rxjs] Observable error:', v)
            channel.send({ t: OBS_MSG.ERROR, id })
          },
          complete() {
            subscriptions.delete(id)
            if (channel.isClosed) return
            channel.send({ t: OBS_MSG.COMPLETE, id })
          },
        })
        subscriptions.set(id, sub)
        break
      }
      case OBS_MSG.UNSUBSCRIBE:
        subscriptions.get(msg.id)?.unsubscribe()
        subscriptions.delete(msg.id)
        break
    }
  })

  channel.onClose(() => {
    unsubAll()
  })

  return wireLifetime(channel, wire)
}

/**
 * Wire the PROXY Observable (reviver side — reconstructs an Observable from a channel).
 *
 * Each subscribe() sends OBS_MSG.SUBSCRIBE with a unique id, triggering a fresh
 * server-side subscription. Messages are routed by id.
 */
function wireProxyObservable(
  channel: ChannelBase<ObservableMessage, ObservableMessage>,
  validators?: ShieldValidators,
) {
  // Only populated on the server side when an Observable arrives as a telefunc arg.
  // Client side leaves `undefined` — server-emitted values are trusted.
  const validateNext = validators?.get('next')
  const subscribers = new Map<number, Subscriber<unknown>>()
  let nextId = 0
  /** From the call of `close()` on, a value that comes is dropped; an end, and the close's own, still reach each
   *  subscriber. */
  const wire: WireState = { closing: false }

  channel.listen((msg) => {
    const sub = subscribers.get(msg.id)
    if (!sub) return
    if (wire.closing && msg.t === OBS_MSG.NEXT) return
    switch (msg.t) {
      case OBS_MSG.NEXT:
        // Shield fail = silent drop (validator auto-logs). Same rationale as receiveInto():
        // an Observable subscription shouldn't terminate on a single bad value.
        if (validateNext && validateNext(msg.v) !== true) break
        sub.next(msg.v)
        break
      case OBS_MSG.ERROR:
        end(sub, new Error('Internal error — see logs'))
        subscribers.delete(msg.id)
        break
      case OBS_MSG.COMPLETE:
        sub.complete()
        subscribers.delete(msg.id)
        break
    }
  })

  const observable = new Observable<unknown>((subscriber) => {
    const id = nextId++
    subscribers.set(id, subscriber)
    if (!channel.isClosed) channel.send({ t: OBS_MSG.SUBSCRIBE, id })
    const unlisten = channel.onClose((err) => end(subscriber, err)) // at once if it's closed already
    const stop = () => {
      untether(subscriber) // the app may keep it
      subscribers.delete(id)
      unlisten()
      if (!channel.isClosed) channel.send({ t: OBS_MSG.UNSUBSCRIBE, id })
    }
    tetherTo(stop, observable) // also one made through `pipe()`
    return stop
  })

  return { observable, ...wireLifetime(channel, wire) }
}

/** Ends `observer` the way the other end or the channel ended. */
function end(observer: Observer<unknown>, err: Error | null) {
  if (err) {
    markSwallowed(err)
    observer.error(err)
  } else {
    observer.complete()
  }
}

function stopForwarding(wire: WireState) {
  wire.remoteSub?.unsubscribe()
  wire.remoteSub = null
}

type WireState = {
  closing: boolean
  /** A Subject's subscription that forwards its values to the remote side. */
  remoteSub?: Subscription | null
}

// Out of the wired value's scope: the GC registry holds `close()` until the value is collected, which a `close()` that
// kept the value would prevent.
function wireLifetime(channel: ChannelBase<any, any>, wire: WireState) {
  return {
    async close() {
      wire.closing = true
      stopForwarding(wire)
      await channel.close()
    },
    abort(abortError: { abortValue: unknown }) {
      channel.abort(abortError.abortValue)
    },
  }
}
