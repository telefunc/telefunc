export {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  wireSourceSubject,
  wireProxySubject,
  wireSourceObservable,
  wireProxyObservable,
  swallowedErrors,
  end,
  isRxSubject,
}
export type { ObservableContract, SubjectContract, SubjectMessage, ObservableMessage }

import type { TypeContract, ChannelBase, ShieldValidators } from 'telefunc'
import { Abort } from 'telefunc/client'
import { Observable, Subject, Subscription, isObservable, type Observer, type Subscriber } from 'rxjs'

/** Errors of Telefunc's own, which `onUnhandledError` handlers may use to suppress them. */
const swallowedErrors = new WeakSet<object>()

const SERIALIZER_PREFIX_OBSERVABLE = '!TelefuncObservable:'
const SERIALIZER_PREFIX_SUBJECT = '!TelefuncSubject:'

// Not `instanceof Subject`: bundlers like Next.js can load two copies of `rxjs` in one process (rxjs's own `isObservable()` is duck-typed too)
function isRxSubject(value: unknown): value is Subject<unknown> {
  return isObservable(value) && typeof (value as Subject<unknown>).next === 'function'
}

type Metadata = { channelId: string }
type ObservableContract = TypeContract<Observable<unknown>, Observable<unknown>, Metadata>
type SubjectContract = TypeContract<Subject<unknown>, Subject<unknown>, Metadata>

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

/** `id`: the subscription it is about, as each one of an Observable runs on its own. */
type ObservableMessage = SubjectMessage & { id: number }

type SubjectChannel = ChannelBase<SubjectMessage, SubjectMessage>
type ObservableChannel = ChannelBase<ObservableMessage, ObservableMessage>

// === Subject wiring ===

/** What `received` is while the Subject emits nothing of the other end's. */
const NOTHING = Symbol('nothing')

/** Joins a Subject and its channel, at either end: `sender` sends what it emits, `receive` emits what came. */
function joinSubject(subject: Subject<unknown>, channel: SubjectChannel, validators?: ShieldValidators) {
  // Only populated on the server side: the client trusts what the server emits.
  const validateNext = validators?.get('next')
  /** The other end's value until `sender` gets it: that one isn't sent back, but what the app answers is. */
  let received: unknown = NOTHING

  const sender: Observer<unknown> = {
    next(v) {
      if (Object.is(v, received)) {
        received = NOTHING
        return
      }
      if (!channel.isClosed) channel.send({ t: MSG.NEXT, v })
    },
    error(err) {
      if (channel.isClosed) return
      if (err instanceof Abort) {
        channel.abort(err.abortValue, err.message)
        return
      }
      console.error('[telefunc:rxjs] Subject error:', err)
      channel.send({ t: MSG.ERROR })
    },
    complete() {
      if (!channel.isClosed) channel.send({ t: MSG.COMPLETE })
    },
  }

  const receive = (msg: SubjectMessage) => {
    switch (msg.t) {
      case MSG.NEXT:
        // Shield fail = silent drop (validator auto-logs). We deliberately don't throw a
        // `ShieldValidationError` into the Subject here: the Subject may be shared across
        // subscribers and terminating it on one bad client value would be disproportionate.
        if (channel.isClosed || (validateNext && validateNext(msg.v) !== true)) break
        received = msg.v
        subject.next(msg.v)
        received = NOTHING
        break
      // The channel closes first, so that `sender` doesn't send the end back.
      case MSG.ERROR:
        void channel.close()
        end(subject, new Error('Internal error — see logs'))
        break
      case MSG.COMPLETE:
        void channel.close()
        subject.complete()
        break
    }
  }

  return { sender, receive }
}

/**
 * Wire the SOURCE Subject (replacer side — the app's own Subject, which is left as it is).
 *
 * One subscription forwards its values while the remote side is subscribed. On channel close, only that subscription
 * ends: other channels can share the Subject, so whether an error ends it too is up to the caller.
 */
function wireSourceSubject(subject: Subject<unknown>, channel: SubjectChannel, validators?: ShieldValidators) {
  const { sender, receive } = joinSubject(subject, channel, validators)
  let forwarding: Subscription | null = null
  const stopForwarding = () => {
    forwarding?.unsubscribe()
    forwarding = null
  }

  channel.listen((msg) => {
    switch (msg.t) {
      case MSG.SUBSCRIBE:
        if (!channel.isClosed) forwarding ??= subject.subscribe(sender)
        break
      case MSG.UNSUBSCRIBE:
        stopForwarding()
        break
      default:
        receive(msg)
    }
  })
  channel.onClose(stopForwarding)

  return { metadata: { channelId: channel.id }, ...channelEnds(channel) }
}

/**
 * Wire the PROXY Subject (reviver side — a new Subject that stands for the one at the channel's other end).
 *
 * The channel holds it only while the app is subscribed: one the app dropped is collected, which closes the channel.
 */
function wireProxySubject(channel: SubjectChannel, validators?: ShieldValidators) {
  const subject = new Subject<unknown>()
  const { sender, receive } = joinSubject(subject, channel, validators)
  // The first subscriber, so what the app's subscribers emit in turn is sent after the value they got.
  const sending = subject.subscribe(sender)
  sending.add(() => void channel.close()) // once it sent the end, for which the source always listens

  let subscriberCount = 0
  let listening = Subscription.EMPTY
  const listen = () => {
    if (!channel.isClosed) channel.send({ t: MSG.SUBSCRIBE })
    listening = new Subscription(() => {
      if (!channel.isClosed) channel.send({ t: MSG.UNSUBSCRIBE })
    })
    listening.add(channel.listen(receive))
    listening.add(channel.onClose((err) => end(subject, err))) // at once if it's closed already
  }

  const { subscribe, unsubscribe } = subject
  Object.assign(subject, {
    // `pipe()` and `asObservable()` subscribe through it too
    subscribe(...args: Parameters<typeof subscribe>) {
      const subscription = subscribe.apply(subject, args)
      if (subscription.closed) return subscription
      subscriberCount++
      if (subscriberCount === 1) listen()
      subscription.add(() => {
        subscriberCount--
        if (subscriberCount === 0) listening.unsubscribe()
      })
      return subscription
    },
    unsubscribe() {
      unsubscribe.call(subject)
      void channel.close()
      listening.unsubscribe()
    },
  })
  // `sender` doesn't count
  Object.defineProperty(subject, 'observed', { get: () => !subject.closed && subscriberCount > 0 })

  return { value: subject, unwrapped: true, ...channelEnds(channel) } as const
}

// === Observable wiring ===

/**
 * Wire the SOURCE Observable (replacer side — owns the original Observable).
 *
 * Listens for multiplexed subscription requests. Each MSG.SUBSCRIBE
 * creates a fresh observable.subscribe() — matching rxjs per-subscription semantics.
 */
function wireSourceObservable(observable: Observable<unknown>, channel: ObservableChannel) {
  const subscriptions = new Map<number, Subscription>()

  channel.listen((msg) => {
    const { id } = msg
    switch (msg.t) {
      case MSG.SUBSCRIBE: {
        if (channel.isClosed || subscriptions.has(id)) break
        const subscription = observable.subscribe({
          next(v) {
            if (!channel.isClosed) channel.send({ t: MSG.NEXT, id, v })
          },
          error(err) {
            if (channel.isClosed) return
            if (err instanceof Abort) {
              channel.abort(err.abortValue, err.message)
              return
            }
            console.error('[telefunc:rxjs] Observable error:', err)
            channel.send({ t: MSG.ERROR, id })
          },
          complete() {
            if (!channel.isClosed) channel.send({ t: MSG.COMPLETE, id })
          },
        })
        subscriptions.set(id, subscription)
        subscription.add(() => subscriptions.delete(id)) // at once if it ended already
        break
      }
      case MSG.UNSUBSCRIBE:
        subscriptions.get(id)?.unsubscribe()
        break
    }
  })
  channel.onClose(() => {
    for (const subscription of subscriptions.values()) subscription.unsubscribe()
  })

  return { metadata: { channelId: channel.id }, ...channelEnds(channel) }
}

/**
 * Wire the PROXY Observable (reviver side — reconstructs an Observable from a channel).
 *
 * Each subscribe() sends MSG.SUBSCRIBE with a unique id, triggering a fresh
 * server-side subscription. Messages are routed by id.
 */
function wireProxyObservable(channel: ObservableChannel, validators?: ShieldValidators) {
  // Only populated on the server side: the client trusts what the server emits.
  const validateNext = validators?.get('next')
  /** Each with its Observable, which can't be collected, closing the channel, while somebody listens to it. */
  const listening = new Map<number, { subscriber: Subscriber<unknown>; observable: Observable<unknown> }>()
  let nextId = 0

  channel.listen((msg) => {
    const subscriber = listening.get(msg.id)?.subscriber
    if (!subscriber) return
    switch (msg.t) {
      case MSG.NEXT:
        // Shield fail = silent drop (validator auto-logs). Same rationale as joinSubject():
        // an Observable subscription shouldn't terminate on a single bad value.
        if (channel.isClosed || (validateNext && validateNext(msg.v) !== true)) break
        subscriber.next(msg.v)
        break
      case MSG.ERROR:
        end(subscriber, new Error('Internal error — see logs'))
        break
      case MSG.COMPLETE:
        subscriber.complete()
        break
    }
  })

  // Not an arrow function: one that named the Observable would keep it, as the channel's listener shares its scope.
  const value = new Observable<unknown>(function (subscriber) {
    const id = nextId++
    listening.set(id, { subscriber, observable: this })
    if (!channel.isClosed) channel.send({ t: MSG.SUBSCRIBE, id })
    const unlisten = channel.onClose((err) => end(subscriber, err)) // at once if it's closed already
    return () => {
      listening.delete(id)
      unlisten()
      if (!channel.isClosed) channel.send({ t: MSG.UNSUBSCRIBE, id })
    }
  })

  return { value, unwrapped: true, ...channelEnds(channel) } as const
}

/** Ends `observer` the way the other end or the channel ended. */
function end(observer: Observer<unknown>, err: Error | null) {
  if (err) {
    swallowedErrors.add(err)
    observer.error(err)
  } else {
    observer.complete()
  }
}

// Out of the wired value's scope: the GC registry holds `close()` until the value is collected, which a `close()` that
// kept the value would prevent.
function channelEnds(channel: SubjectChannel | ObservableChannel) {
  return {
    async close() {
      await channel.close()
    },
    abort(abortError: { abortValue: unknown }) {
      channel.abort(abortError.abortValue)
    },
  }
}
