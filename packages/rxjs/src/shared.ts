export {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  wireSourceSubject,
  reviveSubject,
  wireSourceObservable,
  reviveObservable,
  swallowedErrors,
  end,
  isRxSubject,
}
export type { ObservableContract, SubjectContract, SubjectMessage, ObservableMessage }

import type { TypeContract, ChannelBase, ShieldValidators } from 'telefunc'
import { Abort } from 'telefunc/client'
import { Observable, Subject, type Subscription, isObservable, type Observer, type Subscriber } from 'rxjs'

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

const NOTHING = Symbol('nothing')

function joinSubject(channel: SubjectChannel, validators?: ShieldValidators) {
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

  const receive = (subject: Subject<unknown>, msg: SubjectMessage) => {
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

/** Other channels can share the app's `subject`, so a channel that closes doesn't end it. */
function wireSourceSubject(subject: Subject<unknown>, channel: SubjectChannel, validators?: ShieldValidators) {
  const { sender, receive } = joinSubject(channel, validators)
  // Once the other end has used the Subject, it needs to hear how it ends even between subscriptions.
  const ends = { error: sender.error, complete: sender.complete }
  let subscription: Subscription | undefined
  const observe = (observer: Partial<Observer<unknown>>) => {
    if (channel.isClosed || subscription?.closed) return
    subscription?.unsubscribe()
    subscription = subject.subscribe(observer)
  }

  channel.listen((msg) => {
    if (msg.t === MSG.SUBSCRIBE) return observe(sender)
    if (msg.t === MSG.UNSUBSCRIBE) {
      observe(ends)
      if (!channel.isClosed) channel.send({ t: MSG.UNSUBSCRIBE })
      return
    }
    receive(subject, msg)
    if (!subscription) observe(ends)
  })
  channel.onClose(() => subscription?.unsubscribe())

  return { metadata: { channelId: channel.id }, ...channelEnds(channel) }
}

// The channel holds its Subject only while the app listens, so one that the app lost can be collected.
// A function of its own, as closures that see the Subject would hold it.
function listenForSubject(channel: SubjectChannel, idle: WeakRef<Subject<unknown>>, validators?: ShieldValidators) {
  const { sender, receive } = joinSubject(channel, validators)
  /** `unanswered`: how often it stopped listening and the source hasn't confirmed it. */
  const listener: { active?: Subject<unknown>; unanswered: number } = { unanswered: 0 }
  channel.listen((msg) => {
    if (msg.t === MSG.UNSUBSCRIBE) {
      listener.unanswered--
      return
    }
    // Until then, a value is one for a listener that is gone
    if (msg.t === MSG.NEXT && (!listener.active || listener.unanswered > 0)) return
    const subject = listener.active ?? idle.deref()
    if (subject && !subject.closed) receive(subject, msg)
  })
  channel.onClose((err) => {
    const subject = idle.deref()
    if (subject && !subject.closed) end(subject, err)
  })
  return { sender, listener }
}

function reviveSubject(channel: SubjectChannel, validators?: ShieldValidators) {
  const subject = new Subject<unknown>()
  const { sender, listener } = listenForSubject(channel, new WeakRef(subject), validators)
  // The first subscriber, so what the app's subscribers emit in turn is sent after the value they got.
  const sending = subject.subscribe(sender)
  sending.add(() => void channel.close()) // once it sent the end, for which the source always listens

  const stopListening = () => {
    if (subject.observed || !listener.active) return
    listener.active = undefined
    if (channel.isClosed) return
    listener.unanswered++
    channel.send({ t: MSG.UNSUBSCRIBE })
  }

  const { subscribe, unsubscribe } = subject
  Object.assign(subject, {
    // `pipe()` and `asObservable()` subscribe through it too
    subscribe(...args: Parameters<typeof subscribe>) {
      const subscription = subscribe.apply(subject, args)
      if (subscription.closed) return subscription
      if (!listener.active) {
        listener.active = subject
        if (!channel.isClosed) channel.send({ t: MSG.SUBSCRIBE })
      }
      // A React effect that runs again subscribes anew in the same turn: it goes on listening
      subscription.add(() => void setTimeout(stopListening))
      return subscription
    },
    unsubscribe() {
      unsubscribe.call(subject)
      void channel.close()
      stopListening()
    },
  })
  Object.defineProperty(subject, 'observed', { get: observed })

  return { value: subject, unwrapped: true, ...channelEnds(channel) } as const
}

/** RxJS's own getter counts `sender` too. */
function observed(this: Subject<unknown>) {
  return this.observers?.length > 1
}

// === Observable wiring ===

function wireSourceObservable(observable: Observable<unknown>, channel: ObservableChannel) {
  const subscriptions = new Map<number, Subscription>()

  channel.listen((msg) => {
    const { id } = msg
    switch (msg.t) {
      case MSG.SUBSCRIBE: {
        // A forged page can repeat an id: the subscription it replaced would never end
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

function reviveObservable(channel: ObservableChannel, validators?: ShieldValidators) {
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
