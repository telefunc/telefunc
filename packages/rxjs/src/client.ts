import { config } from 'telefunc/client'
import type {
  TelefuncClientExtension,
  ReplacerType,
  ReviverType,
  ClientReplacerContext,
  ClientReviverContext,
} from 'telefunc/client'
import { tetherTo } from 'telefunc/__internal'
import { Observable, Subject, isObservable, config as rxjsConfig, type Subscription } from 'rxjs'
import {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  wireSubject,
  wireSourceObservable,
  wireProxyObservable,
  swallowedErrors,
  markSwallowed,
  isRxSubject,
  type ObservableContract,
  type SubjectContract,
  type ObservableMessage,
  type SubjectMessage,
  type SubjectMetadata,
  type ObservableMetadata,
} from './shared.js'
import { isObject } from './isObject.js'

// Client-side: only swallow telefunc-originated errors. Non-telefunc errors
// fall through to rxjs's default (throw), preserving the user's own rxjs
// error-handling semantics in the browser.
const prevOnUnhandledError = rxjsConfig.onUnhandledError
rxjsConfig.onUnhandledError = (err) => {
  if (isObject(err) && swallowedErrors.has(err)) {
    swallowedErrors.delete(err)
    return
  }
  if (prevOnUnhandledError) prevOnUnhandledError(err)
  else throw err
}

// === Server→client revivers ===

const subjectReviver: ReviverType<SubjectContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  revive(metadata, context) {
    const channel = context.createChannel<SubjectMessage, SubjectMessage>({ channelId: metadata.channelId })
    const subject = new Subject<unknown>()
    const wire = wireSubject(subject, channel)
    holdWhileSubscribed(subject)

    // Proxy side: Subject is per-request (created here). Propagate abort errors
    // to local subscribers so the user's `subscribe({ error })` fires.
    channel.onClose((err) => {
      if (err) {
        markSwallowed(err)
        subject.error(err)
      }
    })

    return {
      value: subject,
      close: wire.close,
      abort: wire.abort,
    }
  },
}

const observableReviver: ReviverType<ObservableContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  revive(metadata, context) {
    const channel = context.createChannel<ObservableMessage, ObservableMessage>({ channelId: metadata.channelId })
    const wire = wireProxyObservable(channel)
    holdWhileSubscribed(wire.observable)

    return {
      value: wire.observable,
      close: wire.close,
      abort: wire.abort,
    }
  },
}

/** Each subscription holds `source` open until it ends, one made through `source.pipe()` too. */
function holdWhileSubscribed(source: Observable<unknown>): void {
  const subscribe: (...args: any[]) => Subscription = source.subscribe.bind(source)
  source.subscribe = (...args: any[]) => {
    const subscription = subscribe(...args)
    tetherTo(subscription, source)
    return subscription
  }
}

// === Client→server replacers ===

const subjectReplacer: ReplacerType<SubjectContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  detect(value): value is Subject<unknown> {
    return isRxSubject(value)
  },
  replace(subject, context) {
    const channel = context.createChannel<SubjectMessage, SubjectMessage>({ ack: false })
    const metadata: SubjectMetadata = { channelId: channel.id }

    const wire = wireSubject(subject, channel)

    // Source side on client: the Subject is owned by this call. If the server
    // aborts, terminate the Subject so local subscribers see the error.
    channel.onClose((err) => {
      if (err) {
        markSwallowed(err)
        subject.error(err)
      }
    })

    return {
      metadata,
      close: wire.close,
      abort: wire.abort,
    }
  },
}

const observableReplacer: ReplacerType<ObservableContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  detect(value): value is Observable<unknown> {
    return isObservable(value)
  },
  replace(observable, context) {
    const channel = context.createChannel<ObservableMessage, ObservableMessage>({ ack: false })
    const wire = wireSourceObservable(observable, channel)

    const metadata: ObservableMetadata = { channelId: channel.id }
    return {
      metadata,
      close: wire.close,
      abort: wire.abort,
    }
  },
}

// === Extension registration ===

export const rxjsExtension = {
  name: '@telefunc/rxjs',
  responseTypes: [subjectReviver, observableReviver],
  requestTypes: [subjectReplacer, observableReplacer],
} satisfies TelefuncClientExtension

config.extensions.push(rxjsExtension)
