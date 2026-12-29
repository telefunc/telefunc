import { config } from 'telefunc'
import type {
  TelefuncServerExtension,
  ReplacerType,
  ReviverType,
  ServerReplacerContext,
  ServerReviverContext,
} from 'telefunc'
import { isPeerGone, type TELEFUNC_SHIELDS } from 'telefunc/__internal'
import { type Observable, type Subject, isObservable, config as rxjsConfig } from 'rxjs'

import {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  wireSourceSubject,
  wireProxySubject,
  wireSourceObservable,
  wireProxyObservable,
  isRxSubject,
  type ObservableContract,
  type SubjectContract,
  type ObservableMessage,
  type SubjectMessage,
} from './shared.js'

/** Module augmentation: declares inbound-data shields for rxjs values.
 *  The generateShield walker descends into `[TELEFUNC_SHIELDS]` to emit a `next` validator
 *  that fires on the server side where client-sent `msg.v` arrives (joinSubject / wireProxyObservable).
 *  Type-only — the property is never read at runtime — and server-only, because the shield generator
 *  runs server-side and no client code depends on the marker. */
declare module 'rxjs' {
  interface Subject<T> {
    readonly [TELEFUNC_SHIELDS]: { next: T }
  }
  interface Observable<T> {
    readonly [TELEFUNC_SHIELDS]: { next: T }
  }
}

// Server-side: swallow ALL unhandled rxjs errors to prevent process crash.
// Still log them so bugs are visible in server logs: all but a peer that left, which Telefunc doesn't log either.
rxjsConfig.onUnhandledError = (err) => {
  if (!isPeerGone(err)) console.error('[telefunc:rxjs] Unhandled rxjs error:', err)
}

// === Server→client replacers ===
// Detection order: Subject before Observable (Subject extends Observable)

const subjectReplacer: ReplacerType<SubjectContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  detect(value): value is Subject<unknown> {
    return isRxSubject(value)
  },
  replace(subject, context) {
    const channel = context.createChannel<SubjectMessage, SubjectMessage>({ ack: false })
    // What the client emits on its Subject is untrusted: validate.
    return wireSourceSubject(subject, channel, context.validators)
  },
}

const observableReplacer: ReplacerType<ObservableContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  detect(value): value is Observable<unknown> {
    return isObservable(value)
  },
  replace(observable, context) {
    const channel = context.createChannel<ObservableMessage, ObservableMessage>({ ack: false })
    return wireSourceObservable(observable, channel)
  },
}

// === Client→server revivers ===
// What the client emits is untrusted: validate.

const subjectReviver: ReviverType<SubjectContract, ServerReviverContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  revive({ channelId }, context) {
    const channel = context.createChannel<SubjectMessage, SubjectMessage>({ id: channelId })
    return wireProxySubject(channel, context.validators)
  },
}

const observableReviver: ReviverType<ObservableContract, ServerReviverContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  revive({ channelId }, context) {
    const channel = context.createChannel<ObservableMessage, ObservableMessage>({ id: channelId })
    return wireProxyObservable(channel, context.validators)
  },
}

// === Extension registration ===
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {
      observable: Observable<any>
      subject: Subject<any>
    }
  }
}
export const rxjsExtension = {
  name: '@telefunc/rxjs',
  responseTypes: [subjectReplacer, observableReplacer],
  requestTypes: [subjectReviver, observableReviver],
  shieldTypes: {
    observable: isObservable,
    subject: isRxSubject,
  },
} satisfies TelefuncServerExtension

config.extensions.push(rxjsExtension)
