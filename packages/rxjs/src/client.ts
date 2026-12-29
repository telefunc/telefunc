import { config } from 'telefunc/client'
import type {
  TelefuncClientExtension,
  ReplacerType,
  ReviverType,
  ClientReplacerContext,
  ClientReviverContext,
} from 'telefunc/client'
import { type Observable, type Subject, isObservable, config as rxjsConfig } from 'rxjs'
import {
  SERIALIZER_PREFIX_OBSERVABLE,
  SERIALIZER_PREFIX_SUBJECT,
  wireSourceSubject,
  wireProxySubject,
  wireSourceObservable,
  wireProxyObservable,
  swallowedErrors,
  end,
  isRxSubject,
  type ObservableContract,
  type SubjectContract,
  type ObservableMessage,
  type SubjectMessage,
} from './shared.js'

// Client-side: only swallow telefunc-originated errors. Non-telefunc errors
// fall through to rxjs's default (throw), preserving the user's own rxjs
// error-handling semantics in the browser.
const prevOnUnhandledError = rxjsConfig.onUnhandledError
rxjsConfig.onUnhandledError = (err) => {
  if (swallowedErrors.has(err)) return
  if (prevOnUnhandledError) prevOnUnhandledError(err)
  else throw err
}

// === Server→client revivers ===

const subjectReviver: ReviverType<SubjectContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  revive({ channelId }, context) {
    return wireProxySubject(context.createChannel<SubjectMessage, SubjectMessage>({ channelId }))
  },
}

const observableReviver: ReviverType<ObservableContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  revive({ channelId }, context) {
    return wireProxyObservable(context.createChannel<ObservableMessage, ObservableMessage>({ channelId }))
  },
}

// === Client→server replacers ===

const subjectReplacer: ReplacerType<SubjectContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_SUBJECT,
  detect(value): value is Subject<unknown> {
    return isRxSubject(value)
  },
  replace(subject, context) {
    const channel = context.createChannel<SubjectMessage, SubjectMessage>({ ack: false })
    // Source side on client: the Subject is owned by this call. If the server
    // aborts, terminate the Subject so local subscribers see the error.
    channel.onClose((err) => {
      if (err) end(subject, err)
    })
    return wireSourceSubject(subject, channel)
  },
}

const observableReplacer: ReplacerType<ObservableContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_OBSERVABLE,
  detect(value): value is Observable<unknown> {
    return isObservable(value)
  },
  replace(observable, context) {
    const channel = context.createChannel<ObservableMessage, ObservableMessage>({ ack: false })
    return wireSourceObservable(observable, channel)
  },
}

// === Extension registration ===

export const rxjsExtension = {
  name: '@telefunc/rxjs',
  responseTypes: [subjectReviver, observableReviver],
  requestTypes: [subjectReplacer, observableReplacer],
} satisfies TelefuncClientExtension

config.extensions.push(rxjsExtension)
