export {
  onObservable,
  onObservableComplete,
  onObservableError,
  onSubject,
  onSharedSubject,
  onSubjectServerComplete,
  onObservableFromClient,
  onSubjectEcho,
  onSubjectMultiSubscribe,
  onObservableServerError,
  onSubjectServerError,
  onSubjectArgNoErrorHandler,
  onSharedSubjectOneErrors,
  onSubjectNoHandler,
  onSubjectPageLeaves,
  onSubjectObserved,
  onShieldSubjectArg,
  onShieldSubjectReturn,
  onShieldObservableArg,
}

import { Observable, Subject, interval } from 'rxjs'
import { map, take } from 'rxjs/operators'
import { getContext } from 'telefunc'
import { cleanupState } from '../../cleanup-state'

// === Observable: server → client ===

async function onObservable() {
  return interval(500).pipe(
    map((i) => `tick-${i}`),
    take(5),
  )
}

async function onObservableComplete() {
  return new Observable<string>((subscriber) => {
    subscriber.next('a')
    subscriber.next('b')
    subscriber.complete()
  })
}

async function onObservableError() {
  return new Observable<string>((subscriber) => {
    subscriber.next('ok')
    subscriber.error('test-error')
  })
}

// === Subject: bidirectional ===

async function onSubject() {
  const subject = new Subject<string>()
  const sub = interval(500)
    .pipe(map((i) => `server-${i + 1}`))
    .subscribe((v) => subject.next(v))
  const { onClose } = getContext()
  onClose(() => {
    sub.unsubscribe()
    cleanupState.subjectCleanedUp = 'true'
  })
  return subject
}

// Shared subject: multiple clients should multicast
const sharedSubject = new Subject<string>()
async function onSharedSubject() {
  return sharedSubject
}

// Runs `emit` once the client's subscription reached the server: a Subject drops what it emits with no subscriber.
function onceSubscribed<T>(subject: Subject<T>, emit: () => void) {
  const waiting = setInterval(() => {
    if (!subject.observed) return
    clearInterval(waiting)
    emit()
  }, 10)
  const { onClose } = getContext()
  onClose(() => clearInterval(waiting))
}

// Server-initiated complete
async function onSubjectServerComplete() {
  const subject = new Subject<string>()
  onceSubscribed(subject, () => {
    subject.next('before-complete')
    setTimeout(() => subject.complete(), 500)
  })
  return subject
}

// === Observable: client → server ===

async function onObservableFromClient(input$: Observable<string>) {
  const received: string[] = []
  return new Promise<string[]>((resolve) => {
    input$.subscribe({
      next(v) {
        received.push(v)
      },
      complete() {
        cleanupState.clientObsCompleted = 'true'
        resolve(received)
      },
    })
  })
}

// === Subject: echo (server subscribes + sends back) ===
//
// Uses setTimeout to defer the echo call. The wire's re-entrancy guard blocks
// sends on the SAME channel while processing an incoming MSG.NEXT — so a
// synchronous `subject.next('echo:' + v)` inside the subscribe callback would
// be silently dropped (still in the outer handler's sync stack). Deferring to
// a fresh task breaks out of the re-entrant window and the send goes through.
async function onSubjectEcho() {
  const subject = new Subject<string>()
  subject.subscribe((v) => {
    if (!v.startsWith('echo:')) {
      setTimeout(() => subject.next(`echo:${v}`), 0)
    }
  })
  return subject
}

// === Subject: multiple subscriptions on same observable ===

async function onSubjectMultiSubscribe() {
  const subject = new Subject<number>()
  onceSubscribed(subject, () => {
    interval(300)
      .pipe(take(3))
      .subscribe({
        next: (i) => subject.next(i + 1),
        complete: () => subject.complete(),
      })
  })
  return subject
}

// === Server-initiated error propagation ===
//
// Note: `throw Abort()` only works synchronously before the telefunction returns.
// Once a Subject/Observable has been returned, the way to signal failure from
// the server is `subject.error()` / `subscriber.error()`. These tests cover
// that path — the rxjs equivalent of server-side error signaling.

// Server returns an Observable that emits one value, then errors itself.
async function onObservableServerError() {
  return new Observable<string>((subscriber) => {
    subscriber.next('before-error')
    setTimeout(() => subscriber.error(new Error('server-side-error')), 200)
  })
}

// Server returns a Subject, emits one value, then errors it.
async function onSubjectServerError() {
  const subject = new Subject<string>()
  onceSubscribed(subject, () => {
    subject.next('before-error')
    setTimeout(() => subject.error(new Error('server-side-error')), 300)
  })
  return subject
}

// Accepts a Subject argument. Server subscribes WITHOUT an error handler.
// When the client errors the Subject, the server side must NOT crash —
// onUnhandledError swallows all rxjs errors on the server.
async function onSubjectArgNoErrorHandler(input$: Subject<string>) {
  input$.subscribe((v) => {
    cleanupState.subjectArgReceived = v
  })
  const { onClose } = getContext()
  onClose(() => {
    cleanupState.subjectArgClosed = 'true'
  })
}

// Shared Subject across clients: client A errors its proxy — transparent
// behavior means the shared server-side Subject dies for all clients.
const sharedErrorSubject = new Subject<string>()
async function onSharedSubjectOneErrors() {
  return sharedErrorSubject
}

// === Shield: data-flow validation on Subject/Observable ===
//
// Client-sent `.next(v)` flowing into the server must be validated against the
// inner type (`T` in `Subject<T>` / `Observable<T>`). Invalid values are silently
// dropped by the server wire — the server's subscription never sees them.

// Subject as arg: client sends a mix of valid strings and an invalid number.
// The shield drops the invalid value before `subject.next()` fires on the server.
async function onShieldSubjectArg(input$: Subject<string>) {
  const received: string[] = []
  input$.subscribe((v) => {
    received.push(v)
  })
  return {
    getReceived: async () => received,
  }
}

// Subject as return: the server subscribes to its own returned Subject so client-sent
// values land in `received`. Shield drops invalid client values.
async function onShieldSubjectReturn() {
  const subject = new Subject<string>()
  const received: string[] = []
  subject.subscribe((v) => {
    received.push(v)
  })
  return {
    subject,
    getReceived: async () => received,
  }
}

// Observable as arg: client emits a mix of valid numbers and an invalid string.
// The shield drops the invalid value before `subscriber.next()` fires on the server.
async function onShieldObservableArg(input$: Observable<number>) {
  const received: number[] = []
  return new Promise<number[]>((resolve) => {
    input$.subscribe({
      next(v) {
        received.push(v)
      },
      complete() {
        resolve(received)
      },
    })
  })
}

// Server returns a Subject, subscribes to it with NO error handler, and errors it once the page's message reached it.
// Server must not crash (onUnhandledError swallows).
async function onSubjectNoHandler() {
  const subject = new Subject<string>()
  subject.subscribe((v) => {
    cleanupState.noHandlerReceived = v
    // Once the wire handed the page's message over: it doesn't send the page what the subject does inside that.
    queueMicrotask(() => subject.error(new Error('no-handler-error')))
  })
  const { onClose } = getContext()
  onClose(() => {
    cleanupState.noHandlerClosed = 'true'
  })
  return subject
}

// Accepts a Subject argument and subscribes to it with NO error handler: once its page leaves, the channel errors the
// subject, which rxjs reports as unhandled. A page leaving is no bug, so nothing reaches the server's log.
async function onSubjectPageLeaves(input$: Subject<string>) {
  input$.subscribe((v) => {
    cleanupState.pageLeavesReceived = v
  })
  input$.subscribe({ error: (err: Error) => (cleanupState.pageLeavesErrored = err.name) })
}

// Returns a Subject, and whether the server still has a subscriber to send its values to.
async function onSubjectObserved() {
  const subject = await onSubject()
  return { subject, isObserved: async () => subject.observed }
}
